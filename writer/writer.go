package writer

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/aetomala/active-active-ledger/internal/observability"
	"github.com/aetomala/active-active-ledger/ledger"
)

// ===== Writer =====

// Writer is the one writer of a cell. It is suitable for a program that serves
// transfers: Submit takes one request from each caller, and the writer commits them
// in batches on a connection of its own. If a commit returns an error, it finds out
// what became of the batch and goes on. It ends by itself when it can't know the
// state of the cell anymore, or when a newer writer has started. The program then
// ends too, or calls Start again. All methods are safe for concurrent use.
type Writer struct {
	// ===== Config =====
	config Config            // Complete. Never changed.
	limits limits            // Never changed
	labels map[string]string // Of every metric and span. Never changed.

	// ===== Observability =====
	logger  observability.Logger  // Never nil
	metrics observability.Metrics // Never nil
	tracer  observability.Tracer  // Never nil

	// ===== Callers =====
	queue    *queue        // What waits for a batch
	buckets  map[int]bool  // The buckets that the cell holds. Never changed.
	stopOnce sync.Once     // For stopping
	stopping chan struct{} // Closed by Stop
	done     chan struct{} // Closed when the writer has ended
	err      error         // Why it ended. Written before done is closed, read afterwards.

	// ===== State =====
	// Only the writer's own goroutine uses these.
	conn      *pgx.Conn // Nil or closed after a lost connection
	state     raised    // As the last commit left it
	lost      *batch    // The last batch whose commit returned an error. Nil before there was one.
	failures  int       // Batches with requests that failed since the last one that committed
	nextPrune time.Time // When old keys should be deleted next
}

// ===== Start =====

// Start connects to the database, raises the epoch of the cell, and returns a
// running writer. A writer of the same cell that is still running ends with its
// next batch. If Start returns an error, that writer goes on, with three exceptions:
// the error came from the commit, or a batch of that writer waited for the fence
// until it failed, and that was its third failure in a row, or that writer was
// finding out what became of a commit, and waited for the fence until its 10 s were
// over. Start holds the fence until its transaction has ended on the server, which
// can be up to 12 s after Start has returned.
//
// Returns the context error if the context is cancelled before the start, and an
// error that wraps it if the context ends meanwhile, or if the connection or the
// transaction takes longer than 10 s. Afterwards ctx has no effect on the writer —
// Stop ends it. Returns ErrConfig if config is wrong, ErrNoCell if
// the database doesn't hold the cell, ErrReplication if session_replication_role
// isn't origin, ErrHistory if the last entry doesn't match the counter, and the
// errors of schema.CheckNewest if the schema isn't the one that this program knows.
// Any other error comes from PostgreSQL or the connection, and is wrapped with the
// step that failed.
func Start(ctx context.Context, config Config) (*Writer, error) {
	return start(ctx, config, designLimits())
}

// start is Start with other limits, for the tests.
func start(ctx context.Context, config Config, l limits) (*Writer, error) {
	// ===== STEP 1: Check the Context and the Config =====
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	c, err := config.complete()
	if err != nil {
		if config.Logger != nil {
			config.Logger.Error(ctx, "the writer didn't start", "error", err)
		}
		return nil, err
	}

	// ===== STEP 2: Build the Writer =====
	w := &Writer{
		config: c, limits: l, labels: map[string]string{"cell": strconv.Itoa(c.Cell), "location": c.Location},
		logger: c.Logger, metrics: c.Metrics, tracer: c.Tracer,
		queue: newQueue(l.queue), stopping: make(chan struct{}), done: make(chan struct{}),
	}
	ctx, span := w.startSpan(ctx, "writer.Start")
	defer span.End()

	// ===== STEP 3: Raise the Epoch =====
	short, cancel := context.WithTimeout(ctx, l.start) // The transaction has the same time again
	defer cancel()
	if w.conn, err = connect(short, c.Connection); err == nil {
		w.state, err = raise(ctx, w.conn, c.Cell, c.Location, l.start)
	}
	if err != nil {
		w.disconnect()
		w.logger.Error(ctx, "the writer didn't start", "error", err)
		span.RecordError(err)
		span.SetStatus(observability.StatusError, err.Error())
		return nil, err
	}
	w.buckets, w.nextPrune = w.state.buckets, time.Now()

	// ===== STEP 4: Run =====
	w.logger.Info(ctx, "the writer has started", "epoch", w.state.epoch, "seq", w.state.counters[counterSeq])
	span.SetStatus(observability.StatusOK, "")
	go w.run()
	return w, nil
}

// ===== Callers =====

// Submit puts r into the queue, and returns its answer once the batch with it has
// been committed. A decline is an answer and not an error. It is idempotent — the
// same request with the same key gets the first answer again, for as long as a key
// is good. After that a transfer that posted still doesn't post again, and one that
// was declined is decided anew. If the key was used with another payer by then,
// both are declined with key_reused, for as long as that request's row exists.
//
// Returns the context error if the context is cancelled before or while Submit
// waits. The transfer may post all the same. Returns ErrRequest if r breaks a
// limit, and ErrNotHere if the cell doesn't hold the payer's bucket. Returns
// ErrUnavailable if the queue is full, no batch took the request in time, its batch
// failed, or the writer has stopped or is stopping. The outcome may be unknown then,
// so the caller tries again with the same key.
func (w *Writer) Submit(ctx context.Context, r Request) (Answer, error) {
	// ===== STEP 1: Check the Context =====
	select {
	case <-ctx.Done():
		return Answer{}, ctx.Err()
	default:
	}

	// ===== STEP 2: Submit =====
	ctx, span := w.startSpan(ctx, "writer.Submit")
	defer span.End()
	answer, err := w.submit(ctx, r)
	if err != nil {
		w.logger.Debug(ctx, "a request got no answer", "error", err)
		span.RecordError(err)
		span.SetStatus(observability.StatusError, err.Error())
		return Answer{}, err
	}
	span.SetStatus(observability.StatusOK, "")
	return answer, nil
}

// submit is Submit without logs and traces.
func (w *Writer) submit(ctx context.Context, r Request) (Answer, error) {
	// ===== STEP 1: Check the Request =====
	if err := r.check(); err != nil {
		return Answer{}, err
	}
	if !w.buckets[int(r.Transfer.From/bucketNumber)] {
		return Answer{}, ErrNotHere
	}

	// ===== STEP 2: Queue It =====
	if r.Customer != nil { // A batch can still read it after Submit has returned
		customer := *r.Customer
		r.Customer = &customer
	}
	it := &item{Request: r, hash: r.Transfer.Hash(), txnID: ledger.TxnID(r.Tenant, r.Transfer.From, r.Key), done: make(chan outcome, 1)}
	if err := w.queue.put(it); err != nil {
		return Answer{}, err
	}

	// ===== STEP 3: Wait for a Batch =====
	timer := time.NewTimer(w.limits.wait)
	defer timer.Stop()
	select {
	case o := <-it.done:
		return o.answer, o.err
	case <-ctx.Done():
		w.queue.leave(it)
		return Answer{}, ctx.Err()
	case <-timer.C:
		if w.queue.leave(it) {
			return Answer{}, ErrUnavailable
		}
	}

	// ===== STEP 4: Wait for the Answer =====
	// A batch has it, and its limits end this wait. Or the queue was closed, and the
	// outcome is there.
	select {
	case o := <-it.done:
		return o.answer, o.err
	case <-ctx.Done():
		return Answer{}, ctx.Err()
	}
}

// Stop ends the writer: it takes no new request, finishes the batch that is
// running, and answers everything that still waits with ErrUnavailable. If the writer
// is finding out what became of a commit, that ends too, without an answer unless it
// has one already. It returns once the writer has ended, or the context error if ctx
// ends first — the writer goes on stopping then. It is idempotent, also for a writer
// that has ended by itself.
func (w *Writer) Stop(ctx context.Context) error {
	w.stopOnce.Do(func() {
		close(w.stopping)
		give(w.queue.close(), outcome{err: ErrUnavailable})
	})
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Done returns a channel that is closed when the writer has ended, by Stop or by
// itself.
func (w *Writer) Done() <-chan struct{} { return w.done }

// Err returns why the writer ended by itself: an error that wraps ErrFenced,
// ErrRefused, ErrFailing, ErrCommit, ErrHistory or ErrReplication. It is nil while
// the writer runs, and after Stop, unless the writer had ended before or its last
// batch ended it.
func (w *Writer) Err() error {
	select {
	case <-w.done:
		return w.err
	default:
		return nil
	}
}

// ===== Loop =====

// run runs batches until Stop is called or one of them ends the writer.
func (w *Writer) run() {
	// ===== STEP 1: Run Batches =====
	var err error
	for err == nil {
		items, ok := w.next()
		if !ok {
			break
		}
		if len(items) > 0 {
			err = w.runBatch(items)
		} else {
			err = w.runPrune()
		}
	}

	// ===== STEP 2: End =====
	ctx := context.Background()
	give(w.queue.close(), outcome{err: ErrUnavailable})
	w.disconnect()
	if err != nil {
		w.logger.Error(ctx, "the writer has ended by itself", "error", err)
	} else {
		w.logger.Info(ctx, "the writer has stopped")
	}
	w.err = err
	close(w.done)
}

// next waits for work and returns the items of the next batch. It returns none when
// nothing waits and old keys should be deleted, and false if the writer is
// stopping.
func (w *Writer) next() ([]*item, bool) {
	for {
		// ===== STEP 1: Look for Work =====
		select {
		case <-w.stopping:
			return nil, false
		default:
		}
		n, arrived := w.queue.first()
		due := w.nextPrune
		if n > 0 {
			due = arrived.Add(w.limits.gather)
		}
		wait := time.Until(due)
		if n == 0 && wait <= 0 {
			return nil, true
		}
		if n >= w.limits.batch || wait <= 0 {
			items := w.queue.take(w.limits.batch)
			if len(items) > 0 {
				return items, true
			}
			continue // They have left meanwhile
		}

		// ===== STEP 2: Wait =====
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-w.queue.arrived:
		case <-w.stopping:
		}
		timer.Stop()
	}
}

// ===== Batches =====

// runBatch commits items in one transaction, or one by one if the database refuses
// them with balance_floor, and gives each one its outcome. Returns an error if the
// writer has to end.
func (w *Writer) runBatch(items []*item) error {
	// ===== STEP 1: Try All Together =====
	ctx, cancel := context.WithTimeout(context.Background(), w.limits.statements)
	defer cancel()
	ctx, span := w.startSpan(ctx, "writer.batch")
	defer span.End()
	err := w.try(ctx, items, false)

	// ===== STEP 2: Try One by One =====
	if onFloor(err) {
		w.logger.Warn(ctx, "balance_floor refused a batch, its requests run one by one", "requests", len(items))
		for err = nil; err == nil && len(items) > 0; {
			if err = w.try(ctx, items[:1], false); onFloor(err) {
				err = w.try(ctx, items[:1], true)
			}
			if err == nil {
				items = items[1:]
			}
		}
	}
	if err == nil {
		span.SetStatus(observability.StatusOK, "")
		return nil
	}

	// ===== STEP 3: Give Up =====
	give(items, outcome{err: ErrUnavailable})
	span.RecordError(err)
	span.SetStatus(observability.StatusError, err.Error())
	return w.failed(ctx, err)
}

// failed decides what an error of a batch means. Returns nil if the writer goes on,
// and otherwise the error that ends it.
func (w *Writer) failed(ctx context.Context, err error) error {
	// ===== STEP 1: Errors That Have a Name =====
	switch {
	case errors.Is(err, ErrCommit):
		w.metrics.IncrementCounter(metricUnknown, w.labels)
		return w.resolve(ctx, w.lost, err)
	case errors.Is(err, ErrFenced), errors.Is(err, ErrReplication):
		return err
	}

	// ===== STEP 2: Errors That Can Go Away =====
	// A wrong row never goes away, whatever became of the connection after it.
	if !errors.Is(err, ErrRefused) && passes(err, w.conn == nil || w.conn.IsClosed()) {
		return w.countFailure(ctx, err)
	}

	// ===== STEP 3: Every Other Error =====
	w.metrics.IncrementCounter(metricRefused, w.labels)
	if errors.Is(err, ErrRefused) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrRefused, err)
}

// countFailure counts a batch that failed with err and stored nothing. Returns nil if
// the writer goes on, and ErrFailing if it was the last one that may fail in a row.
func (w *Writer) countFailure(ctx context.Context, err error) error {
	w.failures++
	w.logger.Warn(ctx, "a batch failed", "error", err, "in_a_row", w.failures)
	if w.failures < w.limits.failures {
		return nil
	}
	return fmt.Errorf("%w: %w", ErrFailing, err)
}

// try commits items in one transaction and gives each one its answer. If it returns
// an error, no item has an outcome yet, and the writer's state is as before.
// Returns ErrCommit if the outcome is unknown.
func (w *Writer) try(ctx context.Context, items []*item, floor bool) error {
	// ===== STEP 1: Decide and Write =====
	begun := time.Now()
	tx, b, err := w.open(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := b.read(ctx, tx, items); err != nil {
		return err
	}
	b.decide(items, floor)
	if err := b.write(ctx, tx); err != nil {
		return err
	}

	// ===== STEP 2: Commit =====
	if err := w.commit(tx, b); err != nil {
		return err
	}
	w.metrics.RecordDuration(metricBatchCommit, time.Since(begun), w.labels)

	// ===== STEP 3: Remember =====
	w.failures = 0
	w.remember(b)

	// ===== STEP 4: Answer =====
	// Only now, because nothing may leave before the commit.
	for i, it := range items {
		if b.fresh[i] {
			w.metrics.RecordDuration(metricPosting, time.Since(it.arrived), w.labels)
		}
		if b.answers[i].Repeat {
			w.metrics.IncrementCounter(metricReplay, w.labels)
		}
		it.done <- outcome{answer: b.answers[i]}
	}
	return nil
}

// remember takes over the counters and the chain head of b, which has committed.
func (w *Writer) remember(b *batch) {
	w.state.head = b.head
	for name, last := range b.after {
		w.state.counters[name] = last
	}
}

// open begins a transaction and reads the fence. It connects again if the
// connection was lost.
func (w *Writer) open(ctx context.Context) (pgx.Tx, *batch, error) {
	// ===== STEP 1: Connect =====
	if w.conn == nil || w.conn.IsClosed() {
		conn, err := connect(ctx, w.config.Connection)
		if err != nil {
			return nil, nil, err
		}
		w.conn = conn
	}

	// ===== STEP 2: Begin =====
	tx, err := begin(ctx, w.conn)
	if err != nil {
		return nil, nil, err
	}
	b, err := newBatch(ctx, tx, w.config.Cell, w.state)
	if err != nil {
		_ = tx.Rollback(ctx)
		return nil, nil, err
	}
	return tx, b, nil
}

// commit commits tx within a limit of its own, whatever became of the limit of its
// statements. Returns ErrCommit after any error, because the server may have
// committed all the same, and keeps b for finding that out.
func (w *Writer) commit(tx pgx.Tx, b *batch) error {
	ctx, cancel := context.WithTimeout(context.Background(), w.limits.commit)
	defer cancel()
	if err := tx.Commit(ctx); err != nil {
		w.lost = b
		w.logger.Error(ctx, "a commit returned an error", "error", err, "xid", b.xid, "pid", b.pid)
		return fmt.Errorf("%w: %w", ErrCommit, err)
	}
	return nil
}

// ===== Pruning =====

// runPrune deletes old keys in a batch of its own. If that fails, it tries again
// later. A failure doesn't count toward the ones in a row, and a success doesn't
// end the count, or payments could fail forever while many keys are deleted.
// Returns an error if the writer has to end.
func (w *Writer) runPrune() error {
	// ===== STEP 1: Delete =====
	ctx, cancel := context.WithTimeout(context.Background(), w.limits.statements)
	defer cancel()
	ctx, span := w.startSpan(ctx, "writer.prune")
	defer span.End()
	n, err := w.prune(ctx)

	// ===== STEP 2: Plan the Next One =====
	if err != nil || n < w.limits.pruneRows {
		w.nextPrune = time.Now().Add(w.limits.pruneEvery)
	}
	if err == nil {
		w.logger.Debug(ctx, "old keys are deleted", "keys", n)
		span.SetStatus(observability.StatusOK, "")
		return nil
	}

	// ===== STEP 3: Judge the Error =====
	span.RecordError(err)
	span.SetStatus(observability.StatusError, err.Error())
	if !errors.Is(err, ErrCommit) && !errors.Is(err, ErrFenced) && !errors.Is(err, ErrReplication) &&
		passes(err, w.conn == nil || w.conn.IsClosed()) {
		w.logger.Warn(ctx, "old keys weren't deleted", "error", err)
		return nil
	}
	return w.failed(ctx, err)
}

// prune deletes up to limits.pruneRows keys that are older than 720 hours, and
// returns how many. A key that is exactly that old stays.
func (w *Writer) prune(ctx context.Context) (int, error) {
	// ===== STEP 1: Delete =====
	tx, b, err := w.open(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	tag, err := tx.Exec(ctx, `DELETE FROM idempotency WHERE (tenant, key) IN (
  SELECT tenant, key FROM idempotency WHERE created_at < now() - interval '720 hours' ORDER BY created_at LIMIT $1)`,
		w.limits.pruneRows)
	if err != nil {
		return 0, fmt.Errorf("delete old keys: %w", err)
	}

	// ===== STEP 2: Commit =====
	if err := w.commit(tx, b); err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

// ===== Helpers =====

// disconnect closes the connection. An open transaction is rolled back by the
// server.
func (w *Writer) disconnect() {
	if w.conn == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), w.limits.commit)
	defer cancel()
	_ = w.conn.Close(ctx)
}

// startSpan starts a span that carries the cell and the location.
func (w *Writer) startSpan(ctx context.Context, name string) (context.Context, observability.Span) {
	ctx, span := w.tracer.Start(ctx, name)
	span.SetAttributes(w.labels)
	return ctx, span
}

// give gives each of items the same outcome.
func give(items []*item, o outcome) {
	for _, it := range items {
		it.done <- o
	}
}
