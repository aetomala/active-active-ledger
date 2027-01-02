package writer

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/aetomala/active-active-ledger/internal/observability"
)

// ===== Unknown Commits =====

// What became of a batch whose commit returned an error, as the log names it.
const (
	outcomeCommitted = "committed"  // Its rows are there
	outcomeGone      = "gone"       // Nothing of it is there
	outcomeNoNewKey  = "no new key" // Nothing would tell, and nothing depends on it
)

// resolve finds out what became of b, whose commit returned err, and brings the
// writer's state up to date. It tries again after a lost connection, until
// limits.resolve has passed or Stop is called. Returns nil if the writer goes on, and
// otherwise the error that ends it: ErrFenced if a newer epoch exists, ErrReplication
// if foreign keys can be off, ErrHistory if the cell is neither as before b nor as
// after it, ErrFailing if b is gone and was the last failure that the writer may have
// in a row, and err with the reason if there is no answer.
func (w *Writer) resolve(ctx context.Context, b *batch, err error) error {
	// ===== STEP 1: Set the Limit =====
	begun := time.Now()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.limits.resolve) // The batch's own time doesn't count
	defer cancel()
	ctx, span := w.startSpan(ctx, "writer.recover")
	defer span.End()
	select {
	case <-w.stopping:
		cancel() // So that it doesn't even connect
	default:
		go func() {
			select {
			case <-w.stopping:
				cancel()
			case <-ctx.Done():
			}
		}()
	}

	// ===== STEP 2: Look Until There Is an Answer =====
	var outcome string
	var lookErr, before error // Of the last try, and of the one before it
	tries := 0
	for {
		tries++
		before = lookErr
		if outcome, lookErr = w.look(ctx, b, begun.Add(w.limits.resolve)); lookErr == nil {
			break
		}
		w.logger.Debug(ctx, "the outcome of a commit isn't known yet", "error", lookErr, "tries", tries)
		// Some answers are final, whatever became of the connection after them.
		if errors.Is(lookErr, ErrFenced) || errors.Is(lookErr, ErrReplication) || errors.Is(lookErr, ErrHistory) ||
			!passes(lookErr, w.conn == nil || w.conn.IsClosed()) || !pause(ctx, w.limits.again) {
			break
		}
	}

	// ===== STEP 3: End Without an Answer =====
	if lookErr != nil {
		span.RecordError(lookErr)
		span.SetStatus(observability.StatusError, lookErr.Error())
		switch {
		case errors.Is(lookErr, ErrHistory):
			w.metrics.IncrementCounter(metricRefused, w.labels)
			fallthrough
		case errors.Is(lookErr, ErrFenced), errors.Is(lookErr, ErrReplication):
			return fmt.Errorf("%w, when it looked for a commit with: %s", lookErr, err) // Without ErrCommit, because this ended the writer
		}
		// The writer logs this when it ends. A last try that was cut off says only that, so
		// the one before it tells what was wrong.
		err = fmt.Errorf("%w, and the search for it ended at try %d after %v: %w", err, tries, time.Since(begun), lookErr)
		if before != nil {
			err = fmt.Errorf("%w, and the try before with: %s", err, before)
		}
		if errors.Is(ctx.Err(), context.Canceled) { // The last try can have failed before, for a reason of its own
			err = fmt.Errorf("%w, and Stop was called", err)
		}
		return err
	}

	// ===== STEP 4: Go On =====
	w.logger.Info(ctx, "the outcome of a commit is known", "outcome", outcome, "took", time.Since(begun), "tries", tries)
	span.SetStatus(observability.StatusOK, "")
	switch outcome {
	case outcomeCommitted:
		w.failures = 0
		w.remember(b)
	case outcomeGone:
		return w.countFailure(ctx, fmt.Errorf("the commit didn't happen: %s", err)) // Without ErrCommit, because the outcome is known
	}
	return nil
}

// look waits until the transaction of b has ended, and returns what became of it. It
// uses a new connection, which the writer keeps, and one transaction that changes
// nothing. If ctx ends while it waits, the server can keep that session until
// deadline, and for as long as a transaction may be idle after that. Returns
// ErrFenced if a newer epoch exists or the fence is gone, ErrReplication if foreign
// keys can be off, ErrHistory if the cell is neither as before b nor as after it, the
// context error if ctx has ended before, and the wrapped error if a statement or the
// connection fails.
func (w *Writer) look(ctx context.Context, b *batch, deadline time.Time) (string, error) {
	// ===== STEP 1: Connect =====
	if ctx.Err() != nil { // The writer was stopping before
		return "", ctx.Err()
	}
	w.disconnect() // The session of b can end now, if the network lets it know
	conn, err := connect(ctx, w.config.Connection)
	if err != nil {
		return "", err
	}
	w.conn = conn
	tx, err := begin(ctx, conn)
	if err != nil {
		return "", err
	}
	defer func() { // No longer than a batch may take. Until then the server can hold the fence, and a batch would fail on it.
		short, cancel := context.WithTimeout(ctx, w.limits.statements)
		defer cancel()
		_ = tx.Rollback(short)
	}()
	if err := limitStatements(ctx, tx, time.Until(deadline)); err != nil {
		return "", err
	}

	// ===== STEP 2: Wait for the End of the Batch =====
	// It holds FOR SHARE on this row until then.
	var epoch int64
	err = tx.QueryRow(ctx, "SELECT epoch FROM cell_fence WHERE cell_id = $1 FOR NO KEY UPDATE", strconv.Itoa(w.config.Cell)).Scan(&epoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("%w: the fence is gone", ErrFenced)
	}
	if err != nil {
		return "", fmt.Errorf("wait for the end of the batch: %w", err)
	}
	if epoch != w.state.epoch { // A newer writer can have stored the same key
		return "", fmt.Errorf("%w: %d, and this writer has %d", ErrFenced, epoch, w.state.epoch)
	}

	// ===== STEP 3: Look for Its First New Key =====
	outcome := outcomeNoNewKey
	if len(b.keyRows.keys) > 0 {
		var there bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM idempotency WHERE tenant = $1 AND key = $2)",
			b.keyRows.tenants[0], b.keyRows.keys[0]).Scan(&there); err != nil {
			return "", fmt.Errorf("look for the key: %w", err)
		}
		outcome = outcomeGone
		if there {
			outcome = outcomeCommitted
		}
	}

	// ===== STEP 4: Compare the Cell =====
	var now raised
	if err := now.read(ctx, tx); err != nil {
		return "", err
	}
	counters, head := w.state.counters, w.state.head
	if outcome == outcomeCommitted {
		counters, head = maps.Clone(counters), b.head
		maps.Copy(counters, b.after)
	}
	if !maps.Equal(now.counters, counters) || now.head != head {
		return "", fmt.Errorf("%w: the outcome of the batch is %q", ErrHistory, outcome)
	}
	return outcome, nil
}

// pause waits for d. Returns false if ctx ends first.
func pause(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
