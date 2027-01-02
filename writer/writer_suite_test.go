package writer

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/aetomala/active-active-ledger/internal/observability"
	"github.com/aetomala/active-active-ledger/internal/testutil"
	"github.com/aetomala/active-active-ledger/ledger"
	"github.com/aetomala/active-active-ledger/schema"
)

// ===== Settings =====

const (
	waitLimit = 20 * time.Second // For one test

	// The accounts of a test. All are in USD.
	alice = 217000000000001 // bank-a, 100.00
	bob   = 217000000000002 // bank-a, nothing
	vault = 217000000000003 // bank-a's own, may go below zero
	carol = 17000000000001  // bank-b, 100.00
	dave  = 17000000000002  // bank-b, nothing

	// The open days of the two banks. They are different, and both are in the past.
	accounts = `INSERT INTO banks (tenant, open_date) VALUES ('bank-a', '2026-11-27'), ('bank-b', '2026-12-31');
INSERT INTO accounts (id, tenant, customer, class, currency, balance_minor, overdraft_allowed) VALUES
(217000000000001, 'bank-a', 'alice', 'customer', 'USD', 10000, false),
(217000000000002, 'bank-a', 'bob', 'customer', 'USD', 0, false),
(217000000000003, 'bank-a', NULL, 'settlement', 'USD', 0, true),
(17000000000001, 'bank-b', 'carol', 'customer', 'USD', 10000, false),
(17000000000002, 'bank-b', 'dave', 'customer', 'USD', 0, false)`
)

// TestWriter runs all tests of the package.
func TestWriter(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Writer")
}

// ===== Cells =====

// newCell creates a database that holds cell 17 with the buckets 17 and 217 and
// the accounts, and returns its name. It is dropped after the test.
func newCell(ctx context.Context) string {
	GinkgoHelper()
	name := testutil.NewDatabase(ctx, "../schema/roles.sql", testutil.Cell)
	owner := testutil.Connect(ctx, testutil.OwnerLogin, name)
	_, err := schema.Apply(ctx, owner)
	Expect(err).NotTo(HaveOccurred())
	Expect(schema.SetUp(ctx, owner, 17, []int{17, 217})).To(Succeed())
	testutil.Run(ctx, owner, accounts)
	return name
}

// configOf returns the Config of a writer for the database name.
func configOf(name string) Config {
	GinkgoHelper()
	c := DefaultConfig()
	c.Cell, c.Connection, c.AllowUnverified = 17, testutil.Config(testutil.WriteLogin, name), true
	return c
}

// started returns a running writer. It is stopped after the test.
func started(ctx context.Context, c Config, l limits) *Writer {
	GinkgoHelper()
	w, err := start(ctx, c, l)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func(ctx context.Context) {
		short, cancel := context.WithTimeout(ctx, waitLimit/4)
		defer cancel()
		_ = w.Stop(short)
	})
	return w
}

// rested returns a running writer that has done its first pruning, so that only the
// test uses its connection. It takes the place of the signals of c.
func rested(ctx context.Context, c Config, l limits) *Writer {
	GinkgoHelper()
	r := newRecorder(&c)
	w := started(ctx, c, l)
	Eventually(ctx, func() []string { lines, _, _ := r.all(); return lines }).Should(ContainElement(HavePrefix("DEBUG old keys are deleted")))
	return w
}

// dialed counts the connections that c makes from now on. A dial that fails doesn't
// count, because a name can have an address where nobody answers.
func dialed(c Config) *atomic.Int64 {
	dials := new(atomic.Int64)
	dial := c.Connection.DialFunc
	c.Connection.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dial(ctx, network, addr)
		if err == nil {
			dials.Add(1)
		}
		return conn, err
	}
	return dials
}

// transfer returns a request with a new key, from the owner of the account from.
func transfer(from, to, minor int64) Request {
	r := Request{Tenant: "bank-a", Key: uuid.New(), Actor: "actor-1", Channel: "app", RequestID: "request-1",
		Transfer: ledger.Transfer{From: from, To: to, Amount: ledger.Money{Minor: minor, Currency: "USD"}}}
	if from == carol || from == dave {
		r.Tenant = "bank-b"
	}
	if c, ok := map[int64]string{alice: "alice", bob: "bob", carol: "carol", dave: "dave"}[from]; ok {
		r.Customer = &c
	}
	return r
}

// submit starts one call of Submit for each request, and returns a function that
// waits for all of them and returns their outcomes in the order of the requests.
func submit(ctx context.Context, w *Writer, requests ...Request) func() []outcome {
	outcomes := make([]outcome, len(requests))
	var calls sync.WaitGroup
	for i, r := range requests {
		calls.Add(1)
		go func() {
			defer calls.Done()
			outcomes[i].answer, outcomes[i].err = w.Submit(ctx, r)
		}()
	}
	return func() []outcome { calls.Wait(); return outcomes }
}

// gathering returns limits under which one batch takes everything that together
// puts into the queue.
func gathering() limits {
	l := designLimits()
	l.gather = 100 * time.Millisecond
	return l
}

// together puts requests into the queue of w in their order, so that one batch has
// them all, and returns their outcomes.
func together(ctx context.Context, w *Writer, requests ...Request) []outcome {
	GinkgoHelper()
	all := items(requests...)
	for _, it := range all {
		Expect(w.queue.put(it)).To(Succeed())
	}
	outcomes := make([]outcome, 0, len(all))
	for _, it := range all {
		select {
		case o := <-it.done:
			outcomes = append(outcomes, o)
		case <-ctx.Done():
			Fail("a request got no outcome")
		}
	}
	return outcomes
}

// said describes outcomes in short: the status, "again" for a repeat, and the
// reason of a decline, or the error.
func said(outcomes ...outcome) []string {
	all := make([]string, 0, len(outcomes))
	for _, o := range outcomes {
		s := fmt.Sprint(o.answer.Status)
		if o.err != nil {
			s = o.err.Error()
		}
		if o.answer.Repeat {
			s += " again"
		}
		if reason, ok := strings.CutPrefix(o.answer.Body, `{"error": "`); ok {
			s += " " + strings.TrimSuffix(reason, `"}`)
		}
		all = append(all, s)
	}
	return all
}

// one submits r, and returns what it said.
func one(ctx context.Context, w *Writer, r Request) string {
	a, err := w.Submit(ctx, r)
	return said(outcome{a, err})[0]
}

// items returns the items of requests, for a batch that a test runs by itself.
func items(requests ...Request) []*item {
	all := make([]*item, 0, len(requests))
	for _, r := range requests {
		all = append(all, &item{Request: r, hash: r.Transfer.Hash(), txnID: ledger.TxnID(r.Tenant, r.Transfer.From, r.Key),
			arrived: time.Now(), done: make(chan outcome, 1)})
	}
	return all
}

// problems lists what breaks one of these rules in the tables: no number is
// missing, each balance follows from the one before it and the amount, balances and
// counters match the entries, a transaction is balanced and has a key and an event,
// the epoch never goes back, the times and the days are the same, and each hash is
// the one of its row. It computes the hashes in SQL, by the table of docs/design/ledger.md §5.6.
func problems(ctx context.Context, c *pgx.Conn) []string {
	GinkgoHelper()
	return testutil.List(ctx, c, `
WITH e AS (
  SELECT *, row_number() OVER w AS place, lag(hash) OVER w AS hash_before, lag(epoch) OVER w AS epoch_before,
    row_number() OVER a AS account_place, lag(balance_after) OVER a AS balance_before FROM entries
    WINDOW w AS (ORDER BY seq), a AS (PARTITION BY account_id ORDER BY seq)
), t AS (
  SELECT txn_id, count(*) AS n, sum(amount_minor) AS total, min(seq) AS first, max(seq) AS last, max(amount_minor) AS most,
    min(posted_at) AS at, count(DISTINCT posted_at) AS times, count(DISTINCT currency) AS currencies,
    min(business_date) AS business, min(effective_date) AS effective, count(DISTINCT (business_date, effective_date)) AS days FROM entries GROUP BY txn_id
), o AS (
  SELECT *, row_number() OVER (ORDER BY outbox_seq) AS place, row_number() OVER (PARTITION BY tenant ORDER BY outbox_seq) AS tenant_place FROM outbox
)
SELECT 'entry ' || seq || ' has a wrong number' FROM e WHERE seq <> place OR account_seq <> account_place
UNION ALL SELECT 'entry ' || seq || ' has a wrong balance' FROM e WHERE balance_after <> balance_before + amount_minor
UNION ALL SELECT 'entry ' || seq || ' has a wrong link' FROM e WHERE prev_hash <> coalesce(hash_before, decode(repeat('00', 32), 'hex'))
UNION ALL SELECT 'entry ' || seq || ' has an older epoch' FROM e WHERE epoch < epoch_before
UNION ALL SELECT 'entry ' || seq || ' has a wrong hash' FROM entries e, cell_fence f WHERE hash <> sha256(prev_hash
  || int8send(octet_length(f.cell_id)) || convert_to(f.cell_id, 'UTF8') || int8send(seq) || int8send(account_seq)
  || int8send(36) || convert_to(txn_id::text, 'UTF8') || int8send(length(account_id::text)) || convert_to(account_id::text, 'UTF8')
  || int8send(amount_minor) || int8send(3) || convert_to(currency::text, 'UTF8') || int8send(balance_after)
  || int8send(octet_length(kind)) || convert_to(kind, 'UTF8') || int8send(0)
  || int8send((extract(epoch FROM posted_at) * 1000000)::bigint)
  || int8send(10) || convert_to(to_char(business_date, 'YYYY-MM-DD'), 'UTF8') || int8send(10) || convert_to(to_char(effective_date, 'YYYY-MM-DD'), 'UTF8')
  || int8send(e.epoch)
  || int8send(octet_length(actor)) || convert_to(actor, 'UTF8') || int8send(octet_length(channel)) || convert_to(channel, 'UTF8')
  || int8send(octet_length(request_id)) || convert_to(request_id, 'UTF8') || int8send(0) || int8send(0)
  || int8send(octet_length(transaction_code)) || convert_to(transaction_code, 'UTF8') || int8send(octet_length(external_ref)) || convert_to(external_ref, 'UTF8'))
UNION ALL SELECT 'account ' || a.id || ' has a wrong balance or number' FROM accounts a
  JOIN LATERAL (SELECT balance_after, account_seq FROM entries WHERE account_id = a.id ORDER BY seq DESC LIMIT 1) l ON true
  WHERE (a.balance_minor, a.account_seq) <> (l.balance_after, l.account_seq)
UNION ALL SELECT 'transaction ' || x.txn_id || ' is wrong' FROM transactions x LEFT JOIN t USING (txn_id)
  WHERE (t.n, t.total, t.first, t.last, t.most, t.at, t.times, t.currencies, t.business, t.effective, t.days)
    IS DISTINCT FROM (2, 0, x.first_seq, x.first_seq + 1, x.amount_minor, x.created_at, 1, 1, x.business_date, x.effective_date, 1)
UNION ALL SELECT 'transaction ' || x.txn_id || ' has no event or no key' FROM transactions x
  LEFT JOIN outbox o USING (txn_id, tenant) LEFT JOIN idempotency i USING (txn_id, tenant) WHERE o.txn_id IS NULL OR i.txn_id IS NULL OR i.request_hash <> x.request_hash
UNION ALL SELECT 'event ' || outbox_seq || ' has a wrong number' FROM o WHERE outbox_seq <> place OR tenant_seq <> tenant_place
UNION ALL SELECT 'counter ' || coalesce(c.name, n.name) || ' is wrong' FROM cell_counters c FULL JOIN (
  SELECT 'seq' AS name, max(seq) AS last FROM entries HAVING count(*) > 0
  UNION ALL SELECT 'outbox_seq', max(outbox_seq) FROM outbox HAVING count(*) > 0
  UNION ALL SELECT 'tenant_seq/' || tenant, max(tenant_seq) FROM outbox GROUP BY tenant) n USING (name) WHERE c.last IS DISTINCT FROM n.last`)
}

// ===== Connections =====

// wire is a network connection that calls before for everything that it sends. It
// is suitable for tests of a slow or broken network, because an error of before
// means that nothing was sent. It is safe for concurrent use as far as before is.
type wire struct {
	net.Conn                         // The real connection
	before   func(sent string) error // Gets the bytes, after TLS if there is any. Statements are in them when they are sent for the first time.
}

// Write calls before, and sends b if that returned no error.
func (w wire) Write(b []byte) (int, error) {
	if err := w.before(string(b)); err != nil {
		return 0, err
	}
	return w.Conn.Write(b)
}

// watch makes every connection of c call before.
func watch(c Config, before func(sent string) error) {
	c.Connection.AfterNetConnect = func(_ context.Context, _ *pgconn.Config, n net.Conn) (net.Conn, error) {
		return wire{n, before}, nil
	}
}

// onFirst returns a function for watch that calls do the first time that text is
// sent.
func onFirst(text string, do func() error) func(string) error {
	var once sync.Once
	return func(sent string) (err error) {
		if strings.Contains(sent, text) {
			once.Do(func() { err = do() })
		}
		return err
	}
}

// atCommit returns a function for watch that calls do for the COMMIT of the first
// posting. The one of a pruning before it doesn't count.
func atCommit(do func() error) func(string) error {
	var mu sync.Mutex
	posted := false
	var once sync.Once
	return func(sent string) (err error) {
		mu.Lock()
		posted = posted || strings.Contains(sent, "INSERT INTO entries")
		now := posted && isCommit(sent)
		mu.Unlock()
		if now {
			once.Do(func() { err = do() })
		}
		return err
	}
}

// holdCommit keeps the first posting of c at its commit until release is closed,
// but not longer than 3 s, so that a broken writer can't hang a test. reached is
// closed when the commit is there.
func holdCommit(c Config) (reached, release chan struct{}) {
	reached, release = make(chan struct{}), make(chan struct{})
	watch(c, atCommit(func() error {
		close(reached)
		select {
		case <-release:
		case <-time.After(3 * time.Second):
		}
		return nil
	}))
	return reached, release
}

// deafConn is a network connection that loses the server's answer to the first
// COMMIT after a posting. It is suitable for tests of an unknown outcome: the
// server has committed, and the writer can't know. It is safe for concurrent use as
// far as net.Conn is.
type deafConn struct {
	net.Conn // The real connection

	mu     *sync.Mutex // Guards the two below
	posted *bool       // An entry was sent
	deaf   *bool       // The COMMIT after it was sent
}

// Write sends b, and remembers what it was. It has the errors of the real
// connection.
func (c deafConn) Write(b []byte) (int, error) {
	c.mu.Lock()
	*c.posted = *c.posted || strings.Contains(string(b), "INSERT INTO entries")
	*c.deaf = *c.deaf || *c.posted && isCommit(string(b))
	c.mu.Unlock()
	return c.Conn.Write(b)
}

// Read returns what the server sent, and nothing more after the COMMIT.
func (c deafConn) Read(b []byte) (int, error) {
	for {
		n, err := c.Conn.Read(b)
		c.mu.Lock()
		deaf := *c.deaf
		c.mu.Unlock()
		if !deaf || err != nil {
			return n, err
		}
	}
}

// deaf returns a function that makes a deafConn of the first connection. Later ones
// lose nothing.
func deaf() func(net.Conn) net.Conn {
	var used atomic.Bool
	return func(n net.Conn) net.Conn {
		if !used.CompareAndSwap(false, true) {
			return n
		}
		return deafConn{n, new(sync.Mutex), new(bool), new(bool)}
	}
}

// mute is a network connection that nothing gets through in either direction once
// quiet is true, and nobody gets an error. It is suitable for tests of a network
// that drops everything: only a limit of the writer's own ends the wait. It is safe
// for concurrent use as far as net.Conn is.
type mute struct {
	net.Conn              // The real connection
	quiet    *atomic.Bool // Nothing gets through anymore
}

// Write sends b, or only says so if the connection is quiet.
func (m mute) Write(b []byte) (int, error) {
	if m.quiet.Load() {
		return len(b), nil
	}
	return m.Conn.Write(b)
}

// Read returns what the server sent, and nothing if the connection is quiet. It
// returns an error once a deadline has passed.
func (m mute) Read(b []byte) (int, error) {
	for {
		n, err := m.Conn.Read(b)
		if err != nil || !m.quiet.Load() {
			return n, err
		}
	}
}

// afterConnect returns wrap in the form that the driver takes.
func afterConnect(wrap func(net.Conn) net.Conn) func(context.Context, *pgconn.Config, net.Conn) (net.Conn, error) {
	return func(_ context.Context, _ *pgconn.Config, n net.Conn) (net.Conn, error) { return wrap(n), nil }
}

// silent is a network connection that can go silent: it sends nothing more, and
// the server doesn't learn that it was closed. It is suitable for tests of a session
// that stays on the server. It is safe for concurrent use as far as net.Conn is.
type silent struct {
	net.Conn              // The real connection
	gone     *atomic.Bool // Nothing gets through anymore
}

// Write sends b, or returns an error if the connection is gone.
func (s *silent) Write(b []byte) (int, error) {
	if s.gone.Load() {
		return 0, errNetwork
	}
	return s.Conn.Write(b)
}

// Close closes the connection, or does nothing if it is gone.
func (s *silent) Close() error {
	if s.gone.Load() {
		return nil
	}
	return s.Conn.Close()
}

// commitSent is the whole statement COMMIT as the driver sends it, with its length.
const commitSent = "\x0bcommit\x00"

// isCommit says if sent has the statement COMMIT.
func isCommit(sent string) bool { return strings.Contains(sent, commitSent) }

// errNetwork is the error of a broken connection.
var errNetwork = errors.New("the network is gone")

// ===== Signals =====

// recorder keeps what a writer logs, counts and traces. It is suitable as the
// Logger, Metrics and Tracer of a test. All methods are safe for concurrent use.
type recorder struct {
	mu     sync.Mutex               // Guards the fields below
	lines  []string                 // Level, message and values
	counts map[string]int           // Metric and labels -> how often it was recorded
	times  map[string]time.Duration // Metric -> its last duration
	spans  map[string]int           // Name, status, cell and location -> how many ended
}

// newRecorder returns an empty recorder, and puts it into c.
func newRecorder(c *Config) *recorder {
	r := &recorder{counts: map[string]int{}, times: map[string]time.Duration{}, spans: map[string]int{}}
	c.Logger, c.Metrics, c.Tracer = recordedLogger{r, nil}, recordedMetrics{r}, recordedTracer{r}
	return r
}

// count returns how often the metric name was recorded with only the labels cell=17
// and location=A.
func (r *recorder) count(name string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.counts[name+" map[cell:17 location:A]"]
}

// last returns the last duration of the metric name, or zero.
func (r *recorder) last(name string) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.times[name]
}

// all returns a copy of the lines, the names in counts and the names in spans.
func (r *recorder) all() (lines, counts, spans []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.lines), slices.Sorted(maps.Keys(r.counts)), slices.Sorted(maps.Keys(r.spans))
}

// recordedLogger is the Logger of a recorder. It is suitable for one Config. It is
// safe for concurrent use.
type recordedLogger struct {
	r    *recorder // Gets the lines
	with []any     // Of every line
}

// add adds a line.
func (l recordedLogger) add(level, msg string, kv []any) {
	l.r.mu.Lock()
	defer l.r.mu.Unlock()
	l.r.lines = append(l.r.lines, fmt.Sprint(level, " ", msg, " ", append(slices.Clone(l.with), kv...)))
}

// Debug adds a line.
func (l recordedLogger) Debug(_ context.Context, msg string, kv ...any) { l.add("DEBUG", msg, kv) }

// Info adds a line.
func (l recordedLogger) Info(_ context.Context, msg string, kv ...any) { l.add("INFO", msg, kv) }

// Warn adds a line.
func (l recordedLogger) Warn(_ context.Context, msg string, kv ...any) { l.add("WARN", msg, kv) }

// Error adds a line.
func (l recordedLogger) Error(_ context.Context, msg string, kv ...any) { l.add("ERROR", msg, kv) }

// With returns a Logger that adds kv to every line.
func (l recordedLogger) With(kv ...any) observability.Logger {
	return recordedLogger{l.r, append(slices.Clone(l.with), kv...)}
}

// recordedMetrics is the Metrics of a recorder. It is suitable for one Config. It
// is safe for concurrent use.
type recordedMetrics struct {
	r *recorder // Gets the counts and the times
}

// add counts a call.
func (m recordedMetrics) add(name string, labels map[string]string) {
	m.r.mu.Lock()
	defer m.r.mu.Unlock()
	m.r.counts[fmt.Sprint(name, " ", labels)]++
}

// IncrementCounter counts the call.
func (m recordedMetrics) IncrementCounter(n string, l map[string]string) { m.add(n, l) }

// AddCounter counts the call.
func (m recordedMetrics) AddCounter(n string, _ float64, l map[string]string) { m.add(n, l) }

// SetGauge counts the call.
func (m recordedMetrics) SetGauge(n string, _ float64, l map[string]string) { m.add(n, l) }

// RecordHistogram counts the call.
func (m recordedMetrics) RecordHistogram(n string, _ float64, l map[string]string) { m.add(n, l) }

// RecordDuration keeps the time and counts the call. A time of zero or below
// counts under another name.
func (m recordedMetrics) RecordDuration(n string, d time.Duration, l map[string]string) {
	if d <= 0 || d > waitLimit {
		n += " with a wrong time"
	}
	m.add(n, l)
	m.r.mu.Lock()
	defer m.r.mu.Unlock()
	m.r.times[n] = d
}

// recordedTracer is the Tracer of a recorder. It is suitable for one Config. It is
// safe for concurrent use.
type recordedTracer struct {
	r *recorder // Gets the spans
}

// Start returns a span that counts its end.
func (t recordedTracer) Start(ctx context.Context, name string) (context.Context, observability.Span) {
	return ctx, &recordedSpan{r: t.r, name: name, status: "no status"}
}

// recordedSpan is a span of a recorder. It is suitable for one goroutine.
type recordedSpan struct {
	r        *recorder // Gets the span when it ends
	name     string    // As Start got it
	status   string    // "ok", "error", or "no status"
	cell     string    // The attributes cell and location, one after the other
	recorded bool      // RecordError was called
}

// SetStatus keeps the status.
func (s *recordedSpan) SetStatus(c observability.StatusCode, _ string) {
	s.status = map[observability.StatusCode]string{observability.StatusOK: "ok", observability.StatusError: "error"}[c]
}

// SetAttributes keeps the cell and the location.
func (s *recordedSpan) SetAttributes(a map[string]string) { s.cell = a["cell"] + a["location"] }

// RecordError remembers that there was an error.
func (s *recordedSpan) RecordError(error) { s.recorded = true }

// End counts the span. One whose status and error don't match counts under another
// name.
func (s *recordedSpan) End() {
	s.r.mu.Lock()
	defer s.r.mu.Unlock()
	if s.recorded != (s.status == "error") {
		s.status += " without its error"
	}
	s.r.spans[s.name+" "+s.status+" "+s.cell]++
}
