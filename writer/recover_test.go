package writer

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/aetomala/active-active-ledger/internal/testutil"
)

// ===== Lost Commits =====

// fate is what the network does with a COMMIT and its answer. It is suitable as a
// constant. It is a plain value, so copies are safe for concurrent use.
type fate int

const (
	arrives    fate = iota // Nothing is lost
	refused                // It isn't sent, and both sides learn that the connection is gone
	answerLost             // The server commits, and the writer doesn't learn it
	lost                   // It isn't sent, and nobody learns anything
	late                   // It is sent when the writer has given up, and nobody learns anything
)

// lateBy is how long the COMMIT of late takes.
const lateBy = 1500 * time.Millisecond

// network decides the fate of each COMMIT of a writer's batches and prunings. It is
// suitable for all connections of one Config. All methods are safe for concurrent use.
type network struct {
	mu    sync.Mutex    // Guards the fields below
	fates []fate        // Of the next commits, in order. The later ones arrive.
	at    func()        // Called before a commit with another fate than arrives. Nil: nothing.
	conns []net.Conn    // Every connection, so that the garbage collector closes none that the writer forgot
	dials *atomic.Int64 // Connections that were made, also one that only cancels
}

// newNetwork returns a network that loses nothing yet, for the connections of c.
func newNetwork(c Config) *network {
	n := &network{dials: dialed(c)}
	c.Connection.AfterNetConnect = afterConnect(func(real net.Conn) net.Conn {
		n.mu.Lock()
		defer n.mu.Unlock()
		n.conns = append(n.conns, real)
		return &lossy{Conn: real, network: n}
	})
	return n
}

// next sets the fates of the next commits.
func (n *network) next(at func(), fates ...fate) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.at, n.fates = at, fates
}

// take returns the fate of the commit that is about to be sent.
func (n *network) take() fate {
	n.mu.Lock()
	if len(n.fates) == 0 {
		n.mu.Unlock()
		return arrives
	}
	f, at := n.fates[0], n.at
	n.fates = n.fates[1:]
	n.mu.Unlock()
	if f != arrives && at != nil {
		at()
	}
	return f
}

// lossy is a connection of a network. It is safe for concurrent use as far as
// net.Conn is.
type lossy struct {
	net.Conn          // The real connection
	network  *network // Decides

	mu    sync.Mutex // Guards the fields below
	batch bool       // The fence was read for a batch, so the next COMMIT isn't the one of a start
	fate  fate       // Of the COMMIT. Until then arrives.
}

// Write sends b, or does with it what the fate of the COMMIT says.
func (c *lossy) Write(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fate == lost || c.fate == late {
		return len(b), nil
	}
	c.batch = c.batch || strings.Contains(string(b), "FOR SHARE")
	if c.batch && c.fate == arrives && isCommit(string(b)) {
		c.fate = c.network.take()
		switch c.fate {
		case refused:
			return 0, errNetwork
		case late:
			sent := slices.Clone(b)
			time.AfterFunc(lateBy, func() { _, _ = c.Conn.Write(sent) })
			return len(b), nil
		case lost:
			return len(b), nil
		}
	}
	return c.Conn.Write(b)
}

// Read returns what the server sent, and nothing more once something is lost.
func (c *lossy) Read(b []byte) (int, error) {
	for {
		n, err := c.Conn.Read(b)
		c.mu.Lock()
		f := c.fate
		c.mu.Unlock()
		if err != nil || f == arrives || f == refused {
			return n, err
		}
	}
}

// Close closes the connection. If the server mustn't learn it, it only ends the
// reading, and closes when the server has long ended the session itself.
func (c *lossy) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fate != lost && c.fate != late {
		return c.Conn.Close()
	}
	time.AfterFunc(4*time.Second, func() { _ = c.Conn.Close() })
	return c.Conn.SetReadDeadline(time.Now())
}

// ===== Tests =====

var _ = Describe("An unknown commit", func() {
	const (
		unavailable = "no answer, try again with the same key"
		waiting     = "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'"
		sessions    = "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND usename = '" + testutil.WriteLogin + "'"
	)
	var (
		ctx    context.Context
		cancel context.CancelFunc
		name   string
		db     *pgx.Conn // As the administrator
		c      Config
		r      *recorder
		n      *network
	)

	BeforeEach(func() {
		ctx, cancel = context.WithTimeout(context.Background(), waitLimit)
		DeferCleanup(func() { cancel() })
		name = newCell(ctx)
		db = testutil.Connect(ctx, "", name)
		c = configOf(name)
		n = newNetwork(c)
	})

	// run returns a running writer whose first pruning is over, and sets r to its signals.
	run := func(l limits) *Writer {
		GinkgoHelper()
		r = newRecorder(&c)
		w := started(ctx, c, l)
		Eventually(ctx, func() []string { lines, _, _ := r.all(); return lines }).Should(ContainElement(HavePrefix("DEBUG old keys are deleted")))
		return w
	}
	// outcomes returns what the writer has found out so far.
	outcomes := func() []string {
		lines, _, _ := r.all()
		var all []string
		for _, l := range lines {
			if _, rest, ok := strings.Cut(l, "INFO the outcome of a commit is known [cell 17 outcome "); ok {
				outcome, _, _ := strings.Cut(rest, " took ")
				all = append(all, outcome)
			}
		}
		return all
	}
	// failed returns how many tries have ended without an answer. A try can dial more
	// than once, because a name can have several addresses.
	failed := func() int {
		lines, _, _ := r.all()
		return strings.Count(strings.Join(lines, "\n"), "DEBUG the outcome of a commit isn't known yet [")
	}
	// ending returns the line that says why the writer ended. The driver's errors can have
	// line breaks, one for each address.
	ending := func() string {
		lines, _, _ := r.all()
		for _, l := range lines {
			if strings.HasPrefix(l, "ERROR the writer has ended by itself [cell 17 error the outcome of a commit is unknown: ") {
				return l
			}
		}
		return ""
	}
	// breaking makes the connection break once when at is sent after arm was called.
	breaking := func(at string) (arm func()) {
		var armed atomic.Bool
		var once sync.Once
		real := c.Connection.AfterNetConnect
		c.Connection.AfterNetConnect = afterConnect(func(plain net.Conn) net.Conn {
			inner, _ := real(ctx, nil, plain)
			return wire{inner, func(sent string) (err error) {
				if armed.Load() && strings.Contains(sent, at) {
					once.Do(func() { err = errNetwork })
				}
				return err
			}}
		})
		return func() { armed.Store(true) }
	}
	// broken returns SQL after which reading the buckets fails with code.
	broken := func(code string) string {
		return `ALTER TABLE cell_buckets RENAME TO real_buckets;
CREATE FUNCTION f() RETURNS smallint LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'broken by a test' USING ERRCODE = '` + code + `'; END $$;
CREATE VIEW cell_buckets AS SELECT f() AS bucket;
GRANT SELECT ON cell_buckets TO ledger_writer`
	}
	// muting makes each connection go silent when at is sent after arm was called: it
	// sends nothing more. It closes silent the first time.
	muting := func(at string) (arm func(), silent chan struct{}) {
		var armed atomic.Bool
		var once sync.Once
		silent = make(chan struct{})
		real := c.Connection.AfterNetConnect
		c.Connection.AfterNetConnect = afterConnect(func(plain net.Conn) net.Conn {
			inner, _ := real(ctx, nil, plain)
			quiet := new(atomic.Bool)
			return wire{mute{inner, quiet}, func(sent string) error {
				if armed.Load() && strings.Contains(sent, at) {
					quiet.Store(true)
					once.Do(func() { close(silent) })
				}
				return nil
			}}
		})
		return func() { armed.Store(true) }, silent
	}
	// behind runs sql in one transaction that gets the fence after the lost batch and
	// before the search.
	behind := func(sql string) func() {
		GinkgoHelper()
		other, over := testutil.Connect(ctx, "", name), make(chan struct{})
		began := false
		DeferCleanup(func() { // Before the connection closes
			if began {
				<-over
			}
		})
		return func() {
			began = true
			go func() {
				defer close(over)
				defer GinkgoRecover()
				for _, each := range []string{"BEGIN", "SELECT 1 FROM cell_fence FOR UPDATE", sql, "COMMIT"} {
					testutil.Run(ctx, other, each)
				}
			}()
			for testutil.Read[int](ctx, db, waiting) == 0 {
				time.Sleep(5 * time.Millisecond)
			}
		}
	}
	// hold keeps the fence locked until the returned function is called.
	hold := func() (release func()) {
		GinkgoHelper()
		tx, err := testutil.Connect(ctx, "", name).Begin(ctx)
		Expect(err).NotTo(HaveOccurred())
		_, err = tx.Exec(ctx, "SELECT 1 FROM cell_fence FOR SHARE")
		Expect(err).NotTo(HaveOccurred())
		return func() { _ = tx.Rollback(ctx) }
	}

	// ===== PHASE 1: Core Operations =====
	Describe("Phase 1: Core Operations", func() {
		DescribeTable("ends with the answer that the tables have, and the writer goes on", func(f fate, outcome, again string, least, most time.Duration) {
			// ===== STEP 1: Lose the Commit =====
			w := run(designLimits())
			Expect(one(ctx, w, transfer(alice, bob, 5))).To(Equal("201"))
			n.next(nil, f)
			it := transfer(alice, bob, 1)
			begun := time.Now()
			Expect(one(ctx, w, it)).To(Equal(unavailable))
			Expect(time.Since(begun)).To(BeNumerically("<", 1300*time.Millisecond))

			// ===== STEP 2: Wait for the Outcome =====
			begun = time.Now()
			Eventually(ctx, outcomes).Should(Equal([]string{outcome}))
			Expect(time.Since(begun)).To(And(BeNumerically(">=", least), BeNumerically("<", most)))

			// ===== STEP 3: Go On With the Same Writer =====
			Expect(one(ctx, w, it)).To(Equal(again))
			Expect(one(ctx, w, transfer(alice, bob, 7))).To(Equal("201"))
			Expect(w.Err()).NotTo(HaveOccurred())
			Expect(testutil.List(ctx, db, "SELECT epoch::text FROM cell_owners")).To(Equal([]string{"1"}))
			Expect(testutil.Read[int64](ctx, db, fmt.Sprint("SELECT balance_minor FROM accounts WHERE id = ", bob))).To(Equal(int64(13)))
			Expect(problems(ctx, db)).To(BeEmpty())
			Expect(n.dials.Load()).To(Equal(int64(2)))

			// ===== STEP 4: Compare the Signals =====
			Expect(r.count("commit_unknown_total")).To(Equal(1))
			Expect(r.count("batch_refused_total")).To(Equal(0))
			lines, _, spans := r.all()
			Expect(spans).To(ContainElement("writer.recover ok 17A"))
			Expect(lines).To(ContainElement(MatchRegexp(`^ERROR a commit returned an error \[cell 17 error .* xid [1-9][0-9]* pid [1-9][0-9]*\]$`)))
			Expect(lines).To(ContainElement(MatchRegexp(`^INFO the outcome of a commit is known \[cell 17 outcome ` + outcome + ` took [0-9.]+m?s tries 1\]$`)))
		},
			Entry("when it was never sent", refused, "gone", "201", time.Duration(0), 400*time.Millisecond),
			Entry("when its answer is lost", answerLost, "committed", "201 again", time.Duration(0), 400*time.Millisecond),
			Entry("when it is lost and the session stays open", lost, "gone", "201", 700*time.Millisecond, 1500*time.Millisecond),
			Entry("when it arrives late", late, "committed", "201 again", 300*time.Millisecond, 900*time.Millisecond),
		)

		DescribeTable("knows a batch that only declined", func(f fate, outcome, again string) {
			w := run(designLimits())
			n.next(nil, f)
			it := transfer(alice, bob, 10001)
			Expect(one(ctx, w, it)).To(Equal(unavailable))
			Expect(one(ctx, w, it)).To(Equal(again))
			Expect(outcomes()).To(Equal([]string{outcome}))
		},
			Entry("and committed", answerLost, "committed", "422 again insufficient_funds"),
			Entry("and is gone", refused, "gone", "422 insufficient_funds"),
		)

		It("isn't misled by another bank's request with the same key", func() {
			w := run(designLimits())
			other := transfer(carol, dave, 1)
			Expect(one(ctx, w, other)).To(Equal("201"))
			it := transfer(alice, bob, 1)
			it.Key = other.Key
			n.next(nil, refused)
			Expect(one(ctx, w, it)).To(Equal(unavailable))
			Expect(one(ctx, w, it)).To(Equal("201"))
			Expect(outcomes()).To(Equal([]string{"gone"}))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		DescribeTable("finds a commit that arrives late for a login with another setting", func(set string) {
			testutil.Run(ctx, db, "ALTER ROLE "+testutil.WriteLogin+" IN DATABASE "+name+" SET "+set)
			w := run(designLimits())
			n.next(nil, late)
			it := transfer(alice, bob, 1)
			Expect(one(ctx, w, it)).To(Equal(unavailable))
			Expect(one(ctx, w, it)).To(Equal("201 again"))
			Expect(outcomes()).To(Equal([]string{"committed"}))
			Expect(problems(ctx, db)).To(BeEmpty())
		},
			Entry("that only reads", "default_transaction_read_only = on"),
			Entry("that reads one snapshot", "default_transaction_isolation = 'repeatable read'"),
			Entry("that is serializable", "default_transaction_isolation = serializable"),
		)

		DescribeTable("needs no key when a batch has only repeats", func(f fate) {
			w := run(designLimits())
			it := transfer(alice, bob, 1)
			Expect(one(ctx, w, it)).To(Equal("201"))
			n.next(nil, f)
			Expect(one(ctx, w, it)).To(Equal(unavailable))
			Expect(one(ctx, w, it)).To(Equal("201 again"))
			Expect(outcomes()).To(Equal([]string{"no new key"}))
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal("201"))
			Expect(problems(ctx, db)).To(BeEmpty())
		},
			Entry("and commits", answerLost),
			Entry("and is gone", refused),
		)

		DescribeTable("doesn't end the writer when it was a pruning's", func(f fate, left int) {
			testutil.Run(ctx, db, `INSERT INTO idempotency (tenant, key, request_hash, status_code, response, created_at)
SELECT 'bank-a', gen_random_uuid(), sha256(''), 422, '{}', now() - interval '721 hours'`)
			n.next(nil, f)
			r = newRecorder(&c)
			w := started(ctx, c, designLimits())
			Eventually(ctx, outcomes).Should(Equal([]string{"no new key"}))
			Expect(testutil.Read[int](ctx, db, "SELECT count(*) FROM idempotency")).To(Equal(left))
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal("201"))
			Expect(r.count("commit_unknown_total")).To(Equal(1))
			Expect(problems(ctx, db)).To(BeEmpty())
		},
			Entry("and it committed", answerLost, 0),
			Entry("and it is gone", refused, 1),
		)

		It("knows a batch of 50 with the first requests of two banks", func() {
			w := run(gathering())
			var all []Request
			for i := range 50 {
				all = append(all, transfer([]int64{alice, carol}[i%2], []int64{bob, dave}[i%2], int64(i+1)))
			}
			for i, f := range []fate{refused, answerLost} {
				n.next(nil, f)
				Expect(said(together(ctx, w, all...)...)).To(HaveEach(unavailable))
				Eventually(ctx, outcomes).Should(HaveLen(i + 1))
			}
			Expect(outcomes()).To(Equal([]string{"gone", "committed"}))
			Expect(said(together(ctx, w, all...)...)).To(HaveEach("201 again"))
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal("201"))
			Expect(testutil.Read[int](ctx, db, "SELECT count(*) FROM transactions")).To(Equal(51))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		DescribeTable("happens to one request of those that run one by one", func(f fate, second string) {
			// ===== STEP 1: Let balance_floor Refuse a Batch =====
			w := run(gathering())
			testutil.Run(ctx, db, `CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
  IF (SELECT count(*) FROM new) > 2 THEN RAISE EXCEPTION 'broken by a test' USING ERRCODE = '23514', CONSTRAINT = 'balance_floor'; END IF; RETURN NULL; END $$`)
			testutil.Run(ctx, db, "CREATE TRIGGER t AFTER INSERT ON entries REFERENCING NEW TABLE AS new FOR EACH STATEMENT EXECUTE FUNCTION f()")
			n.next(nil, arrives, f)
			all := []Request{transfer(alice, bob, 1), transfer(alice, bob, 2), transfer(alice, bob, 3)}
			Expect(said(together(ctx, w, all...)...)).To(Equal([]string{"201", unavailable, unavailable}))

			// ===== STEP 2: Send Them Again =====
			var again []string
			for _, it := range all {
				again = append(again, one(ctx, w, it))
			}
			Expect(again).To(Equal([]string{"201 again", second, "201"}))
			Expect(problems(ctx, db)).To(BeEmpty())
		},
			Entry("that committed", answerLost, "201 again"),
			Entry("that is gone", refused, "201"),
		)
	})

	// ===== PHASE 2: The Count of Failures =====
	Describe("Phase 2: The Count of Failures", func() {
		It("counts a batch that is gone, and the third in a row ends the writer", func() {
			w := run(designLimits())
			n.next(nil, refused, refused, refused)
			for range 3 {
				Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			}
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(And(MatchError(ErrFailing), Not(MatchError(ErrCommit))))
			Expect(outcomes()).To(Equal([]string{"gone", "gone", "gone"}))
			Expect(r.count("batch_refused_total")).To(Equal(0))
		})

		It("starts again after a batch that committed", func() {
			w := run(designLimits())
			n.next(nil, refused, refused, answerLost, refused, refused)
			for range 5 {
				Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			}
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal("201"))
			Expect(outcomes()).To(Equal([]string{"gone", "gone", "committed", "gone", "gone"}))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		It("stays as it is after a batch of repeats, whatever became of it", func() {
			w := run(designLimits())
			it := transfer(alice, bob, 1)
			Expect(one(ctx, w, it)).To(Equal("201"))
			n.next(nil, refused, refused, refused, answerLost, refused)
			for _, x := range []Request{transfer(alice, bob, 1), transfer(alice, bob, 1), it, it} {
				Expect(one(ctx, w, x)).To(Equal(unavailable))
			}
			Eventually(ctx, outcomes).Should(Equal([]string{"gone", "gone", "no new key", "no new key"}))
			Expect(w.Err()).NotTo(HaveOccurred())
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(MatchError(ErrFailing))
		})
	})

	// ===== PHASE 3: Error Cases =====
	Describe("Phase 3: Error Cases", func() {
		DescribeTable("starts over when the connection breaks", func(at string) {
			arm := breaking(at)
			w := run(designLimits())
			n.next(arm, answerLost)
			it := transfer(alice, bob, 1)
			Expect(one(ctx, w, it)).To(Equal(unavailable))
			Expect(one(ctx, w, it)).To(Equal("201 again"))
			Expect(outcomes()).To(Equal([]string{"committed"}))
			Expect(r.count("commit_unknown_total")).To(Equal(1))
			Expect(n.dials.Load()).To(Equal(int64(3)))
			Expect(problems(ctx, db)).To(BeEmpty())
		},
			Entry("while it connects", "database\x00"),
			Entry("at the check of the session", "current_setting"),
			Entry("at the beginning", "begin"),
			Entry("at the limit", "set_config"),
			Entry("at the lock", "FOR NO KEY UPDATE"),
			Entry("at the key", "SELECT EXISTS"),
			Entry("at the buckets", "FROM cell_buckets"),
			Entry("at the counters", "FROM cell_counters"),
			Entry("at the last entry", "FROM entries"),
			Entry("at the rollback", "rollback"),
		)

		DescribeTable("ends the writer when the cell isn't its own anymore", func(f fate, sql string) {
			w := run(designLimits())
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal("201"))
			Expect(one(ctx, w, transfer(carol, dave, 1))).To(Equal("201"))
			n.next(func() { testutil.Run(ctx, db, sql) }, f)
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(MatchError(ErrHistory))
			Expect(r.count("batch_refused_total")).To(Equal(1))
			Expect(outcomes()).To(BeEmpty())
			_, _, spans := r.all()
			Expect(spans).To(ContainElement("writer.recover error 17A"))
		},
			Entry("with a counter that is higher", refused, "UPDATE cell_counters SET last = 2 WHERE name = 'tenant_seq/bank-b'"),
			Entry("with a counter that is higher, after a batch that committed", answerLost, "UPDATE cell_counters SET last = 2 WHERE name = 'tenant_seq/bank-b'"),
			Entry("with a counter that is gone", refused, "DELETE FROM cell_counters WHERE name = 'tenant_seq/bank-b'"),
			Entry("with a counter that is new", refused, "INSERT INTO cell_counters VALUES ('tenant_seq/bank-c', 1)"),
			Entry("with another hash", refused, "UPDATE entries SET hash = sha256('') WHERE seq = 4"),
			Entry("without its last entry", refused, "DELETE FROM entries WHERE seq = 4"),
		)

		DescribeTable("compares the cell also after a batch of repeats", func(sql string, want error) {
			w := run(designLimits())
			it := transfer(alice, bob, 1)
			Expect(one(ctx, w, it)).To(Equal("201"))
			n.next(behind(sql), refused)
			Expect(one(ctx, w, it)).To(Equal(unavailable))
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(MatchError(want))
			Expect(outcomes()).To(BeEmpty())
		},
			Entry("with a newer epoch", "UPDATE cell_fence SET epoch = epoch + 1", ErrFenced),
			Entry("with another hash", "UPDATE entries SET hash = sha256('') WHERE seq = 2", ErrHistory),
		)

		DescribeTable("keeps an answer that is final when the connection breaks after it", func(want error, sql string) {
			arm := breaking("rollback")
			w := run(designLimits())
			change := behind(sql)
			n.next(func() { arm(); change() }, refused)
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(MatchError(want))
			Expect(n.dials.Load()).To(Equal(int64(2)))
		},
			Entry("for a newer epoch", ErrFenced, "UPDATE cell_fence SET epoch = epoch + 1"),
			Entry("for a changed cell", ErrHistory, "INSERT INTO cell_counters VALUES ('tenant_seq/bank-c', 1)"),
		)

		DescribeTable("names the error of the commit too when another error ends the writer", func(sql string, want error, text string) {
			w := run(designLimits())
			n.next(behind(strings.ReplaceAll(sql, "this_database", name)), refused)
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(And(MatchError(want), Not(MatchError(ErrCommit))))
			lines, _, spans := r.all()
			Expect(lines).To(ContainElement("ERROR the writer has ended by itself [cell 17 error " + text +
				", when it looked for a commit with: the outcome of a commit is unknown: write failed: the network is gone]"))
			Expect(spans).To(ContainElement("writer.recover error 17A"))
		},
			Entry("for a newer epoch", "UPDATE cell_fence SET epoch = epoch + 1", ErrFenced, "a newer epoch exists: 2, and this writer has 1"),
			Entry("for foreign keys that are off", "ALTER ROLE "+testutil.WriteLogin+" IN DATABASE this_database SET session_replication_role = replica",
				ErrReplication, "session_replication_role isn't origin: replica"),
			Entry("for a changed cell", "INSERT INTO cell_counters VALUES ('tenant_seq/bank-c', 1)", ErrHistory,
				`the cell isn't as its writer left it: the outcome of the batch is "gone"`),
		)

		DescribeTable("ends the writer when the cell changes between the commit and the search", func(f fate, sql string, want error, pages int) {
			w := run(designLimits())
			n.next(behind(sql), f)
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(And(MatchError(want), Not(MatchError(ErrCommit))))
			Expect(r.count("batch_refused_total")).To(Equal(pages))
		},
			Entry("and the fence is gone", refused, "DELETE FROM cell_fence", ErrFenced, 0),
			Entry("and a batch that committed has another hash", answerLost, "UPDATE entries SET hash = sha256('') WHERE seq = 2", ErrHistory, 1),
		)

		It("counts one commit for two tries, and names no bank and no account", func() {
			arm := breaking("SELECT EXISTS")
			w := run(designLimits())
			n.next(func() {
				arm()
				testutil.Run(ctx, db, "INSERT INTO cell_counters VALUES ('tenant_seq/bank-c', 1)")
			}, refused)
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(MatchError(ErrHistory))
			Expect(failed()).To(Equal(2))
			Expect(r.count("commit_unknown_total")).To(Equal(1))
			lines, _, _ := r.all()
			Expect(strings.Join(lines, "\n")).NotTo(MatchRegexp(fmt.Sprintf("bank-|actor-|%d|%d", alice, bob)))
		})

		It("finds out what an error of the commit itself means, and closes a connection that still works", func() {
			// ===== STEP 1: Let the Server Refuse Commits =====
			w := run(designLimits())
			testutil.Run(ctx, db, "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'broken by a test' USING ERRCODE = '23505'; END $$")
			testutil.Run(ctx, db, "CREATE CONSTRAINT TRIGGER t AFTER INSERT ON transactions DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION f()")
			it := transfer(alice, bob, 1)
			Expect(one(ctx, w, it)).To(Equal(unavailable))
			Eventually(ctx, outcomes).Should(Equal([]string{"gone"}))
			Expect(n.dials.Load()).To(Equal(int64(2)))
			Eventually(ctx, func() int { return testutil.Read[int](ctx, db, sessions) }).Should(Equal(1))

			// ===== STEP 2: Send It Again =====
			testutil.Run(ctx, db, "DROP TRIGGER t ON transactions")
			Expect(one(ctx, w, it)).To(Equal("201"))
			Expect(r.count("commit_unknown_total")).To(Equal(1))
			Expect(r.count("batch_refused_total")).To(Equal(0))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		It("says nothing about the batch when a newer writer has stored the same key", func() {
			w := run(designLimits())
			it := transfer(alice, bob, 1)
			newer := make(chan *Writer, 1)
			n.next(func() { // The newer writer waits for the batch before this one does
				go func() {
					defer GinkgoRecover()
					newer <- started(ctx, configOf(name), designLimits())
				}()
				for testutil.Read[int](ctx, db, waiting) == 0 {
					time.Sleep(5 * time.Millisecond)
				}
			}, lost)
			Expect(one(ctx, w, it)).To(Equal(unavailable))
			var next *Writer
			Eventually(ctx, newer).Should(Receive(&next))
			Expect(one(ctx, next, it)).To(Equal("201"))
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(And(MatchError(ErrFenced), Not(MatchError(ErrCommit))))
			Expect(outcomes()).To(BeEmpty())
			Expect(one(ctx, next, it)).To(Equal("201 again"))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		It("goes on when a start had raised the epoch and then failed", func() {
			// ===== STEP 1: Let a Start Wait for the Batch =====
			w := run(designLimits())
			newer, err := testutil.Connect(ctx, "", name).Begin(ctx)
			Expect(err).NotTo(HaveOccurred())
			raised := make(chan error, 1)
			n.next(func() {
				go func() {
					_, err := newer.Exec(ctx, "UPDATE cell_fence SET epoch = epoch + 1")
					raised <- err
				}()
				for testutil.Read[int](ctx, db, waiting) == 0 {
					time.Sleep(5 * time.Millisecond)
				}
			}, answerLost)
			it := transfer(alice, bob, 1)
			Expect(one(ctx, w, it)).To(Equal(unavailable))
			Eventually(ctx, raised).Should(Receive(BeNil()))

			// ===== STEP 2: Let It Fail While the Writer Waits for It =====
			Eventually(ctx, func() int { return testutil.Read[int](ctx, db, waiting) }).Should(Equal(1))
			Expect(outcomes()).To(BeEmpty())
			Expect(newer.Rollback(ctx)).To(Succeed())
			Expect(one(ctx, w, it)).To(Equal("201 again"))
			Expect(outcomes()).To(Equal([]string{"committed"}))
			Expect(problems(ctx, db)).To(BeEmpty())
		})
	})

	// ===== PHASE 4: Limits and Stop =====
	Describe("Phase 4: Limits and Stop", func() {
		It("waits for a lock longer than a statement may take, and not longer than its limit", func() {
			l := designLimits()
			l.resolve = 1200 * time.Millisecond
			w := run(l)
			release := hold()
			defer release()
			n.next(nil, refused)
			begun := time.Now()
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(time.Since(begun)).To(BeNumerically("~", 1250*time.Millisecond, 100*time.Millisecond))
			Expect(w.Err()).To(MatchError(ErrCommit))
			Expect(n.dials.Load()).To(Equal(int64(2)))
			Eventually(ctx, func() int { return testutil.Read[int](ctx, db, sessions) }, time.Second).Should(Equal(0))
		})

		It("has one limit for all its tries, with a pause between them", func() {
			l := designLimits()
			l.resolve = 500 * time.Millisecond
			errAway := errors.New("nobody is there")
			var away atomic.Bool
			dial := c.Connection.DialFunc
			c.Connection.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
				if away.Load() {
					return nil, errAway
				}
				return dial(ctx, network, addr)
			}
			w := run(l)
			n.next(func() { away.Store(true) }, refused)
			begun := time.Now()
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(time.Since(begun)).To(BeNumerically("~", 550*time.Millisecond, 100*time.Millisecond))
			Expect(failed()).To(BeNumerically("~", 9, 2))
			Expect(w.Err()).To(And(MatchError(ErrCommit), MatchError(errAway)))
			Expect(ending()).To(MatchRegexp("(?s)ended at try [0-9]+ after 5[0-9.]+ms: .*nobody is there"))
			_, _, spans := r.all()
			Expect(spans).To(ContainElement("writer.recover error 17A"))
		})

		DescribeTable("gives up after its limit when nobody answers", func(at string) {
			l := designLimits()
			l.resolve = 400 * time.Millisecond
			arm, _ := muting(at)
			w := run(l)
			n.next(arm, refused)
			begun := time.Now()
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(time.Since(begun)).To(BeNumerically("<", 800*time.Millisecond))
			Expect(w.Err()).To(MatchError(ErrCommit))
		},
			Entry("while it connects", "database\x00"),
			Entry("at the check of the session", "current_setting"),
			Entry("at the beginning", "begin"),
			Entry("at the limit", "set_config"),
			Entry("at the lock", "FOR NO KEY UPDATE"),
			Entry("at the key", "SELECT EXISTS"),
			Entry("at the buckets", "FROM cell_buckets"),
			Entry("at the counters", "FROM cell_counters"),
			Entry("at the last entry", "FROM entries"),
		)

		DescribeTable("ends at once with Stop when nobody answers", func(at string) {
			arm, silent := muting(at)
			w := run(designLimits())
			n.next(arm, refused)
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(ctx, silent).Should(BeClosed())
			begun := time.Now()
			Expect(w.Stop(ctx)).To(Succeed())
			Expect(time.Since(begun)).To(BeNumerically("<", 300*time.Millisecond))
		},
			Entry("while it connects", "database\x00"),
			Entry("at the check of the session", "current_setting"),
			Entry("at the beginning", "begin"),
			Entry("at the limit", "set_config"),
			Entry("at the lock", "FOR NO KEY UPDATE"),
			Entry("at the key", "SELECT EXISTS"),
			Entry("at the buckets", "FROM cell_buckets"),
			Entry("at the counters", "FROM cell_counters"),
			Entry("at the last entry", "FROM entries"),
			Entry("at the rollback", "rollback"),
		)

		It("gives the rollback the time of a batch, and keeps the answer", func() {
			l := designLimits()
			l.statements = 400 * time.Millisecond
			arm, silent := muting("rollback")
			w := run(l)
			n.next(arm, answerLost)
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(ctx, silent).Should(BeClosed())
			begun := time.Now()
			Eventually(ctx, outcomes).Should(Equal([]string{"committed"}))
			Expect(time.Since(begun)).To(BeNumerically("~", 400*time.Millisecond, 100*time.Millisecond))
			Expect(w.Err()).NotTo(HaveOccurred())
		})

		It("gives a later try only what is left, on the server too", func() {
			l := designLimits()
			l.resolve = 2 * time.Second
			arm := breaking("FOR NO KEY UPDATE")
			inner := c.Connection.AfterNetConnect
			c.Connection.AfterNetConnect = afterConnect(func(plain net.Conn) net.Conn {
				conn, _ := inner(ctx, nil, plain)
				return wire{conn, func(sent string) error {
					if strings.Contains(sent, "FOR NO KEY UPDATE") && failed() == 0 {
						time.Sleep(1500 * time.Millisecond)
					}
					return nil
				}}
			})
			w := run(l)
			release := hold()
			defer release()
			n.next(arm, refused)
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(failed()).To(Equal(2))
			Eventually(ctx, func() int { return testutil.Read[int](ctx, db, sessions) }, time.Second).Should(Equal(0))
		})

		It("gives a statement a limit also when no time is left", func() {
			conn, err := connect(ctx, c.Connection)
			Expect(err).NotTo(HaveOccurred())
			defer func() { _ = conn.Close(ctx) }()
			for _, left := range []time.Duration{time.Microsecond, 0, -time.Second} {
				tx, err := begin(ctx, conn)
				Expect(err).NotTo(HaveOccurred())
				Expect(limitStatements(ctx, tx, left)).To(Succeed())
				_, err = tx.Exec(ctx, "SELECT pg_sleep(0.2)")
				Expect(testutil.Code(err)).To(Equal("57014"), left.String())
				Expect(tx.Rollback(ctx)).To(Succeed())
			}
		})

		DescribeTable("ends at once with an error that can't go away, and logs it", func(sql, text string) {
			w := run(designLimits())
			n.next(func() { testutil.Run(ctx, db, sql) }, refused)
			begun := time.Now()
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(time.Since(begun)).To(BeNumerically("<", 500*time.Millisecond))
			Expect(w.Err()).To(MatchError(ErrCommit))
			Expect(ending()).To(MatchRegexp("(?s)the network is gone, and the search for it ended at try 1 after [0-9.]+ms: read the buckets: ERROR: " + text))
			Expect(n.dials.Load()).To(Equal(int64(2)))
			Expect(r.count("batch_refused_total")).To(Equal(0))
		},
			Entry("for a missing right", "REVOKE SELECT ON cell_buckets FROM ledger_writer", `permission denied for table cell_buckets \(SQLSTATE 42501\)`),
			Entry("for too little memory", broken("53200"), `broken by a test \(SQLSTATE 53200\)`),
			Entry("for an error of the disk", broken("58030"), `broken by a test \(SQLSTATE 58030\)`),
			Entry("for a deadlock", broken("40P01"), `broken by a test \(SQLSTATE 40P01\)`),
		)

		DescribeTable("logs what went wrong before, when the last try is cut off", func(stop bool, last string) {
			// ===== STEP 1: Let the First Tries Fail, and a Later One Hang =====
			l := designLimits()
			if !stop {
				l.resolve = 500 * time.Millisecond
			}
			var away atomic.Bool
			var once sync.Once
			hangs := make(chan struct{})
			dial := c.Connection.DialFunc
			c.Connection.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
				if !away.Load() {
					return dial(ctx, network, addr)
				}
				if failed() < 2 {
					return nil, errors.New("nobody is there")
				}
				once.Do(func() { close(hangs) })
				<-ctx.Done()
				return nil, ctx.Err()
			}
			w := run(l)
			n.next(func() { away.Store(true) }, refused)
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(ctx, hangs).Should(BeClosed())

			// ===== STEP 2: End the Search =====
			if stop {
				Expect(w.Stop(ctx)).To(Succeed())
			}
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(MatchError(ErrCommit))
			Expect(ending()).To(MatchRegexp("(?s)ended at try 3 after [0-9.]+ms: .*" + last + ".*, and the try before with: .*nobody is there"))
			Expect(strings.HasSuffix(ending(), ", and Stop was called]")).To(Equal(stop))
		},
			Entry("by the limit", false, "context deadline exceeded"),
			Entry("by Stop", true, "context canceled"),
		)

		It("names Stop when it comes between two tries", func() {
			var away atomic.Bool
			dial := c.Connection.DialFunc
			c.Connection.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
				if away.Load() {
					return nil, errors.New("nobody is there")
				}
				return dial(ctx, network, addr)
			}
			w := run(designLimits())
			n.next(func() { away.Store(true) }, refused)
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(ctx, failed).Should(BeNumerically(">", 1))
			Expect(w.Stop(ctx)).To(Succeed())
			Expect(w.Err()).To(MatchError(ErrCommit))
			Expect(ending()).To(MatchRegexp("(?s)nobody is there.*, and Stop was called]$"))
		})

		It("ends at once with Stop, and the next start finds the answer", func() {
			// ===== STEP 1: Stop During the Search =====
			w := run(designLimits())
			release := hold()
			n.next(nil, answerLost)
			it := transfer(alice, bob, 1)
			Expect(one(ctx, w, it)).To(Equal(unavailable))
			Eventually(ctx, func() int { return testutil.Read[int](ctx, db, waiting) }).Should(Equal(1))
			begun := time.Now()
			Expect(w.Stop(ctx)).To(Succeed())
			Expect(time.Since(begun)).To(BeNumerically("<", 300*time.Millisecond))
			Expect(w.Err()).To(MatchError(ErrCommit))

			// ===== STEP 2: Start Again =====
			// The server still has the session that waits for the lock.
			Expect(testutil.Read[int](ctx, db, waiting)).To(Equal(1))
			release()
			next := started(ctx, configOf(name), designLimits())
			Expect(one(ctx, next, it)).To(Equal("201 again"))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		It("isn't looked into when the writer was stopping before", func() {
			w := run(designLimits())
			n.next(func() { // The batch has the request, and its commit is about to be lost
				short, cancel := context.WithTimeout(ctx, time.Millisecond)
				defer cancel()
				_ = w.Stop(short)
			}, refused)
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Expect(w.Stop(ctx)).To(Succeed())
			Expect(w.Err()).To(MatchError(ErrCommit))
			Expect(n.dials.Load()).To(Equal(int64(1)))
		})

		It("keeps the queue open, and what waits too long leaves it", func() {
			// ===== STEP 1: Wait Too Long =====
			w := run(designLimits())
			release := hold()
			n.next(nil, answerLost)
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			begun := time.Now()
			first := transfer(alice, bob, 2)
			Expect(one(ctx, w, first)).To(Equal(unavailable))
			Expect(time.Since(begun)).To(BeNumerically("~", time.Second, 100*time.Millisecond))

			// ===== STEP 2: Wait Until It Is Over =====
			wait := submit(ctx, w, transfer(alice, bob, 3))
			Eventually(ctx, func() int { waiting, _ := w.queue.first(); return waiting }).Should(Equal(1))
			release()
			Expect(said(wait()...)).To(Equal([]string{"201"}))
			Expect(one(ctx, w, first)).To(Equal("201"))
			Expect(problems(ctx, db)).To(BeEmpty())
		})
	})

	// ===== PHASE 5: Concurrency =====
	Describe("Phase 5: Concurrency", func() {
		It("gives every key one answer while commits get lost", func() {
			// ===== STEP 1: Lose Commits at Random =====
			w := run(designLimits())
			fates := []fate{refused, answerLost, arrives, answerLost, refused, arrives} // Each caller alone makes more commits than these
			for range 200 {
				fates = append(fates, []fate{arrives, arrives, arrives, refused, arrives, answerLost}[rand.IntN(6)])
			}
			// Two in a row at most, so that three failures don't end the writer.
			for i := 2; i < len(fates); i++ {
				if fates[i-1] != arrives && fates[i-2] != arrives {
					fates[i] = arrives
				}
			}
			n.next(nil, fates...)

			// ===== STEP 2: Send Each Key Until It Has an Answer =====
			const callers, each = 8, 12
			results := make(chan error, callers)
			for range callers {
				go func() {
					for range each {
						it := transfer(alice, bob, 1)
						it.Key = uuid.New()
						for {
							a, err := w.Submit(ctx, it)
							if err == nil {
								b, err := w.Submit(ctx, it)
								for errors.Is(err, ErrUnavailable) && ctx.Err() == nil {
									b, err = w.Submit(ctx, it)
								}
								same, _ := MatchJSON(a.Body).Match(b.Body)
								if err != nil || !b.Repeat || b.Status != a.Status || !same {
									results <- fmt.Errorf("%v, then %v, %w", a, b, err)
									return
								}
								break
							}
							if !errors.Is(err, ErrUnavailable) || w.Err() != nil {
								results <- fmt.Errorf("%w, the writer: %w", err, w.Err())
								return
							}
						}
					}
					results <- nil
				}()
			}
			for range callers {
				Expect(<-results).NotTo(HaveOccurred())
			}

			// ===== STEP 3: Compare =====
			Expect(len(outcomes())).To(BeNumerically(">=", 4))
			Expect(testutil.Read[int](ctx, db, "SELECT count(*) FROM transactions")).To(Equal(callers * each))
			Expect(testutil.Read[int64](ctx, db, fmt.Sprint("SELECT balance_minor FROM accounts WHERE id = ", bob))).To(Equal(int64(callers * each)))
			Expect(problems(ctx, db)).To(BeEmpty())
		})
	})
})
