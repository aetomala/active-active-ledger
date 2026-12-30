package writer

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/aetomala/active-active-ledger/internal/testutil"
)

// ===== Tests =====

var _ = Describe("Batches", func() {
	var (
		ctx    context.Context
		cancel context.CancelFunc
		name   string
		db     *pgx.Conn // As the administrator
	)

	BeforeEach(func() {
		ctx, cancel = context.WithTimeout(context.Background(), waitLimit)
		DeferCleanup(func() { cancel() })
		name = newCell(ctx)
		db = testutil.Connect(ctx, "", name)
	})

	// before runs body in PostgreSQL before every statement of the kind event on
	// table, until heal is called.
	before := func(event, table, body string) {
		GinkgoHelper()
		testutil.Run(ctx, db, "CREATE FUNCTION f_"+table+"() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN "+body+"; RETURN NULL; END $$")
		testutil.Run(ctx, db, "CREATE TRIGGER t BEFORE "+event+" ON "+table+" EXECUTE FUNCTION f_"+table+"()")
	}
	heal := func(table string) { GinkgoHelper(); testutil.Run(ctx, db, "DROP TRIGGER t ON "+table) }
	raise := func(code string) string { return "RAISE EXCEPTION 'broken by a test' USING ERRCODE = '" + code + "'" }

	// held returns a Config whose first posting stays at its commit until release is
	// closed. reached is closed when it is there.
	held := func() (c Config, reached, release chan struct{}) {
		c = configOf(name)
		reached, release = holdCommit(c)
		return c, reached, release
	}
	unavailable := ErrUnavailable.Error()

	// ===== PHASE 1: Core Operations =====
	Describe("Phase 1: Core Operations", func() {
		It("commits 50 requests at once, and a smaller batch when its time is over", func() {
			l := designLimits()
			l.gather = 300 * time.Millisecond
			w := started(ctx, configOf(name), l)
			requests := make([]Request, 170)
			for i := range requests {
				requests[i] = transfer(vault, bob, int64(i+1))
			}
			begun := time.Now()
			got := together(ctx, w, requests[:50]...)
			Expect(time.Since(begun)).To(BeNumerically("<", 250*time.Millisecond))
			begun = time.Now()
			got = append(got, together(ctx, w, requests[50:]...)...)
			Expect(time.Since(begun)).To(BeNumerically(">=", 300*time.Millisecond))
			Expect(said(got...)).To(HaveEach("201"))
			Expect(testutil.List(ctx, db, "SELECT count(*)::text FROM transactions GROUP BY xmin ORDER BY min(first_seq)")).To(Equal([]string{"50", "50", "50", "20"}))
			Expect(testutil.List(ctx, db, "SELECT DISTINCT (amount_minor * 2 - 1 = first_seq)::text FROM transactions")).To(Equal([]string{"true"}))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		It("gathers from the arrival of the first request", func() {
			l := designLimits()
			l.gather = 300 * time.Millisecond
			w := started(ctx, configOf(name), l)
			begun := time.Now()
			first := submit(ctx, w, transfer(alice, bob, 1))
			time.Sleep(200 * time.Millisecond)
			second := submit(ctx, w, transfer(alice, bob, 1))
			Expect(said(append(first(), second()...)...)).To(Equal([]string{"201", "201"}))
			Expect(time.Since(begun)).To(BeNumerically("~", 350*time.Millisecond, 100*time.Millisecond))
			Expect(testutil.Read[int](ctx, db, "SELECT count(DISTINCT xmin::text)::int FROM transactions")).To(Equal(1))
		})

		It("runs the requests one by one when balance_floor refuses the batch", func() {
			// ===== STEP 1: Take the Overdraft Away After It Was Read =====
			testutil.Run(ctx, db, "UPDATE accounts SET balance_minor = 0, overdraft_allowed = true WHERE id = 217000000000001")
			c := configOf(name)
			watch(c, onFirst("INSERT INTO idempotency", func() error {
				_, err := db.Exec(ctx, "UPDATE accounts SET overdraft_allowed = false WHERE id = 217000000000001")
				return err
			}))
			w := started(ctx, c, gathering())
			bad := transfer(alice, bob, 7)
			Expect(said(together(ctx, w, transfer(vault, bob, 5), bad, transfer(vault, bob, 9))...)).To(Equal([]string{"201", "422 insufficient_funds", "201"}))

			// ===== STEP 2: Compare =====
			Expect(testutil.List(ctx, db, "SELECT seq::text FROM entries ORDER BY seq")).To(Equal([]string{"1", "2", "3", "4"}))
			Expect(testutil.Read[int](ctx, db, "SELECT count(DISTINCT xmin::text)::int FROM idempotency")).To(Equal(3))
			Expect(one(ctx, w, bad)).To(Equal("422 again insufficient_funds"))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		It("stores insufficient_funds when balance_floor refuses a request that is alone", func() {
			testutil.Run(ctx, db, "UPDATE accounts SET balance_minor = 0, overdraft_allowed = true WHERE id = 217000000000001")
			before("INSERT", "idempotency", "UPDATE accounts SET overdraft_allowed = false WHERE id = 217000000000001")
			w := started(ctx, configOf(name), gathering())
			bad := transfer(alice, bob, 7)
			// It comes first: a commit before it would take the overdraft away for good.
			Expect(said(together(ctx, w, bad, transfer(vault, bob, 5), transfer(vault, bob, 9))...)).To(Equal([]string{"422 insufficient_funds", "201", "201"}))
			Expect(one(ctx, w, bad)).To(Equal("422 again insufficient_funds"))
			Expect(testutil.List(ctx, db, balances)[2]).To(Equal("217000000000001 0 0"))
			Expect(problems(ctx, db)).To(BeEmpty())
		})
	})

	// ===== PHASE 2: Limits =====
	Describe("Phase 2: Limits", func() {
		It("refuses a request at once when the queue is full, and the running batch doesn't count", func() {
			c, reached, release := held()
			l := designLimits()
			l.queue = 2
			w := started(ctx, c, l)
			running := submit(ctx, w, transfer(alice, bob, 1))
			Eventually(ctx, reached).Should(BeClosed())
			waiting := submit(ctx, w, transfer(alice, bob, 2), transfer(alice, bob, 2))
			Eventually(ctx, func() int { n, _ := w.queue.first(); return n }).Should(Equal(2))
			begun := time.Now()
			Expect(one(ctx, w, transfer(alice, bob, 3))).To(Equal(unavailable))
			Expect(time.Since(begun)).To(BeNumerically("<", 100*time.Millisecond))
			close(release)
			Expect(said(append(running(), waiting()...)...)).To(Equal([]string{"201", "201", "201"}))
			Expect(testutil.List(ctx, db, "SELECT amount_minor::text FROM transactions ORDER BY 1")).To(Equal([]string{"1", "2", "2"}))
		})

		It("lets a request leave the queue after its time, but not a batch", func() {
			c, reached, release := held()
			l := designLimits()
			l.wait = 150 * time.Millisecond
			w := started(ctx, c, l)
			running := submit(ctx, w, transfer(alice, bob, 1))
			Eventually(ctx, reached).Should(BeClosed())
			begun := time.Now()
			Expect(one(ctx, w, transfer(alice, bob, 2))).To(Equal(unavailable))
			Expect(time.Since(begun)).To(BeNumerically("~", 170*time.Millisecond, 50*time.Millisecond))
			time.Sleep(100 * time.Millisecond)
			close(release)
			Expect(said(running()...)).To(Equal([]string{"201"}))
			Expect(one(ctx, w, transfer(alice, bob, 3))).To(Equal("201"))
			Expect(testutil.List(ctx, db, "SELECT amount_minor::text FROM transactions ORDER BY 1")).To(Equal([]string{"1", "3"}))
		})

		It("returns when the caller's context ends, and a batch that has the request goes on", func() {
			c, reached, release := held()
			w := started(ctx, c, designLimits())
			short, stop := context.WithCancel(ctx)
			running := submit(short, w, transfer(alice, bob, 1))
			Eventually(ctx, reached).Should(BeClosed())
			waiting := submit(short, w, transfer(alice, bob, 2))
			Eventually(ctx, func() int { n, _ := w.queue.first(); return n }).Should(Equal(1))
			stop()
			Expect([]error{running()[0].err, waiting()[0].err}).To(Equal([]error{context.Canceled, context.Canceled}))
			close(release)
			Expect(one(ctx, w, transfer(alice, bob, 3))).To(Equal("201"))
			Expect(testutil.List(ctx, db, "SELECT amount_minor::text FROM transactions ORDER BY 1")).To(Equal([]string{"1", "3"}))
		})

		It("returns when the caller's context ends, also after the time in the queue", func() {
			c, reached, release := held()
			l := designLimits()
			l.wait, l.commit = 200*time.Millisecond, 3*time.Second
			w := rested(ctx, c, l)
			short, stop := context.WithTimeout(ctx, 600*time.Millisecond)
			defer stop()
			begun := time.Now()
			_, err := w.Submit(short, transfer(alice, bob, 1))
			Expect(err).To(Equal(context.DeadlineExceeded))
			Expect(time.Since(begun)).To(BeNumerically("~", 700*time.Millisecond, 150*time.Millisecond))
			Expect(reached).To(BeClosed())
			close(release)
			Expect(one(ctx, w, transfer(alice, bob, 2))).To(Equal("201"))
			Expect(testutil.List(ctx, db, "SELECT amount_minor::text FROM transactions ORDER BY 1")).To(Equal([]string{"1", "2"}))
		})

		It("gives a batch up when all its statements together take too long", func() {
			before("INSERT", "idempotency", "PERFORM pg_sleep(0.25)")
			before("INSERT", "transactions", "PERFORM pg_sleep(0.25)")
			before("INSERT", "entries", "PERFORM pg_sleep(0.25)")
			l := designLimits()
			l.statements = 600 * time.Millisecond
			w := started(ctx, configOf(name), l)
			begun := time.Now()
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Expect(time.Since(begun)).To(BeNumerically("~", 650*time.Millisecond, 100*time.Millisecond))
			for _, table := range []string{"idempotency", "transactions", "entries"} {
				heal(table)
			}
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal("201"))
			Expect(w.Err()).NotTo(HaveOccurred())
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		It("has the same time for the requests that run one by one, and answers each one once", func() {
			// ===== STEP 1: Make Each Insert Slow, and Take the Overdraft Away =====
			testutil.Run(ctx, db, "UPDATE accounts SET balance_minor = 0, overdraft_allowed = true WHERE id = 217000000000001")
			before("INSERT", "idempotency", "PERFORM pg_sleep(0.2)")
			c := configOf(name)
			watch(c, onFirst("INSERT INTO idempotency", func() error {
				_, err := db.Exec(ctx, "UPDATE accounts SET overdraft_allowed = false WHERE id = 217000000000001")
				return err
			}))
			l := gathering()
			l.statements = 700 * time.Millisecond
			w := started(ctx, c, l)
			all := items(transfer(vault, bob, 1), transfer(vault, bob, 2), transfer(vault, bob, 3), transfer(vault, bob, 4), transfer(alice, bob, 7))
			for _, it := range all {
				Expect(w.queue.put(it)).To(Succeed())
			}

			// ===== STEP 2: Look at the Last Ones First =====
			// The caller of the first one may have left without reading its answer.
			for _, it := range []*item{all[4], all[3]} {
				var o outcome
				Eventually(it.done, 3*time.Second).Should(Receive(&o))
				Expect(o.err).To(Equal(ErrUnavailable))
			}
			heal("idempotency")
			Expect(one(ctx, w, transfer(vault, bob, 5))).To(Equal("201"))
			Expect(said(<-all[0].done)).To(Equal([]string{"201"}))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		It("gives a new connection up when nobody answers on it", func() {
			c := configOf(name)
			var dials atomic.Int64
			c.Connection.AfterNetConnect = afterConnect(func(n net.Conn) net.Conn {
				switch dials.Add(1) {
				case 1:
					return wire{n, onFirst("INSERT INTO entries", func() error { return errNetwork })}
				case 2:
					quiet := new(atomic.Bool)
					quiet.Store(true)
					return mute{n, quiet}
				}
				return n
			})
			l := designLimits()
			l.statements = 300 * time.Millisecond
			w := rested(ctx, c, l)
			for _, want := range []string{unavailable, unavailable, "201"} {
				short, stop := context.WithTimeout(ctx, 3*time.Second)
				Expect(one(short, w, transfer(alice, bob, 1))).To(Equal(want))
				stop()
			}
			Expect(dials.Load()).To(Equal(int64(3)))
		})

		It("waits 500 ms for a lock, and not longer", func() {
			w := started(ctx, configOf(name), designLimits())
			tx, err := db.Begin(ctx)
			Expect(err).NotTo(HaveOccurred())
			_, err = tx.Exec(ctx, "SELECT * FROM accounts FOR UPDATE")
			Expect(err).NotTo(HaveOccurred())
			begun := time.Now()
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Expect(time.Since(begun)).To(BeNumerically("~", 550*time.Millisecond, 100*time.Millisecond))
			Expect(tx.Rollback(ctx)).To(Succeed())
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal("201"))
		})
	})

	// ===== PHASE 3: Error Cases =====
	Describe("Phase 3: Error Cases", func() {
		It("ends after three failures in a row, and a commit resets the count", func() {
			// ===== STEP 1: Fail Twice, and Commit a Decline, Then a Transfer =====
			w := started(ctx, configOf(name), designLimits())
			fail := func(times int) {
				GinkgoHelper()
				before("INSERT", "entries", raise("53100"))
				for range times {
					Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
				}
				testutil.Run(ctx, db, "DROP FUNCTION f_entries CASCADE")
			}
			fail(2)
			Expect(one(ctx, w, transfer(alice, bob, 50000))).To(Equal("422 insufficient_funds"))
			fail(2)
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal("201"))

			// ===== STEP 2: Fail Three Times =====
			fail(3)
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(MatchError(ErrFailing))
			Expect(testutil.Code(w.Err())).To(Equal("53100"))
			begun := time.Now()
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Expect(time.Since(begun)).To(BeNumerically("<", 200*time.Millisecond))
			Expect(testutil.Read[int](ctx, db, keyCount)).To(Equal(2))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		DescribeTable("ends with the first error that can't go away, and stores nothing", func(table, code string) {
			before("INSERT", table, raise(code))
			w := started(ctx, configOf(name), gathering())
			Expect(said(together(ctx, w, transfer(alice, bob, 1), transfer(bob, alice, 5000))...)).To(Equal([]string{unavailable, unavailable}))
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(MatchError(ErrRefused))
			Expect(testutil.Code(w.Err())).To(Equal(code))
			Expect(testutil.Read[int](ctx, db, keyCount)).To(BeZero())
		},
			Entry("a duplicate", "idempotency", "23505"),
			Entry("a text that can't be stored", "transactions", "22021"),
			Entry("too little memory", "entries", "53200"),
			Entry("a missing right", "outbox", "42501"),
			Entry("damaged data", "cell_counters", "XX001"),
		)

		DescribeTable("ends when a row isn't as it knew it, and stores nothing", func(at, change string, count int) {
			c := configOf(name)
			w0 := started(ctx, c, designLimits())
			Expect(one(ctx, w0, transfer(alice, bob, 1))).To(Equal("201"))
			Expect(w0.Stop(ctx)).To(Succeed())
			watch(c, onFirst(at, func() error { _, err := db.Exec(ctx, change); return err }))
			w := started(ctx, c, designLimits())
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(MatchError(ErrRefused))
			if count > 0 {
				Expect(w.Err()).To(MatchError(ContainSubstring("rows in")))
			}
			Expect(testutil.Read[int](ctx, db, keyCount)).To(Equal(1))
			Expect(testutil.Read[int](ctx, db, posted)).To(Equal(1))
		},
			Entry("a payer with more money", "INSERT INTO idempotency", "UPDATE accounts SET balance_minor = balance_minor + 500 WHERE id = 217000000000001", 1),
			Entry("a payee with another number", "INSERT INTO idempotency", "UPDATE accounts SET account_seq = account_seq + 1 WHERE id = 217000000000002", 1),
			Entry("a counter that is higher", "INSERT INTO idempotency", "UPDATE cell_counters SET last = 9 WHERE name = 'seq'", 1),
			Entry("a counter that is lower", "INSERT INTO idempotency", "UPDATE cell_counters SET last = 0 WHERE name = 'outbox_seq'", 1),
			Entry("a counter of a bank", "INSERT INTO idempotency", "UPDATE cell_counters SET last = 2 WHERE name = 'tenant_seq/bank-a'", 1),
			Entry("a number that is used", "INSERT INTO idempotency", "UPDATE outbox SET outbox_seq = 2", 0),
		)

		DescribeTable("ends when the connection breaks right after such an error", func(change string) {
			c := configOf(name)
			var changed atomic.Bool
			watch(c, func(sent string) error {
				if strings.Contains(sent, "INSERT INTO idempotency") && changed.CompareAndSwap(false, true) {
					_, err := db.Exec(ctx, change)
					return err
				}
				if changed.Load() && strings.Contains(sent, "rollback") {
					return errNetwork
				}
				return nil
			})
			r := newRecorder(&c)
			w := started(ctx, c, designLimits())
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(w.Done(), 3*time.Second).Should(BeClosed())
			Expect(w.Err()).To(MatchError(ErrRefused))
			Expect(r.count("batch_refused_total")).To(Equal(1))
			Expect(testutil.Read[int](ctx, db, keyCount)).To(BeZero())
		},
			Entry("a row that isn't as it knew it", "UPDATE accounts SET balance_minor = balance_minor + 500 WHERE id = 217000000000001"),
			Entry("a constraint", "ALTER TABLE outbox ADD CONSTRAINT broken_by_a_test CHECK (outbox_seq > 1)"),
		)

		It("ends when the fence is gone", func() {
			w := started(ctx, configOf(name), designLimits())
			testutil.Run(ctx, db, "DELETE FROM cell_fence")
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(MatchError(ErrFenced))
			Expect(testutil.Read[int](ctx, db, keyCount)).To(BeZero())
		})

		DescribeTable("connects again after it lost the connection before the commit", func(at string) {
			c := configOf(name)
			var dials atomic.Int64
			dial := c.Connection.DialFunc
			c.Connection.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
				dials.Add(1)
				return dial(ctx, network, addr)
			}
			watch(c, onFirst(at, func() error { return errNetwork }))
			w := started(ctx, c, designLimits())
			r := transfer(alice, bob, 1)
			Expect(one(ctx, w, r)).To(Equal(unavailable))
			Expect(one(ctx, w, r)).To(Equal("201"))
			Expect(dials.Load()).To(Equal(int64(2)))
			Expect(testutil.List(ctx, db, fence)).To(Equal([]string{"17 1"}))
			Expect(problems(ctx, db)).To(BeEmpty())
			Expect(testutil.Read[int](ctx, db, posted)).To(Equal(1))
		},
			Entry("while it reads the keys", "FROM idempotency i JOIN"),
			Entry("while it writes the keys", "INSERT INTO idempotency"),
			Entry("while it writes the entries", "INSERT INTO entries"),
		)

		It("ends when the server's side of a lost connection keeps its locks", func() {
			// ===== STEP 1: Lose a Connection That Stays Open on the Server =====
			c := configOf(name)
			var gone atomic.Bool
			var first atomic.Pointer[silent]
			dial := c.Connection.DialFunc
			c.Connection.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
				n, err := dial(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				s := &silent{Conn: n, gone: &atomic.Bool{}}
				if first.CompareAndSwap(nil, s) {
					s.gone = &gone
				}
				return s, nil
			}
			DeferCleanup(func() { _ = first.Load().Conn.Close() })
			watch(c, onFirst("INSERT INTO cell_counters", func() error { gone.Store(true); return errNetwork }))
			w := started(ctx, c, designLimits())

			// ===== STEP 2: Fail Until It Ends =====
			for range 4 {
				Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			}
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(MatchError(ErrFailing))

			// ===== STEP 3: Start Again =====
			next := started(ctx, configOf(name), designLimits())
			Expect(one(ctx, next, transfer(alice, bob, 1))).To(Equal("201"))
			Expect(testutil.Read[int](ctx, db, posted)).To(Equal(1))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		It("ends when a later connection has its foreign keys off", func() {
			c := configOf(name)
			watch(c, onFirst("INSERT INTO entries", func() error {
				testutil.Run(ctx, db, "ALTER ROLE "+testutil.WriteLogin+" IN DATABASE "+name+" SET session_replication_role = replica")
				return errNetwork
			}))
			w := started(ctx, c, designLimits())
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(MatchError(ErrReplication))
			Expect(w.Err()).NotTo(Or(MatchError(ErrRefused), MatchError(ErrFailing)))
		})
	})

	// ===== PHASE 4: The Commit =====
	Describe("Phase 4: The Commit", func() {
		// dialed counts the connections of c.
		dialed := func(c Config) *atomic.Int64 {
			var dials atomic.Int64
			dial := c.Connection.DialFunc
			c.Connection.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
				dials.Add(1)
				return dial(ctx, network, addr)
			}
			return &dials
		}

		It("waits for a late commit, whatever became of the time of its statements", func() {
			c := configOf(name)
			dials := dialed(c)
			watch(c, atCommit(func() error { time.Sleep(700 * time.Millisecond); return nil }))
			l := designLimits()
			l.statements = 400 * time.Millisecond
			w := started(ctx, c, l)
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal("201"))
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal("201"))
			Expect(dials.Load()).To(Equal(int64(1)))
		})

		DescribeTable("ends when it doesn't know what became of a commit", func(lose func(Config), again string) {
			// ===== STEP 1: Lose the Commit =====
			c := configOf(name)
			dials := dialed(c)
			lose(c)
			record := newRecorder(&c)
			w := started(ctx, c, designLimits())
			r := transfer(alice, bob, 1)
			begun := time.Now()
			Expect(one(ctx, w, r)).To(Equal(unavailable))
			Expect(time.Since(begun)).To(BeNumerically("<", 1300*time.Millisecond))
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(MatchError(ErrCommit))
			Consistently(dials.Load, 200*time.Millisecond).Should(Equal(int64(1)))
			Expect(record.count("commit_unknown_total")).To(Equal(1))
			lines, _, _ := record.all()
			Expect(lines).To(ContainElement(MatchRegexp(`^ERROR a commit returned an error \[cell 17 error .* xid [1-9][0-9]* pid [1-9][0-9]*\]$`)))

			// ===== STEP 2: Start Again, and Send It Again =====
			next := started(ctx, configOf(name), designLimits())
			Expect(one(ctx, next, r)).To(Equal(again))
			Expect(testutil.Read[int](ctx, db, posted)).To(Equal(1))
			Expect(problems(ctx, db)).To(BeEmpty())
		},
			Entry("that was never sent", func(c Config) { watch(c, atCommit(func() error { return errNetwork })) }, "201"),
			Entry("whose answer is lost", func(c Config) { c.Connection.AfterNetConnect = afterConnect(deaf()) }, "201 again"),
		)

		It("logs the numbers of the transaction and the session", func() {
			c := configOf(name)
			c.Connection.AfterNetConnect = afterConnect(deaf())
			r := newRecorder(&c)
			w := started(ctx, c, designLimits())
			pid := testutil.Read[int](ctx, db, "SELECT pid FROM pg_stat_activity WHERE usename = '"+testutil.WriteLogin+"' AND datname = current_database()")
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			xid := testutil.Read[string](ctx, db, "SELECT DISTINCT xmin::text FROM entries")
			lines, _, _ := r.all()
			Expect(lines).To(ContainElement(HaveSuffix(fmt.Sprintf(" xid %s pid %d]", xid, pid))))
		})

		It("waits 1 s for a commit, and not longer", func() {
			c := configOf(name)
			c.Connection.AfterNetConnect = afterConnect(deaf())
			w := started(ctx, c, designLimits())
			begun := time.Now()
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(unavailable))
			Expect(time.Since(begun)).To(BeNumerically("~", 1050*time.Millisecond, 100*time.Millisecond))
		})
	})
})
