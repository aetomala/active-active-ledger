package writer

import (
	"context"
	"net"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/aetomala/active-active-ledger/internal/testutil"
	"github.com/aetomala/active-active-ledger/schema"
)

// ===== Statements =====

const (
	fence  = "SELECT cell_id || ' ' || epoch FROM cell_fence"
	owners = "SELECT epoch || ' ' || location FROM cell_owners ORDER BY epoch"
	posted = "SELECT count(*)::int FROM transactions"
)

// ===== Tests =====

var _ = Describe("Start and Stop", func() {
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

	// alter gives the writer's login another value of a setting, in this database.
	alter := func(set string) {
		GinkgoHelper()
		testutil.Run(ctx, db, "ALTER ROLE "+testutil.WriteLogin+" IN DATABASE "+name+" SET "+set)
	}

	// ===== PHASE 1: Start =====
	Describe("Phase 1: Start", func() {
		It("gives a new cell epoch 1, and records where the writer runs", func() {
			w := started(ctx, configOf(name), designLimits())
			Expect(testutil.List(ctx, db, fence)).To(Equal([]string{"17 1"}))
			Expect(testutil.List(ctx, db, owners)).To(Equal([]string{"1 A"}))
			Expect(w.Err()).NotTo(HaveOccurred())
			Expect(w.Done()).NotTo(BeClosed())
			Expect(w.Stop(ctx)).To(Succeed())

			c := configOf(name)
			c.Location = "B"
			started(ctx, c, designLimits())
			Expect(testutil.List(ctx, db, owners)).To(Equal([]string{"1 A", "2 B"}))
		})

		It("stops the writer that is running, and goes on with its numbers", func() {
			// ===== STEP 1: Post With the Old Writer =====
			old := started(ctx, configOf(name), designLimits())
			Expect(one(ctx, old, transfer(alice, bob, 5))).To(Equal("201"))

			// ===== STEP 2: Start a New One =====
			w := started(ctx, configOf(name), designLimits())
			late := transfer(alice, bob, 7)
			Expect(one(ctx, old, late)).To(Equal(ErrUnavailable.Error()))
			Eventually(ctx, old.Done()).Should(BeClosed())
			Expect(old.Err()).To(MatchError(ErrFenced))
			Expect(testutil.Read[int](ctx, db, posted)).To(Equal(1))

			// ===== STEP 3: Post With the New One =====
			Expect(one(ctx, w, late)).To(Equal("201"))
			Expect(testutil.List(ctx, db, "SELECT seq || ' ' || account_seq || ' ' || epoch FROM entries ORDER BY seq")).To(
				Equal([]string{"1 1 1", "2 1 1", "3 2 2", "4 2 2"}))
			Expect(testutil.List(ctx, db, "SELECT outbox_seq || ' ' || tenant_seq || ' ' || epoch FROM outbox ORDER BY 1")).To(Equal([]string{"1 1 1", "2 2 2"}))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		It("waits for the open batch of the writer that is running, longer than a statement may take", func() {
			tx, err := db.Begin(ctx)
			Expect(err).NotTo(HaveOccurred())
			_, err = tx.Exec(ctx, "SELECT * FROM cell_fence FOR SHARE")
			Expect(err).NotTo(HaveOccurred())
			result := make(chan error, 1)
			go func() {
				w, err := Start(ctx, configOf(name))
				if err == nil {
					err = w.Stop(ctx)
				}
				result <- err
			}()
			Consistently(result, 800*time.Millisecond).ShouldNot(Receive())
			Expect(tx.Commit(ctx)).To(Succeed())
			Eventually(ctx, result).Should(Receive(BeNil()))
		})

		It("starts after the batch that is running, and knows its numbers", func() {
			// ===== STEP 1: Hold a Batch at Its Commit =====
			c := configOf(name)
			reached, release := holdCommit(c)
			old := started(ctx, c, designLimits())
			running := submit(ctx, old, transfer(alice, bob, 5))
			Eventually(ctx, reached).Should(BeClosed())

			// ===== STEP 2: Start a New Writer =====
			// With this level it would see the cell as it was before the wait.
			alter("default_transaction_isolation = 'repeatable read'")
			result := make(chan outcome, 1)
			go func() {
				w, err := Start(ctx, configOf(name))
				if err != nil {
					result <- outcome{err: err}
					return
				}
				a, err := w.Submit(ctx, transfer(alice, bob, 7))
				_ = w.Stop(ctx)
				result <- outcome{a, err}
			}()
			Consistently(result, 300*time.Millisecond).ShouldNot(Receive())
			Expect(testutil.List(ctx, db, fence)).To(Equal([]string{"17 1"}))

			// ===== STEP 3: Let the Batch Go On =====
			close(release)
			Expect(said(running()...)).To(Equal([]string{"201"}))
			Expect(said(<-result)).To(Equal([]string{"201"}))
			Expect(testutil.List(ctx, db, "SELECT seq || ' ' || epoch FROM entries ORDER BY seq")).To(Equal([]string{"1 1", "2 1", "3 2", "4 2"}))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		DescribeTable("works for a login with another setting", func(set string) {
			alter(set)
			w := started(ctx, configOf(name), designLimits())
			r := transfer(alice, bob, 5)
			r.Actor = "é 日本 \\ '"
			Expect(one(ctx, w, r)).To(Equal("201"))
			Expect(one(ctx, w, r)).To(Equal("201 again"))
			Expect(testutil.List(ctx, db, "SELECT DISTINCT actor FROM entries")).To(Equal([]string{"é 日本 \\ '"}))
			Expect(problems(ctx, db)).To(BeEmpty())
		},
			Entry("that only reads", "default_transaction_read_only = on"),
			Entry("for the isolation", "default_transaction_isolation = serializable"),
			Entry("for the encoding", "client_encoding = LATIN1"),
			Entry("for the search path", "search_path = pg_catalog"),
			Entry("for the role", "role = none"),
			Entry("for the time zone", "TimeZone = 'Asia/Kathmandu'"),
			Entry("for the form of a date", "DateStyle = 'German, DMY'"),
			Entry("for the length of a statement", "statement_timeout = 1"),
			Entry("for the length of a transaction", "transaction_timeout = 1"),
			Entry("for the wait for a lock", "lock_timeout = 1"),
			Entry("for a pause in a transaction", "idle_in_transaction_session_timeout = 1"),
		)

		DescribeTable("works whatever the program's address says about the driver", func(set string) {
			c := configOf(name)
			parsed, err := pgx.ParseConfig("postgres://localhost/?" + set)
			Expect(err).NotTo(HaveOccurred())
			c.Connection.DefaultQueryExecMode, c.Connection.StatementCacheCapacity = parsed.DefaultQueryExecMode, parsed.StatementCacheCapacity
			w := started(ctx, c, designLimits())
			r := transfer(alice, bob, 5)
			Expect(one(ctx, w, r)).To(Equal("201"))
			Expect(one(ctx, w, r)).To(Equal("201 again"))
			Expect(problems(ctx, db)).To(BeEmpty())
		},
			Entry("to send values as text", "default_query_exec_mode=exec"),
			Entry("to send no parameters", "default_query_exec_mode=simple_protocol"),
			Entry("to keep no statements", "statement_cache_capacity=0"),
		)

		It("has the settings of the design on its connection, and keeps its name", func() {
			// ===== STEP 1: Give the Login Other Values =====
			for _, set := range []string{"synchronous_commit = off", "enable_seqscan = on", "idle_session_timeout = 5000", "lock_timeout = 5000",
				"transaction_timeout = 5000", "statement_timeout = 7000", "idle_in_transaction_session_timeout = 7000", "search_path = nowhere", "TimeZone = 'Asia/Kathmandu'"} {
				alter(set)
			}
			c := configOf(name)
			c.Connection.RuntimeParams = map[string]string{"application_name": "ledger-17", "synchronous_commit": "off", "search_path": "nowhere"}
			c.Connection.AfterConnect = func(ctx context.Context, p *pgconn.PgConn) error {
				return p.Exec(ctx, "SET synchronous_commit = off").Close()
			}

			// ===== STEP 2: Read Them on the Connection =====
			conn, err := connect(ctx, c.Connection)
			Expect(err).NotTo(HaveOccurred())
			defer func() { _ = conn.Close(ctx) }()
			Expect(testutil.List(ctx, conn, `SELECT name || '=' || current_setting(name) FROM unnest(ARRAY['application_name', 'role', 'synchronous_commit',
				'client_encoding', 'search_path', 'TimeZone', 'statement_timeout', 'idle_in_transaction_session_timeout', 'lock_timeout',
				'transaction_timeout', 'idle_session_timeout', 'enable_seqscan']) AS name`)).To(Equal([]string{"application_name=ledger-17",
				"role=ledger_writer", "synchronous_commit=on", "client_encoding=UTF8", "search_path=public", "TimeZone=UTC", "statement_timeout=500ms",
				"idle_in_transaction_session_timeout=2s", "lock_timeout=0", "transaction_timeout=0", "idle_session_timeout=0", "enable_seqscan=off"}))
			Expect(c.Connection.RuntimeParams).To(HaveLen(3))
		})
	})

	// ===== PHASE 2: A Start That Fails =====
	Describe("Phase 2: A Start That Fails", func() {
		// The writer that is running goes on, because the epoch is as it was.
		DescribeTable("leaves the epoch and the running writer alone", func(change func(c *Config), undo string, want error) {
			// ===== STEP 1: Run a Writer =====
			w := started(ctx, configOf(name), designLimits())
			Expect(one(ctx, w, transfer(alice, bob, 5))).To(Equal("201"))

			// ===== STEP 2: Fail =====
			c := configOf(name)
			change(&c)
			r := newRecorder(&c)
			_, err := Start(ctx, c)
			Expect(err).To(MatchError(want))
			lines, _, spans := r.all()
			Expect(lines).To(ConsistOf(HavePrefix("ERROR the writer didn't start [")))
			Expect(spans).To(HaveExactElements(HavePrefix("writer.Start error ")))

			// ===== STEP 3: Go On =====
			testutil.Run(ctx, db, undo)
			Expect(testutil.List(ctx, db, fence)).To(Equal([]string{"17 1"}))
			Expect(testutil.List(ctx, db, owners)).To(HaveLen(1))
			Expect(one(ctx, w, transfer(alice, bob, 5))).To(Equal("201"))
			Expect(testutil.Read[int](ctx, db, "SELECT count(*)::int FROM pg_stat_activity WHERE usename = '"+testutil.WriteLogin+"' AND datname = current_database()")).To(Equal(1))
		},
			Entry("for another cell", func(c *Config) { c.Cell = 1 }, "SELECT 1", ErrNoCell),
			Entry("when foreign keys can be off", func(*Config) { alter("session_replication_role = replica") }, "SELECT 1", ErrReplication),
			Entry("when session_replication_role is local", func(*Config) { alter("session_replication_role = local") }, "SELECT 1", ErrReplication),
			Entry("with an older schema", func(*Config) { testutil.Run(ctx, db, "DELETE FROM schema_migrations WHERE version = 2") }, "SELECT 1", schema.ErrOutdated),
			Entry("with a newer schema", func(*Config) {
				testutil.Run(ctx, db, "INSERT INTO schema_migrations SELECT 3, 'x', sha256, applied_at FROM schema_migrations WHERE version = 2")
			}, "SELECT 1", schema.ErrUnknownVersion),
			Entry("when the counter is behind the last entry", func(*Config) { testutil.Run(ctx, db, "UPDATE cell_counters SET last = 1 WHERE name = 'seq'") },
				"UPDATE cell_counters SET last = 2 WHERE name = 'seq'", ErrHistory),
			Entry("when the counter is ahead of the last entry", func(*Config) { testutil.Run(ctx, db, "UPDATE cell_counters SET last = 3 WHERE name = 'seq'") },
				"UPDATE cell_counters SET last = 2 WHERE name = 'seq'", ErrHistory),
			Entry("when the counter is missing", func(*Config) { testutil.Run(ctx, db, "DELETE FROM cell_counters WHERE name = 'seq'") },
				"INSERT INTO cell_counters VALUES ('seq', 2)", ErrHistory),
		)

		It("refuses a cell without its first rows", func() {
			empty := testutil.NewDatabase(ctx, "../schema/roles.sql", testutil.Cell)
			_, err := schema.Apply(ctx, testutil.Connect(ctx, testutil.OwnerLogin, empty))
			Expect(err).NotTo(HaveOccurred())
			_, err = Start(ctx, configOf(empty))
			Expect(err).To(MatchError(ErrNoCell))
		})

		It("refuses entries without a counter", func() {
			testutil.Run(ctx, db, "INSERT INTO cell_counters VALUES ('seq', 1)")
			_, err := Start(ctx, configOf(name))
			Expect(err).To(MatchError(ErrHistory))
		})

		It("ends after its limit while another session holds the fence", func() {
			tx, err := db.Begin(ctx)
			Expect(err).NotTo(HaveOccurred())
			defer func() { _ = tx.Rollback(ctx) }()
			_, err = tx.Exec(ctx, "SELECT * FROM cell_fence FOR SHARE")
			Expect(err).NotTo(HaveOccurred())
			l := designLimits()
			l.start = 700 * time.Millisecond
			begun := time.Now()
			_, err = start(ctx, configOf(name), l)
			Expect(err).To(HaveOccurred())
			Expect(time.Since(begun)).To(BeNumerically("~", 700*time.Millisecond, 200*time.Millisecond))
			Expect(tx.Rollback(ctx)).To(Succeed())
			Expect(testutil.List(ctx, db, fence)).To(Equal([]string{"17 0"}))
		})

		It("ends after its limit when nobody answers on the connection", func() {
			c := configOf(name)
			quiet := new(atomic.Bool)
			quiet.Store(true)
			c.Connection.AfterNetConnect = afterConnect(func(n net.Conn) net.Conn { return mute{n, quiet} })
			l := designLimits()
			l.start = 300 * time.Millisecond
			short, stop := context.WithTimeout(ctx, 3*time.Second)
			defer stop()
			begun := time.Now()
			_, err := start(short, c, l)
			Expect(err).To(MatchError(context.DeadlineExceeded))
			Expect(time.Since(begun)).To(BeNumerically("~", 400*time.Millisecond, 200*time.Millisecond))
			Expect(testutil.List(ctx, db, fence)).To(Equal([]string{"17 0"}))
		})

		It("gives the transaction its own time after a slow connection", func() {
			// ===== STEP 1: Hold the Fence =====
			tx, err := db.Begin(ctx)
			Expect(err).NotTo(HaveOccurred())
			_, err = tx.Exec(ctx, "SELECT * FROM cell_fence FOR SHARE")
			Expect(err).NotTo(HaveOccurred())

			// ===== STEP 2: Connect Slowly, and Let It Go Later Still =====
			c := configOf(name)
			released := make(chan error, 1)
			c.Connection.AfterNetConnect = afterConnect(func(n net.Conn) net.Conn {
				time.Sleep(500 * time.Millisecond)
				go func() { time.Sleep(500 * time.Millisecond); released <- tx.Rollback(ctx) }()
				return n
			})
			l := designLimits()
			l.start = 800 * time.Millisecond
			started(ctx, c, l)
			Expect(<-released).To(Succeed())
			Expect(testutil.List(ctx, db, fence)).To(Equal([]string{"17 1"}))
		})

		It("ends after its limit when nobody answers its commit", func() {
			c := configOf(name)
			quiet := new(atomic.Bool)
			c.Connection.AfterNetConnect = afterConnect(func(n net.Conn) net.Conn {
				return wire{mute{n, quiet}, onFirst(commitSent, func() error { quiet.Store(true); return nil })}
			})
			l := designLimits()
			l.start = 300 * time.Millisecond
			result := make(chan error, 1)
			go func() { _, err := start(ctx, c, l); result <- err }()
			Eventually(result, time.Second).Should(Receive(MatchError(context.DeadlineExceeded)))
			Expect(testutil.List(ctx, db, fence)).To(Equal([]string{"17 0"}))
		})

		It("counts everything that a start waits for together", func() {
			// ===== STEP 1: Hold the Fence, and Longer the Table That Comes Next =====
			released := make(chan error, 1)
			for i, lock := range []string{"SELECT * FROM cell_fence FOR SHARE", "LOCK schema_migrations"} {
				tx, err := testutil.Connect(ctx, "", name).Begin(ctx)
				Expect(err).NotTo(HaveOccurred())
				_, err = tx.Exec(ctx, lock)
				Expect(err).NotTo(HaveOccurred())
				if i == 0 {
					go func() { time.Sleep(400 * time.Millisecond); released <- tx.Rollback(ctx) }()
				}
			}

			// ===== STEP 2: Start =====
			l := designLimits()
			l.start = 700 * time.Millisecond
			begun := time.Now()
			_, err := start(ctx, configOf(name), l)
			Expect(err).To(MatchError(context.DeadlineExceeded))
			Expect(time.Since(begun)).To(BeNumerically("~", 750*time.Millisecond, 150*time.Millisecond))
			Expect(<-released).To(Succeed())
			Expect(testutil.List(ctx, db, fence)).To(Equal([]string{"17 0"}))
		})

		It("ends when the context ends", func() {
			tx, err := db.Begin(ctx)
			Expect(err).NotTo(HaveOccurred())
			defer func() { _ = tx.Rollback(ctx) }()
			_, err = tx.Exec(ctx, "SELECT * FROM cell_fence FOR SHARE")
			Expect(err).NotTo(HaveOccurred())
			short, stop := context.WithTimeout(ctx, 200*time.Millisecond)
			defer stop()
			begun := time.Now()
			_, err = Start(short, configOf(name))
			Expect(err).To(MatchError(context.DeadlineExceeded))
			Expect(time.Since(begun)).To(BeNumerically("<", 600*time.Millisecond))
		})
	})

	// ===== PHASE 3: Stop =====
	Describe("Phase 3: Stop", func() {
		It("doesn't end with the context of Start", func() {
			short, stop := context.WithCancel(ctx)
			w, err := Start(short, configOf(name))
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func(ctx context.Context) { _ = w.Stop(ctx) })
			stop()
			Expect(one(ctx, w, transfer(alice, bob, 5))).To(Equal("201"))
		})

		It("closes the connection, takes nothing more, and can be called again", func() {
			w := started(ctx, configOf(name), designLimits())
			Expect(w.Stop(ctx)).To(Succeed())
			Expect(w.Done()).To(BeClosed())
			Expect(w.Err()).NotTo(HaveOccurred())
			Expect(w.conn.IsClosed()).To(BeTrue())
			Expect(one(ctx, w, transfer(alice, bob, 5))).To(Equal(ErrUnavailable.Error()))
			Expect(w.Stop(ctx)).To(Succeed())
		})

		It("finishes the running batch, and gives up what waits", func() {
			// ===== STEP 1: Hold a Batch at Its Commit =====
			c := configOf(name)
			reached, release := holdCommit(c)
			w := started(ctx, c, designLimits())
			running := submit(ctx, w, transfer(alice, bob, 5))
			Eventually(ctx, reached).Should(BeClosed())
			waiting := submit(ctx, w, transfer(alice, bob, 7))
			Eventually(ctx, func() int { n, _ := w.queue.first(); return n }).Should(Equal(1))

			// ===== STEP 2: Stop =====
			short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
			defer stop()
			Expect(w.Stop(short)).To(Equal(context.DeadlineExceeded))
			Expect(said(waiting()...)).To(Equal([]string{ErrUnavailable.Error()}))
			Expect(w.Done()).NotTo(BeClosed())
			close(release)
			Expect(said(running()...)).To(Equal([]string{"201"}))
			Expect(w.Stop(ctx)).To(Succeed())
			Expect(w.Err()).NotTo(HaveOccurred())
			Expect(testutil.Read[int](ctx, db, posted)).To(Equal(1))
		})

		It("says that the last commit is unknown, also after Stop", func() {
			// ===== STEP 1: Hold a Batch at Its Commit =====
			c := configOf(name)
			reached, release := make(chan struct{}), make(chan struct{})
			watch(c, atCommit(func() error {
				close(reached)
				select {
				case <-release:
				case <-time.After(3 * time.Second):
				}
				return errNetwork
			}))
			w := started(ctx, c, designLimits())
			running := submit(ctx, w, transfer(alice, bob, 5))
			Eventually(ctx, reached).Should(BeClosed())

			// ===== STEP 2: Stop, and Let the Commit Fail =====
			short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
			defer stop()
			Expect(w.Stop(short)).To(Equal(context.DeadlineExceeded))
			close(release)
			Expect(said(running()...)).To(Equal([]string{ErrUnavailable.Error()}))
			Expect(w.Stop(ctx)).To(Succeed())
			Expect(w.Err()).To(MatchError(ErrCommit))
		})

		It("dials once for a connection, also when it is closed", func() {
			c := configOf(name)
			var dials atomic.Int64
			dial := c.Connection.DialFunc
			c.Connection.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
				dials.Add(1)
				return dial(ctx, network, addr)
			}
			w := started(ctx, c, designLimits())
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal("201"))
			Expect(w.Stop(ctx)).To(Succeed())
			Expect(dials.Load()).To(Equal(int64(1)))
		})
	})
})
