package schema

import (
	"context"
	"net"
	"sync/atomic"
	"testing/fstest"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// ===== Statements =====

const (
	// firstRowsAre has the rows as text: the cell, its epoch, each bucket and the
	// last account number given out in it.
	firstRowsAre = `SELECT cell_id || ' ' || epoch FROM cell_fence
UNION ALL (SELECT bucket || ' ' || last_account FROM cell_buckets ORDER BY bucket)`
	noRows    = "SELECT (SELECT count(*) FROM cell_fence) + (SELECT count(*) FROM cell_buckets)"
	otherRows = "SELECT (SELECT count(*) FROM cell_owners) + (SELECT count(*) FROM cell_counters)"
)

// ===== Tests =====

var _ = Describe("SetUp", func() {
	var (
		ctx           context.Context
		cancel        context.CancelFunc
		name          string // The database of this test
		owner, admins *pgx.Conn
	)

	BeforeEach(func() {
		ctx, cancel = context.WithTimeout(context.Background(), waitLimit)
	})

	AfterEach(func() {
		cancel()
	})

	// withDatabase gives each test of a container a new, empty database.
	withDatabase := func() {
		BeforeEach(func() {
			name = newDatabase(ctx, database)
			owner, admins = connect(ctx, ownerLogin, name), connect(ctx, "", name)
		})
	}

	// withSchema gives each test of a container a new database with the schema.
	withSchema := func() {
		withDatabase()
		BeforeEach(func() {
			Expect(Apply(ctx, owner)).To(Equal(2))
		})
	}

	// start calls SetUp in a goroutine, and returns the channel of its error.
	start := func(c *pgx.Conn) <-chan error {
		done := make(chan error, 1)
		go func() { done <- SetUp(ctx, c, 17, []int{217}) }()
		return done
	}

	// ===== PHASE 1: Core Operations =====
	Describe("Phase 1: Core Operations", func() {
		withSchema()

		It("writes the fence, the buckets of customers and the cell's own", func() {
			buckets := []int{217, 17, 81}
			Expect(SetUp(ctx, owner, 17, buckets)).To(Succeed())
			Expect(list(ctx, admins, firstRowsAre)).To(Equal([]string{"17 0", "17 0", "81 0", "217 0", "4113 0"}))
			Expect(read[int](ctx, admins, otherRows)).To(Equal(0), "it wrote into another table")
			Expect(buckets).To(Equal([]int{217, 17, 81}), "the caller's list changed")
			Expect(string(owner.PgConn().TxStatus())).To(Equal("I"), "a transaction is still open")
			Expect(read[string](ctx, owner, "SELECT current_user::text")).To(Equal(ownerLogin), "the role wasn't given back")
			Expect(read[int](ctx, admins, held)).To(Equal(0), "the lock is still held")
		})

		It("does nothing for a cell that already runs", func() {
			Expect(SetUp(ctx, owner, 17, []int{17, 217})).To(Succeed())
			run(ctx, admins, "UPDATE cell_fence SET epoch = 7; UPDATE cell_buckets SET last_account = 5 WHERE bucket = 217")
			Expect(SetUp(ctx, owner, 17, []int{217, 17})).To(Succeed()) // In another order
			Expect(list(ctx, admins, firstRowsAre)).To(Equal([]string{"17 7", "17 0", "217 5", "4113 0"}))
			Expect(string(owner.PgConn().TxStatus())).To(Equal("I"), "a transaction is still open")
			Expect(read[int](ctx, admins, held)).To(Equal(0), "the lock is still held")
		})
	})

	// ===== PHASE 2: Error Cases =====
	Describe("Phase 2: Error Cases", func() {
		Context("without a connection", func() {
			It("returns the context error before it uses the connection", func() {
				cancel()
				Expect(SetUp(ctx, nil, 17, []int{217})).To(BeIdenticalTo(context.Canceled))
				late, stop := context.WithTimeout(context.Background(), 0)
				defer stop()
				Expect(SetUp(late, nil, 17, []int{217})).To(BeIdenticalTo(context.DeadlineExceeded))
			})

			DescribeTable("refuses, before it uses the connection,", func(cell int, buckets ...int) {
				Expect(SetUp(ctx, nil, cell, buckets)).To(MatchError(ErrCell))
			},
				Entry("a cell below 0", -1, 217),
				Entry("cell 64", 64, 217),
				Entry("a bucket below 0", 17, 217, -1),
				Entry("the bucket of a cell", 17, 217, 4096),
				Entry("its own bucket", 17, 217, 4113),
				Entry("a bucket that is named twice", 17, 217, 5, 217),
				Entry("a cell without buckets", 17),
			)
		})

		Context("with a new cell", func() {
			withSchema()

			DescribeTable("refuses a database with other first rows, and changes nothing", func(rows string) {
				run(ctx, admins, rows)
				before := list(ctx, admins, firstRowsAre)
				Expect(SetUp(ctx, owner, 17, []int{17, 217})).To(MatchError(ErrOtherCell))
				Expect(list(ctx, admins, firstRowsAre)).To(Equal(before))
				Expect(string(owner.PgConn().TxStatus())).To(Equal("I"), "a transaction is still open")
				Expect(read[int](ctx, admins, held)).To(Equal(0), "the lock is still held")
			},
				Entry("of another cell", "INSERT INTO cell_fence VALUES ('18', 0); INSERT INTO cell_buckets VALUES (17), (217), (4113)"),
				Entry("of the same cell with a leading zero", "INSERT INTO cell_fence VALUES ('017', 0); INSERT INTO cell_buckets VALUES (17), (217), (4113)"),
				Entry("of a cell whose number starts the same", "INSERT INTO cell_fence VALUES ('170', 0); INSERT INTO cell_buckets VALUES (17), (217), (4113)"),
				Entry("of a cell whose number ends the same", "INSERT INTO cell_fence VALUES ('7', 0); INSERT INTO cell_buckets VALUES (17), (217), (4113)"),
				Entry("of the same cell with a space before it", "INSERT INTO cell_fence VALUES (' 17', 0); INSERT INTO cell_buckets VALUES (17), (217), (4113)"),
				Entry("of the same cell with a space after it", "INSERT INTO cell_fence VALUES ('17 ', 0); INSERT INTO cell_buckets VALUES (17), (217), (4113)"),
				Entry("of a cell without a number", "INSERT INTO cell_fence VALUES ('', 0); INSERT INTO cell_buckets VALUES (17), (217), (4113)"),
				Entry("with one bucket more", "INSERT INTO cell_fence VALUES ('17', 0); INSERT INTO cell_buckets VALUES (17), (217), (300), (4113)"),
				Entry("with one bucket fewer", "INSERT INTO cell_fence VALUES ('17', 0); INSERT INTO cell_buckets VALUES (217), (4113)"),
				Entry("with another bucket", "INSERT INTO cell_fence VALUES ('17', 0); INSERT INTO cell_buckets VALUES (18), (217), (4113)"),
				Entry("without the cell's own bucket", "INSERT INTO cell_fence VALUES ('17', 0); INSERT INTO cell_buckets VALUES (17), (217)"),
				Entry("without buckets", "INSERT INTO cell_fence VALUES ('17', 0)"),
				Entry("without a fence", "INSERT INTO cell_buckets VALUES (17), (217), (4113)"),
			)

			It("refuses the writer's login", func() {
				Expect(code(SetUp(ctx, connect(ctx, writeLogin, name), 17, []int{217}))).To(Equal("42501"))
				Expect(read[int](ctx, admins, noRows)).To(Equal(0))
			})

			DescribeTable("ends with PostgreSQL's error, and writes nothing, for a login", func(set, hold, want string) {
				owner := connectLate(ctx, name)
				run(ctx, owner, set)
				run(ctx, admins, "BEGIN")
				run(ctx, admins, hold)
				Expect(code(SetUp(ctx, owner, 17, []int{217}))).To(Equal(want))
				Expect(read[int](ctx, admins, noRows)).To(Equal(0))
				Expect(owner.IsClosed() || owner.PgConn().TxStatus() == 'I').To(BeTrue(), "a transaction is still open")
			},
				Entry("that only reads", "SET default_transaction_read_only = on", "SELECT 1", "25006"),
				Entry("with a limit for a lock", "SET lock_timeout = '200ms'", holdBuckets, "55P03"),
				Entry("with a limit for a statement", "SET statement_timeout = '200ms'", holdBuckets, "57014"),
				// These two also count while the client does nothing, and end the connection.
				Entry("with a limit for a transaction", "SET transaction_timeout = '1s'", "SELECT 1", "25P04"),
				Entry("with a limit for a pause", "SET idle_in_transaction_session_timeout = '200ms'", "SELECT 1", "25P03"),
			)

			It("leaves nothing behind when the second statement fails", func() {
				run(ctx, admins, "ALTER TABLE cell_buckets ADD CONSTRAINT x CHECK (bucket <> 217)")
				Expect(code(SetUp(ctx, owner, 17, []int{217}))).To(Equal("23514"))
				Expect(read[int](ctx, admins, noRows)).To(Equal(0))
				Expect(string(owner.PgConn().TxStatus())).To(Equal("I"), "a transaction is still open")
			})

			It("says that the outcome is unknown when the answer to the commit is lost", func() {
				cfg := config(ownerLogin, name)
				cfg.AfterNetConnect = func(_ context.Context, _ *pgconn.Config, c net.Conn) (net.Conn, error) {
					return deafConn{c, new(atomic.Bool)}, nil
				}
				Expect(SetUp(ctx, open(ctx, cfg), 17, []int{217})).To(MatchError(ContainSubstring("outcome unknown")))
				Expect(list(ctx, admins, firstRowsAre)).To(Equal([]string{"17 0", "217 0", "4113 0"}), "it was committed")
				Expect(SetUp(ctx, owner, 17, []int{217})).To(Succeed())
			})
		})

		Context("with another schema", func() {
			withDatabase()

			It("refuses a database with another locale", func() {
				other := connect(ctx, ownerLogin, newDatabase(ctx, "OWNER ledger_owner TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'"))
				Expect(SetUp(ctx, other, 17, []int{217})).To(MatchError(ErrServer))
				Expect(string(other.PgConn().TxStatus())).To(Equal("I"), "a transaction is still open")
			})

			It("refuses a database without a schema", func() {
				Expect(SetUp(ctx, owner, 17, []int{217})).To(MatchError(ErrOutdated))
			})

			DescribeTable("refuses, and writes nothing,", func(more []string, real bool, want error) {
				files := with(more...)
				if real { // The real second file, then one that this program doesn't have
					second, err := embedded.ReadFile("sql/0002_pruning.sql")
					Expect(err).NotTo(HaveOccurred())
					files["0002_pruning.sql"] = &fstest.MapFile{Data: second}
					files["0003_more.sql"] = &fstest.MapFile{Data: []byte("SELECT 1")}
				}
				_, err := apply(ctx, owner, files)
				Expect(err).NotTo(HaveOccurred())
				Expect(SetUp(ctx, owner, 17, []int{217})).To(MatchError(want))
				Expect(read[int](ctx, admins, noRows)).To(Equal(0))

				// The same rows are no reason to accept the schema.
				run(ctx, admins, "INSERT INTO cell_fence VALUES ('17', 0); INSERT INTO cell_buckets VALUES (217), (4113)")
				Expect(SetUp(ctx, owner, 17, []int{217})).To(MatchError(want))
			},
				Entry("an older schema", nil, false, ErrOutdated),
				Entry("a newer schema", nil, true, ErrUnknownVersion),
				Entry("a schema with another second file", []string{"SELECT 1"}, false, ErrChanged),
			)
		})
	})

	// ===== PHASE 3: Edge Cases =====
	Describe("Phase 3: Edge Cases", func() {
		withSchema()

		It("gives one cell every bucket of customers", func() {
			all := make([]int, 4096)
			for i := range all {
				all[i] = i
			}
			Expect(SetUp(ctx, owner, 17, all)).To(Succeed())
			Expect(read[int](ctx, admins, "SELECT count(*) FROM cell_buckets")).To(Equal(4097))
			Expect(SetUp(ctx, owner, 17, all)).To(Succeed())
		})

		It("gives each of the 64 cells its own bucket", func() {
			for cell := range 64 {
				Expect(bucketsOf(cell, []int{217})).To(Equal([]int{217, 4096 + cell}))
			}
		})

		DescribeTable("accepts", func(cell, bucket int, rows ...string) {
			Expect(SetUp(ctx, owner, cell, []int{bucket})).To(Succeed())
			Expect(list(ctx, admins, firstRowsAre)).To(Equal(rows))
			Expect(SetUp(ctx, owner, cell, []int{bucket})).To(Succeed(), "the second time")
		},
			Entry("the first cell and the first bucket", 0, 0, "0 0", "0 0", "4096 0"),
			Entry("the last cell and the last bucket", 63, 4095, "63 0", "4095 0", "4159 0"),
			Entry("a cell below 10, without a leading zero", 5, 217, "5 0", "217 0", "4101 0"),
		)
	})

	// ===== PHASE 4: Concurrency =====
	Describe("Phase 4: Concurrency", func() {
		withSchema()

		It("writes the rows once when two programs start together", func() {
			run(ctx, admins, lock)
			first, other := start(owner), start(connect(ctx, ownerLogin, name))
			Eventually(waiting(ctx, admins, ownerLogin)).WithContext(ctx).Should(Equal(2))
			run(ctx, admins, unlock)
			Eventually(ctx, first).Should(Receive(BeNil()))
			Eventually(ctx, other).Should(Receive(BeNil()))
			Expect(list(ctx, admins, firstRowsAre)).To(Equal([]string{"17 0", "217 0", "4113 0"}))
		})

		It("doesn't wait for the open batch of a cell that already runs", func() {
			Expect(SetUp(ctx, owner, 17, []int{217})).To(Succeed())
			writer := connect(ctx, writeLogin, name)
			run(ctx, writer, "BEGIN")
			run(ctx, writer, fence)
			run(ctx, writer, "UPDATE cell_buckets SET last_account = 1 WHERE bucket = 217")
			Eventually(start(owner)).WithTimeout(waitLimit / 2).Should(Receive(BeNil()))
		})

		It("doesn't wait for a writer that is raising the epoch", func() {
			Expect(SetUp(ctx, owner, 17, []int{217})).To(Succeed())
			writer := connect(ctx, writeLogin, name)
			run(ctx, writer, "BEGIN")
			run(ctx, writer, "UPDATE cell_fence SET epoch = epoch + 1")
			Eventually(start(owner)).WithTimeout(waitLimit / 2).Should(Receive(BeNil()))
		})

		It("stops waiting for the answer to the commit when the context ends", func() {
			c, muted := connectMuted(ctx, name)
			done := start(c)
			Eventually(ctx, muted).Should(BeClosed())
			cancel()
			var err error
			Eventually(done).WithTimeout(waitLimit).Should(Receive(&err))
			Expect(err).To(And(MatchError(context.Canceled), MatchError(ContainSubstring("outcome unknown"))))
		})

		DescribeTable("stops waiting when the context ends", func(hold string) {
			run(ctx, admins, "BEGIN")
			run(ctx, admins, hold)
			watcher := connect(ctx, "", name)
			done := start(owner)
			Eventually(waiting(ctx, watcher, ownerLogin)).WithContext(ctx).Should(Equal(1))
			cancel()
			var err error
			Eventually(done).WithTimeout(waitLimit).Should(Receive(&err))
			Expect(err).To(MatchError(context.Canceled))

			ctx, cancel = context.WithTimeout(context.Background(), waitLimit)
			run(ctx, admins, "ROLLBACK")
			Expect(read[int](ctx, admins, noRows)).To(Equal(0))
		},
			Entry("for the lock", "SELECT pg_advisory_xact_lock(119182731994482)"),
			Entry("to read the schema's version", "LOCK schema_migrations"),
			Entry("to read the fence", "LOCK cell_fence"),
			Entry("to read the buckets", "LOCK cell_buckets"),
			Entry("to write the fence", "LOCK cell_fence IN SHARE MODE"),
			Entry("to write the buckets", "LOCK cell_buckets IN SHARE MODE"),
		)
	})
})
