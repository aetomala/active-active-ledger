package schema

import (
	"context"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing/fstest"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// ===== Statements =====

const (
	tableCount = "SELECT count(*) FROM pg_class WHERE relkind = 'r' AND relnamespace = 'public'::regnamespace"
	newest     = "SELECT max(version) FROM schema_migrations"
	fence      = "SELECT epoch FROM cell_fence WHERE cell_id = '17' FOR SHARE" // As a batch reads it
	setUp      = "INSERT INTO cell_fence VALUES ('17', 4)"
	held       = "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"

	// The lock's number is written out: an older program must wait for the
	// same one.
	lock   = "SELECT pg_advisory_lock(119182731994482)"
	unlock = "SELECT pg_advisory_unlock(119182731994482)"
)

// ===== Helpers =====

// with returns the real first file, followed by one file for each of more.
func with(more ...string) fstest.MapFS {
	GinkgoHelper()
	first, err := embedded.ReadFile("sql/0001_initial.sql")
	Expect(err).NotTo(HaveOccurred())
	files := fstest.MapFS{"0001_initial.sql": {Data: first}}
	for i, sql := range more {
		files["000"+string(rune('2'+i))+"_more.sql"] = &fstest.MapFile{Data: []byte(sql)}
	}
	return files
}

// waiting returns a function that counts the sessions of login that wait for a
// lock in the database of c.
func waiting(ctx context.Context, c *pgx.Conn, login string) func() int {
	return func() int {
		return read[int](ctx, c, "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND usename = '"+login+"'")
	}
}

// result is what one call returned. It is suitable for sending through a
// channel, so that the test checks it outside the goroutine. It is a plain
// value, so copies are safe for concurrent use.
type result struct {
	n   int   // The count of files, or the epoch that was read
	err error // Nil if the call succeeded
}

// deafConn is a network connection that loses the server's answer to a COMMIT.
// It is suitable for tests of an unknown outcome: the server has committed, and
// the client can't know. It is safe for concurrent use as far as net.Conn is.
type deafConn struct {
	net.Conn              // The real connection
	deaf     *atomic.Bool // Set once a COMMIT was sent
}

// Write sends b, and remembers if it was a COMMIT. It has the errors of the real
// connection.
func (c deafConn) Write(b []byte) (int, error) {
	if strings.Contains(string(b), "commit\x00") { // Not "read committed"
		c.deaf.Store(true)
	}
	return c.Conn.Write(b)
}

// Read returns what the server sent. Returns net.ErrClosed instead if a COMMIT
// was sent — the answer has arrived by then, and is thrown away.
func (c deafConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if c.deaf.Load() {
		return 0, net.ErrClosed
	}
	return n, err
}

// ===== Tests =====

var _ = Describe("Apply", func() {
	var (
		ctx           context.Context
		cancel        context.CancelFunc
		good          server // The values of a server that can hold a cell
		name          string // The database of this test
		owner, second *pgx.Conn
		admins        *pgx.Conn
	)

	BeforeEach(func() {
		ctx, cancel = context.WithTimeout(context.Background(), waitLimit)
		good = server{version: 170012, encoding: "UTF8", provider: "b", locale: "C.UTF-8",
			owner: role{exists: true}, writer: role{exists: true}}
	})

	AfterEach(func() {
		cancel()
	})

	// withDatabase gives each test of a container a new database, two
	// connections that can apply the schema, and one of the administrator.
	withDatabase := func() {
		BeforeEach(func() {
			name = newDatabase(ctx, database)
			owner, second = connect(ctx, ownerLogin, name), connect(ctx, ownerLogin, name)
			admins = connect(ctx, "", name)
		})
	}

	// start calls apply in a goroutine, and returns the channel of its result.
	start := func(c *pgx.Conn, files fstest.MapFS) <-chan result {
		done := make(chan result, 1)
		go func() {
			n, err := apply(ctx, c, files)
			done <- result{n, err}
		}()
		return done
	}

	// ===== PHASE 1: Core Operations =====
	Describe("Phase 1: Core Operations", func() {
		Context("without a connection", func() {
			It("has the blocks of the design as its first file", func() {
				design, err := os.ReadFile("../docs/design/ledger.md")
				Expect(err).NotTo(HaveOccurred())
				_, rest, ok := strings.Cut(string(design), "\n### 3.3 Data in a cell\n")
				Expect(ok).To(BeTrue())
				part, _, ok := strings.Cut(rest, "\n## 4. The steps\n")
				Expect(ok).To(BeTrue())
				var blocks []string
				for {
					_, after, ok := strings.Cut(part, "\n```sql\n")
					if !ok {
						break
					}
					block, after, ok := strings.Cut(after, "```")
					Expect(ok).To(BeTrue())
					blocks, part = append(blocks, block), after
				}
				Expect(blocks).To(HaveLen(3))
				first, err := embedded.ReadFile("sql/0001_initial.sql")
				Expect(err).NotTo(HaveOccurred())
				Expect(string(first)).To(Equal(strings.Join(blocks, "\n")))
			})

			DescribeTable("accepts a server", func(version int) {
				good.version = version
				Expect(good.check()).To(Succeed())
			},
				Entry("with 17.12", 170012),
				Entry("with the last 17", 179999),
			)
		})

		Context("with a database", func() {
			withDatabase()

			It("creates the schema and records the file", func() {
				Expect(Apply(ctx, owner)).To(Equal(1))
				Expect(read[int](ctx, admins, tableCount)).To(Equal(11))
				// The file as it was merged. A change to it can't be repaired by a new hash.
				Expect(list(ctx, admins, "SELECT version || ' ' || name || ' ' || encode(sha256, 'hex') FROM schema_migrations")).
					To(Equal([]string{"1 0001_initial 8eead461ed74158f6d266942575de4007fb5fcf0532d26be23671c3d9f9f25d9"}))
				Expect(list(ctx, admins, "SELECT DISTINCT tableowner::text FROM pg_tables WHERE schemaname = 'public'")).
					To(Equal([]string{"ledger_owner"}))
			})

			It("does nothing the second time, and leaves the epoch alone", func() {
				Expect(Apply(ctx, owner)).To(Equal(1))
				run(ctx, admins, setUp)
				Expect(Apply(ctx, owner)).To(Equal(0))
				Expect(read[int](ctx, admins, fence)).To(Equal(4))
				Expect(string(owner.PgConn().TxStatus())).To(Equal("I"), "a transaction is still open")
				Expect(read[string](ctx, owner, "SELECT current_user::text")).To(Equal(ownerLogin), "the role wasn't given back")
				Expect(read[int](ctx, admins, held)).To(Equal(0), "the lock is still held")
			})

			It("raises the epoch once for an upgrade, without a new owner", func() {
				Expect(apply(ctx, owner, with())).To(Equal(1))
				run(ctx, admins, setUp)
				Expect(apply(ctx, owner, with("CREATE TABLE x2 (a int)", "ALTER TABLE x2 ADD b int"))).To(Equal(2)) // The second needs the first
				Expect(read[int](ctx, admins, fence)).To(Equal(5))
				Expect(read[int](ctx, admins, "SELECT count(*) FROM cell_owners")).To(Equal(0))
				Expect(read[int](ctx, admins, newest)).To(Equal(3))
			})

			It("reads the server's real settings", func() {
				tx, err := admins.Begin(ctx)
				Expect(err).NotTo(HaveOccurred())
				defer func() { _ = tx.Rollback(ctx) }()

				s, err := readServer(ctx, tx)
				Expect(err).NotTo(HaveOccurred())
				Expect(s.version / 10000).To(Equal(17))
				s.version = good.version
				Expect(s).To(Equal(good))

				// The roles belong to the server, so each change is rolled back.
				_, err = tx.Exec(ctx, "ALTER ROLE ledger_owner LOGIN; ALTER ROLE ledger_writer SUPERUSER; GRANT pg_write_all_data TO ledger_writer")
				Expect(err).NotTo(HaveOccurred())
				s, err = readServer(ctx, tx)
				Expect(err).NotTo(HaveOccurred())
				Expect([]any{s.owner, s.writer, s.member}).To(Equal([]any{role{exists: true, login: true}, role{exists: true, superuser: true}, true}))

				_, err = tx.Exec(ctx, "ALTER ROLE ledger_owner NOLOGIN SUPERUSER; ALTER ROLE ledger_writer LOGIN NOSUPERUSER")
				Expect(err).NotTo(HaveOccurred())
				s, err = readServer(ctx, tx)
				Expect(err).NotTo(HaveOccurred())
				Expect([]any{s.owner, s.writer}).To(Equal([]any{role{exists: true, superuser: true}, role{exists: true, login: true}}))

				_, err = tx.Exec(ctx, "ALTER ROLE ledger_owner RENAME TO ledger_owner_away; ALTER ROLE ledger_writer RENAME TO ledger_writer_away")
				Expect(err).NotTo(HaveOccurred())
				s, err = readServer(ctx, tx)
				Expect(err).NotTo(HaveOccurred())
				Expect([]any{s.owner, s.writer, s.member}).To(Equal([]any{role{}, role{}, false}))
			})
		})
	})

	// ===== PHASE 2: Error Cases =====
	Describe("Phase 2: Error Cases", func() {
		Context("without a connection", func() {
			It("returns the context error before it uses the connection", func() {
				cancel()
				n, err := Apply(ctx, nil)
				Expect(err).To(BeIdenticalTo(context.Canceled))
				Expect(n).To(Equal(0))
			})

			DescribeTable("refuses a file name before it uses the connection", func(name string) {
				files := with()
				files[name] = &fstest.MapFile{Data: []byte("SELECT 1")}
				_, err := apply(ctx, nil, files)
				Expect(err).To(MatchError(ErrFiles))
			},
				Entry("with a gap", "0003_gap.sql"),
				Entry("with a number twice", "0001_second.sql"),
				Entry("with too few digits", "002_short.sql"),
				Entry("with a capital letter", "0002_Upper.sql"),
			)

			DescribeTable("refuses a server", func(change func(*server)) {
				change(&good)
				Expect(good.check()).To(MatchError(ErrServer))
			},
				Entry("with 17.11", func(s *server) { s.version = 170011 }),
				Entry("with 18", func(s *server) { s.version = 180000 }),
				Entry("with another encoding", func(s *server) { s.encoding = "SQL_ASCII" }),
				Entry("with the operating system's C.UTF-8", func(s *server) { s.provider = "c" }),
				Entry("with another built-in locale", func(s *server) { s.locale = "C" }),
				Entry("without ledger_owner", func(s *server) { s.owner.exists = false }),
				Entry("without ledger_writer", func(s *server) { s.writer.exists = false }),
				Entry("where ledger_owner can log in", func(s *server) { s.owner.login = true }),
				Entry("where ledger_writer can log in", func(s *server) { s.writer.login = true }),
				Entry("where ledger_owner is a superuser", func(s *server) { s.owner.superuser = true }),
				Entry("where ledger_writer is a superuser", func(s *server) { s.writer.superuser = true }),
				Entry("where ledger_writer is a member of another role", func(s *server) { s.member = true }),
			)
		})

		Context("with a database", func() {
			withDatabase()

			It("refuses a database with another locale", func() {
				other := connect(ctx, ownerLogin, newDatabase(ctx, "OWNER ledger_owner TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'"))
				_, err := Apply(ctx, other)
				Expect(err).To(MatchError(ErrServer))
				Expect(read[int](ctx, other, tableCount)).To(Equal(0))
			})

			It("refuses the writer's login", func() {
				_, err := Apply(ctx, connect(ctx, writeLogin, name))
				Expect(code(err)).To(Equal("42501"))
			})

			It("refuses a file that has changed", func() {
				Expect(apply(ctx, owner, with("SELECT 1", "SELECT 2"))).To(Equal(3))
				_, err := apply(ctx, owner, with("SELECT 1 ", "SELECT 2", "CREATE TABLE x4 (a int)")) // Not the newest one
				Expect(err).To(MatchError(ErrChanged))
				Expect(read[int](ctx, admins, tableCount)).To(Equal(11))
			})

			It("refuses a file with another name", func() {
				Expect(apply(ctx, owner, with("SELECT 1"))).To(Equal(2))
				files := with()
				files["0002_other.sql"] = &fstest.MapFile{Data: []byte("SELECT 1")}
				_, err := apply(ctx, owner, files)
				Expect(err).To(MatchError(ErrChanged))
			})

			It("refuses a database with a newer version", func() {
				Expect(apply(ctx, owner, with("SELECT 1"))).To(Equal(2))
				_, err := apply(ctx, owner, with())
				Expect(err).To(MatchError(ErrUnknownVersion))
			})

			It("refuses a database with a gap in its versions", func() {
				Expect(apply(ctx, owner, with("SELECT 1", "SELECT 1"))).To(Equal(3))
				run(ctx, admins, "DELETE FROM schema_migrations WHERE version = 2")
				_, err := apply(ctx, owner, with("SELECT 1", "SELECT 1"))
				Expect(err).To(MatchError(ErrUnknownVersion))
			})

			It("leaves nothing of a failed first run", func() {
				_, err := apply(ctx, owner, with("SELECT 1/0"))
				Expect(code(err)).To(Equal("22012"))
				Expect(string(owner.PgConn().TxStatus())).To(Equal("I"), "a transaction is still open")
				Expect(read[int](ctx, admins, held)).To(Equal(0), "the lock is still held")
				Expect(read[int](ctx, admins, tableCount)).To(Equal(0))
			})

			It("leaves nothing of a failed upgrade", func() {
				Expect(apply(ctx, owner, with())).To(Equal(1))
				run(ctx, admins, setUp)
				_, err := apply(ctx, owner, with("CREATE TABLE x2 (a int)", "SELECT 1/0"))
				Expect(code(err)).To(Equal("22012"))
				Expect(read[int](ctx, admins, fence)).To(Equal(4))
				Expect(read[int](ctx, admins, tableCount)).To(Equal(11))
				Expect(read[int](ctx, admins, newest)).To(Equal(1))
			})

			DescribeTable("reports a file that ends the transaction, and doesn't record it", func(sql, sqlstate string) {
				Expect(apply(ctx, owner, with())).To(Equal(1))
				_, err := apply(ctx, owner, with(sql))
				Expect(err).To(MatchError(ErrFiles))
				Expect(code(err)).To(Equal(sqlstate))
				Expect(read[int](ctx, admins, newest)).To(Equal(1))
			},
				Entry("with COMMIT", "COMMIT", "none"),
				Entry("with COMMIT and BEGIN", "COMMIT; BEGIN", "none"),
				Entry("with COMMIT AND CHAIN", "COMMIT AND CHAIN", "none"),
				Entry("with COMMIT before it fails", "COMMIT; SELECT 1/0", "22012"),
				Entry("with COMMIT and BEGIN before it fails", "COMMIT; BEGIN; SELECT 1/0", "22012"),
				Entry("with ROLLBACK, BEGIN and COMMIT before it fails", "ROLLBACK; BEGIN; COMMIT; SELECT 1/0", "22012"),
			)

			DescribeTable("gives PostgreSQL's error for a file that fails without a commit", func(sql string) {
				Expect(apply(ctx, owner, with())).To(Equal(1))
				_, err := apply(ctx, owner, with(sql))
				Expect(code(err)).To(Equal("22012"))
				Expect(err).NotTo(MatchError(ErrFiles))
				Expect(read[int](ctx, admins, tableCount)).To(Equal(11))
			},
				Entry("with a statement before it", "CREATE TABLE x2 (a int); SELECT 1/0"),
				Entry("with ROLLBACK and BEGIN before it", "ROLLBACK; BEGIN; CREATE TABLE x2 (a int); SELECT 1/0"),
			)

			It("stops waiting when the context ends", func() {
				run(ctx, admins, lock)
				done := start(owner, with())
				Eventually(waiting(ctx, admins, ownerLogin)).WithContext(ctx).Should(Equal(1))
				cancel()
				var r result
				Eventually(done).WithTimeout(waitLimit).Should(Receive(&r))
				Expect(r.err).To(MatchError(context.Canceled))

				ctx, cancel = context.WithTimeout(context.Background(), waitLimit)
				run(ctx, admins, unlock)
				Expect(Apply(ctx, second)).To(Equal(1))
			})

			It("says that the outcome is unknown when the answer to the commit is lost", func() {
				cfg := config(ownerLogin, name)
				// After TLS, if the server has it. Before, the COMMIT can't be seen.
				cfg.AfterNetConnect = func(_ context.Context, _ *pgconn.Config, c net.Conn) (net.Conn, error) {
					return deafConn{c, new(atomic.Bool)}, nil
				}
				n, err := Apply(ctx, open(ctx, cfg))
				Expect(err).To(MatchError(ContainSubstring("outcome unknown")))
				Expect(n).To(Equal(0))
				Expect(read[int](ctx, admins, tableCount)).To(Equal(11), "it was committed")
				Expect(Apply(ctx, owner)).To(Equal(0))
			})
		})
	})

	// ===== PHASE 3: Edge Cases =====
	Describe("Phase 3: Edge Cases", func() {
		withDatabase()

		It("ignores the login's own search path", func() {
			run(ctx, admins, "CREATE SCHEMA other AUTHORIZATION ledger_owner")
			run(ctx, owner, "SET search_path = other")
			Expect(Apply(ctx, owner)).To(Equal(1))
			Expect(read[string](ctx, owner, "SHOW search_path")).To(Equal("other"), "the search path wasn't given back")
			Expect(read[int](ctx, admins, tableCount)).To(Equal(11))
		})

		It("waits for the disk, whatever the login's own setting is", func() {
			run(ctx, owner, "SET synchronous_commit = off")
			Expect(apply(ctx, owner, with("CREATE TABLE seen AS SELECT current_setting('synchronous_commit') AS v"))).To(Equal(2))
			Expect(read[string](ctx, admins, "SELECT v FROM seen")).To(Equal("on"))
			Expect(read[string](ctx, owner, "SHOW synchronous_commit")).To(Equal("off"), "the setting wasn't given back")
		})

		It("upgrades a cell that has no fence row yet", func() {
			Expect(apply(ctx, owner, with())).To(Equal(1))
			Expect(apply(ctx, owner, with("CREATE TABLE x2 (a int)"))).To(Equal(1))
		})
	})

	// ===== PHASE 4: Concurrency =====
	Describe("Phase 4: Concurrency", func() {
		withDatabase()

		// both starts two calls that wait for the lock, lets them go together,
		// and returns their results.
		both := func(files fstest.MapFS) []result {
			GinkgoHelper()
			run(ctx, admins, lock)
			first, other := start(owner, files), start(second, files)
			Eventually(waiting(ctx, admins, ownerLogin)).WithContext(ctx).Should(Equal(2))
			run(ctx, admins, unlock)
			results := make([]result, 2)
			Eventually(ctx, first).Should(Receive(&results[0]))
			Eventually(ctx, other).Should(Receive(&results[1]))
			return results
		}

		It("creates the schema once when two programs start together", func() {
			Expect(both(with())).To(ConsistOf(result{1, nil}, result{0, nil}))
			Expect(read[int](ctx, admins, tableCount)).To(Equal(11))
			Expect(read[int](ctx, admins, "SELECT count(*) FROM schema_migrations")).To(Equal(1))
		})

		It("upgrades once when two programs start together", func() {
			Expect(apply(ctx, owner, with())).To(Equal(1))
			run(ctx, admins, setUp)
			Expect(both(with("CREATE TABLE x2 (a int)"))).To(ConsistOf(result{1, nil}, result{0, nil}))
			Expect(read[int](ctx, admins, fence)).To(Equal(5))
			Expect(read[int](ctx, admins, "SELECT count(*) FROM schema_migrations")).To(Equal(2))
		})

		Context("while a writer runs", func() {
			var writer *pgx.Conn

			BeforeEach(func() {
				Expect(apply(ctx, owner, with())).To(Equal(1))
				run(ctx, admins, setUp)
				writer = connect(ctx, writeLogin, name)
			})

			DescribeTable("waits for the open batch, and sees what it wrote", func(isolation string) {
				run(ctx, owner, "SET default_transaction_isolation = '"+isolation+"'")
				batch, err := writer.Begin(ctx)
				Expect(err).NotTo(HaveOccurred())
				defer func() { _ = batch.Rollback(ctx) }()
				_, err = batch.Exec(ctx, fence)
				Expect(err).NotTo(HaveOccurred())
				done := start(owner, with("CREATE TABLE seen AS SELECT count(*) AS n FROM cell_counters"))
				Eventually(waiting(ctx, admins, ownerLogin)).WithContext(ctx).Should(Equal(1))
				_, err = batch.Exec(ctx, "INSERT INTO cell_counters VALUES ('seq', 1)")
				Expect(err).NotTo(HaveOccurred())
				Expect(batch.Commit(ctx)).To(Succeed())
				Eventually(ctx, done).Should(Receive(Equal(result{1, nil})))
				Expect(read[int](ctx, admins, "SELECT n FROM seen")).To(Equal(1))
			},
				Entry("with PostgreSQL's own isolation level", "read committed"),
				Entry("with a login that has a stricter one", "repeatable read"),
			)

			DescribeTable("stops an upgrade when the context ends", func(hold string) {
				run(ctx, writer, "BEGIN")
				run(ctx, writer, hold)
				done := start(owner, with("SELECT pg_advisory_xact_lock(7)"))
				Eventually(waiting(ctx, admins, ownerLogin)).WithContext(ctx).Should(Equal(1))
				cancel()
				var r result
				Eventually(done).WithTimeout(waitLimit).Should(Receive(&r))
				Expect(r.err).To(MatchError(context.Canceled))

				ctx, cancel = context.WithTimeout(context.Background(), waitLimit)
				Expect(read[int](ctx, admins, newest)).To(Equal(1))
			},
				Entry("while it waits for the open batch", fence),
				Entry("while a file runs", "SELECT pg_advisory_xact_lock(7)"),
			)

			It("shows the new epoch to a batch that starts meanwhile", func() {
				holder := connect(ctx, "", name)
				run(ctx, holder, "SELECT pg_advisory_lock(7)")
				done := start(owner, with("SELECT pg_advisory_xact_lock(7)"))
				Eventually(waiting(ctx, admins, ownerLogin)).WithContext(ctx).Should(Equal(1))
				seen := make(chan result, 1)
				go func() {
					var r result
					r.err = writer.QueryRow(ctx, fence).Scan(&r.n)
					seen <- r
				}()
				Eventually(waiting(ctx, admins, writeLogin)).WithContext(ctx).Should(Equal(1))
				run(ctx, holder, "SELECT pg_advisory_unlock(7)")
				Eventually(ctx, done).Should(Receive(Equal(result{1, nil})))
				Eventually(ctx, seen).Should(Receive(Equal(result{5, nil})))
			})
		})
	})
})
