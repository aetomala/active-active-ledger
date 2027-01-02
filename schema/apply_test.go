package schema

import (
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing/fstest"
	"time"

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

	// Each of the two lets others read, and not write. It holds the last statement
	// that can wait for a lock, of Apply and of SetUp: the limits of a lock and of
	// a statement have to last until there.
	holdVersions = "LOCK schema_migrations IN SHARE MODE"
	holdBuckets  = "LOCK cell_buckets IN SHARE MODE"

	// The lock's number is written out: an older program must wait for the
	// same one.
	lock   = "SELECT pg_advisory_lock(119182731994482)"
	unlock = "SELECT pg_advisory_unlock(119182731994482)"
)

// ===== Helpers =====

// with returns the real first file, followed by one file for each of more. They
// take the place of the other real files.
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

// upTo returns the first n of the real files. It is for tests of an older cell.
func upTo(n int) fstest.MapFS {
	GinkgoHelper()
	entries, err := embedded.ReadDir("sql")
	Expect(err).NotTo(HaveOccurred())
	files := fstest.MapFS{}
	for _, e := range entries[:n] {
		data, err := embedded.ReadFile("sql/" + e.Name())
		Expect(err).NotTo(HaveOccurred())
		files[e.Name()] = &fstest.MapFile{Data: data}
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
	if strings.Contains(string(b), "\x0bcommit\x00") { // The whole statement, with its length before it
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

// lateConn is a network connection that sends a COMMIT 1.5 s late. It is suitable
// for tests of the limits that also count while the client does nothing. It is
// safe for concurrent use as far as net.Conn is.
type lateConn struct {
	net.Conn // The real connection
}

// Write sends b, and waits before it if it is a COMMIT. It has the errors of the
// real connection.
func (c lateConn) Write(b []byte) (int, error) {
	if strings.Contains(string(b), "\x0bcommit\x00") { // The whole statement, with its length before it
		time.Sleep(1500 * time.Millisecond)
	}
	return c.Conn.Write(b)
}

// connectLate is connect for the owner's login, through a lateConn.
func connectLate(ctx context.Context, name string) *pgx.Conn {
	GinkgoHelper()
	cfg := config(ownerLogin, name)
	cfg.AfterNetConnect = func(_ context.Context, _ *pgconn.Config, c net.Conn) (net.Conn, error) {
		return lateConn{c}, nil
	}
	return open(ctx, cfg)
}

// mutedConn is a network connection that doesn't send a COMMIT, so no answer
// comes. It is suitable for tests of a wait for the commit. It is safe for
// concurrent use as far as net.Conn is, for one COMMIT.
type mutedConn struct {
	net.Conn               // The real connection
	muted    chan struct{} // Closed when a COMMIT was held back
}

// Write sends b, unless it is a COMMIT. It has the errors of the real connection.
func (c mutedConn) Write(b []byte) (int, error) {
	if strings.Contains(string(b), "\x0bcommit\x00") { // The whole statement, with its length before it
		close(c.muted)
		return len(b), nil
	}
	return c.Conn.Write(b)
}

// connectMuted is connect for the owner's login, through a mutedConn. It also
// returns the channel that is closed when a COMMIT was held back.
func connectMuted(ctx context.Context, name string) (*pgx.Conn, <-chan struct{}) {
	GinkgoHelper()
	muted := make(chan struct{})
	cfg := config(ownerLogin, name)
	cfg.AfterNetConnect = func(_ context.Context, _ *pgconn.Config, c net.Conn) (net.Conn, error) {
		return mutedConn{c, muted}, nil
	}
	return open(ctx, cfg), muted
}

// settingNames returns the part before " = " of each line.
func settingNames(lines []string) []string {
	names := make([]string, 0, len(lines))
	for _, l := range lines {
		name, _, _ := strings.Cut(l, " = ")
		names = append(names, name)
	}
	return names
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
			owner: role{exists: true}, writer: role{exists: true}, replication: "origin"}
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

			It("has the index of the design as its second file", func() {
				design, err := os.ReadFile("../docs/design/ledger.md")
				Expect(err).NotTo(HaveOccurred())
				_, rest, ok := strings.Cut(string(design), "\n**Pruning** is a batch item")
				Expect(ok).To(BeTrue())
				_, rest, ok = strings.Cut(rest, "\n```sql\n")
				Expect(ok).To(BeTrue())
				block, _, ok := strings.Cut(rest, "```")
				Expect(ok).To(BeTrue())
				second, err := embedded.ReadFile("sql/0002_pruning.sql")
				Expect(err).NotTo(HaveOccurred())
				Expect(string(second)).To(Equal(block))
			})

			It("has the first block about dates in the design as its third file", func() {
				design, err := os.ReadFile("../docs/design/ledger.md")
				Expect(err).NotTo(HaveOccurred())
				_, rest, ok := strings.Cut(string(design), "\n### 5.7 Dates and references\n")
				Expect(ok).To(BeTrue())
				_, rest, ok = strings.Cut(rest, "\n```sql\n")
				Expect(ok).To(BeTrue())
				block, _, ok := strings.Cut(rest, "```")
				Expect(ok).To(BeTrue())
				third, err := embedded.ReadFile("sql/0003_dates.sql")
				Expect(err).NotTo(HaveOccurred())
				Expect(string(third)).To(Equal(block))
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

			It("creates the schema and records the files", func() {
				Expect(Apply(ctx, owner)).To(Equal(3))
				Expect(read[int](ctx, admins, tableCount)).To(Equal(12))
				// The files as they were merged. A change to one can't be repaired by a new hash.
				Expect(list(ctx, admins, "SELECT version || ' ' || name || ' ' || encode(sha256, 'hex') FROM schema_migrations ORDER BY version")).
					To(Equal([]string{
						"1 0001_initial 8eead461ed74158f6d266942575de4007fb5fcf0532d26be23671c3d9f9f25d9",
						"2 0002_pruning 60d86cdaaf502da6e94231cb654d27f637630c84d0ecb1447ea69ccc31309e22",
						"3 0003_dates 350c489138c8f038f287db64bcf7a68f1fef3f6cfad3343fb1a389132ce5fdc3",
					}))
				Expect(list(ctx, admins, "SELECT DISTINCT tableowner::text FROM pg_tables WHERE schemaname = 'public'")).
					To(Equal([]string{"ledger_owner"}))
			})

			It("upgrades a cell of the first schema that has data to the second", func() {
				Expect(apply(ctx, owner, with())).To(Equal(1))
				run(ctx, admins, cellRows+oldRows)
				Expect(apply(ctx, owner, upTo(2))).To(Equal(1))
				Expect(read[int](ctx, admins, fence)).To(Equal(2))
				Expect(read[int](ctx, admins, "SELECT count(*) FROM idempotency")).To(Equal(1))
				Expect(read[bool](ctx, admins, "SELECT indisvalid FROM pg_index WHERE indexrelid = 'idempotency_created_at'::regclass")).To(BeTrue())
			})

			It("upgrades a cell of the second schema that has no account", func() {
				Expect(apply(ctx, owner, upTo(2))).To(Equal(2))
				run(ctx, admins, cellRows)
				Expect(Apply(ctx, owner)).To(Equal(1))
				Expect(read[int](ctx, admins, fence)).To(Equal(2))
				Expect(list(ctx, admins, "SELECT bucket || ' ' || last_account FROM cell_buckets ORDER BY bucket")).To(Equal([]string{"0 0", "217 2", "4113 1"}))
				Expect(read[int](ctx, admins, "SELECT count(*) FROM banks")).To(Equal(0))
			})

			It("does nothing the second time, and leaves the epoch alone", func() {
				Expect(Apply(ctx, owner)).To(Equal(3))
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
				Entry("where foreign keys are switched off", func(s *server) { s.replication = "replica" }),
				Entry("where session_replication_role is local", func(s *server) { s.replication = "local" }),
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

			It("refuses a login whose foreign keys are switched off", func() {
				run(ctx, admins, "ALTER ROLE "+ownerLogin+" IN DATABASE "+name+" SET session_replication_role = replica")
				_, err := Apply(ctx, connect(ctx, ownerLogin, name))
				Expect(err).To(MatchError(ErrServer))
				run(ctx, admins, "SET session_replication_role = replica") // Only for this connection
				_, err = Apply(ctx, admins)
				Expect(err).To(MatchError(ErrServer))
				Expect(read[int](ctx, admins, tableCount)).To(Equal(0))
			})

			It("refuses the writer's login", func() {
				_, err := Apply(ctx, connect(ctx, writeLogin, name))
				Expect(code(err)).To(Equal("42501"))
			})

			DescribeTable("refuses dates for a cell of the second schema that has", func(rows, sqlstate, name string) {
				Expect(apply(ctx, owner, upTo(2))).To(Equal(2))
				run(ctx, admins, cellRows+rows)
				_, err := Apply(ctx, owner)
				var pg *pgconn.PgError
				Expect(errors.As(err, &pg)).To(BeTrue())
				Expect(pg.Code + " " + pg.ConstraintName + pg.ColumnName).To(Equal(sqlstate + " " + name))
				Expect(read[int](ctx, admins, newest)).To(Equal(2))
				Expect(read[int](ctx, admins, tableCount)).To(Equal(11))
				Expect(read[int](ctx, admins, fence)).To(Equal(1))
			},
				Entry("accounts, a transaction and its entry", oldRows, "23503", "account_bank"),
				Entry("one account", "INSERT INTO accounts (id, tenant, customer, currency) VALUES (217000000000001, 'bank-x', 'c1', 'USD')", "23503", "account_bank"),
				Entry("one transaction", "INSERT INTO transactions VALUES ("+id1+", 'bank-x', 'posting', 5, 'USD', "+hash+", 1)", "23502", "business_date"),
			)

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

			It("refuses a file with another name that isn't the newest", func() {
				Expect(apply(ctx, owner, with("SELECT 1", "SELECT 2"))).To(Equal(3))
				files := with("SELECT 1", "SELECT 2")
				files["0002_other.sql"] = files["0002_more.sql"]
				delete(files, "0002_more.sql")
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

			It("stops waiting for the answer to the commit when the context ends", func() {
				c, muted := connectMuted(ctx, name)
				done := make(chan error, 1)
				go func() { _, err := Apply(ctx, c); done <- err }()
				Eventually(ctx, muted).Should(BeClosed())
				cancel()
				var err error
				Eventually(done).WithTimeout(waitLimit).Should(Receive(&err))
				Expect(err).To(And(MatchError(context.Canceled), MatchError(ContainSubstring("outcome unknown"))))
			})

			DescribeTable("ends with PostgreSQL's error, and upgrades nothing, for a login", func(set, hold, want string) {
				Expect(apply(ctx, owner, with())).To(Equal(1))
				run(ctx, admins, setUp)
				owner := connectLate(ctx, name)
				run(ctx, owner, set)
				run(ctx, admins, "BEGIN")
				run(ctx, admins, hold)
				_, err := Apply(ctx, owner)
				Expect(code(err)).To(Equal(want))
				Expect(read[int](ctx, admins, fence)).To(Equal(4))
				Expect(read[int](ctx, admins, newest)).To(Equal(1))
				Expect(owner.IsClosed() || owner.PgConn().TxStatus() == 'I').To(BeTrue(), "a transaction is still open")
			},
				Entry("that only reads", "SET default_transaction_read_only = on", "SELECT 1", "25006"),
				Entry("with a limit for a lock", "SET lock_timeout = '200ms'", holdVersions, "55P03"),
				Entry("with a limit for a statement", "SET statement_timeout = '200ms'", holdVersions, "57014"),
				// These two also count while the client does nothing, and end the connection.
				Entry("with a limit for a transaction", "SET transaction_timeout = '1s'", "SELECT 1", "25P04"),
				Entry("with a limit for a pause", "SET idle_in_transaction_session_timeout = '200ms'", "SELECT 1", "25P03"),
			)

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
				Expect(Apply(ctx, second)).To(Equal(3))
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
				Expect(read[int](ctx, admins, tableCount)).To(Equal(12), "it was committed")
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
			Expect(Apply(ctx, owner)).To(Equal(3))
			Expect(read[string](ctx, owner, "SHOW search_path")).To(Equal("other"), "the search path wasn't given back")
			Expect(read[int](ctx, admins, tableCount)).To(Equal(12))
		})

		It("waits for the disk, whatever the login's own setting is", func() {
			run(ctx, owner, "SET synchronous_commit = off")
			Expect(apply(ctx, owner, with("CREATE TABLE seen AS SELECT current_setting('synchronous_commit') AS v"))).To(Equal(2))
			Expect(read[string](ctx, admins, "SELECT v FROM seen")).To(Equal("on"))
			Expect(read[string](ctx, owner, "SHOW synchronous_commit")).To(Equal("off"), "the setting wasn't given back")
		})

		It("stores the letters of a file, whatever the login's own encoding is", func() {
			run(ctx, owner, "SET client_encoding = 'LATIN1'")
			Expect(apply(ctx, owner, with("CREATE TABLE seen AS SELECT 'é'::text AS v"))).To(Equal(2))
			Expect(read[string](ctx, admins, "SELECT v FROM seen")).To(Equal("é"))
			Expect(read[string](ctx, owner, "SHOW client_encoding")).To(Equal("LATIN1"), "the encoding wasn't given back")
		})

		// Each value is one that PostgreSQL gives with its built-in defaults. The
		// date is the exception: it has two meanings, so it must be an error.
		DescribeTable("gives this the same meaning, whatever the login's own setting is:", func(name, login, value, want string) {
			_, err := owner.Exec(ctx, "SELECT set_config($1, $2, false)", name, login)
			Expect(err).NotTo(HaveOccurred())
			before := read[string](ctx, owner, "SHOW "+name)
			Expect(apply(ctx, owner, with("CREATE TABLE seen AS SELECT ("+value+")::text AS v"))).To(Equal(2))
			Expect(read[string](ctx, admins, "SELECT v FROM seen")).To(Equal(want))
			Expect(read[string](ctx, owner, "SHOW "+name)).To(Equal(before), "the setting wasn't given back")
		},
			Entry("a backslash", "standard_conforming_strings", "off", `'a\tb'`, `a\tb`),
			Entry("a comparison with NULL", "transform_null_equals", "on", "(NULL = NULL) IS NULL", "true"),
			Entry("a NULL in an array", "array_nulls", "off", "('{NULL}'::text[])[1] IS NULL", "true"),
			Entry("a date as a text", "DateStyle", "German", "date '2026-02-03'", "2026-02-03"),
			Entry("an interval", "IntervalStyle", "sql_standard", "extract(epoch FROM interval '-1 2:00')", "-79200.000000"),
			Entry("a time without a zone", "TimeZone", "Asia/Tokyo", "extract(epoch FROM timestamptz '2026-01-01 00:00')", "1767225600.000000"),
			Entry("a time in summer without a zone", "TimeZone", "Asia/Tokyo", "extract(epoch FROM timestamptz '2026-07-01 00:00')", "1782864000.000000"),
			Entry("an interval as a text", "IntervalStyle", "sql_standard", "interval '1 day -2 hours'", "1 day -02:00:00"),
			Entry("another zone's short name", "timezone_abbreviations", "Australia", "extract(epoch FROM timestamptz '2026-01-01 00:00 EST')", "1767243600.000000"),
			Entry("a zone's short name", "timezone_abbreviations", "India", "extract(epoch FROM timestamptz '2026-01-01 00:00 IST')", "1767218400.000000"),
			Entry("a piece of XML", "xmloption", "document", "'a'::xml", "a"),
			Entry("bytes as a text", "bytea_output", "escape", `'\x61'::bytea`, `\x61`),
			Entry("a fraction as a text", "extra_float_digits", "0", "1::float8 / 3", "0.3333333333333333"),
			Entry("stems of words", "default_text_search_config", "pg_catalog.english", "to_tsvector('cats')", "'cats':1"),
			Entry("a name with quotes", "quote_all_identifiers", "on", "quote_ident('a')", "a"),
			Entry("bytes in XML", "xmlbinary", "hex", `xmlelement(name a, '\x61'::bytea)`, "<a>YQ==</a>"),
			// Only C and POSIX are on every server, and they give the same texts, so
			// these compare the setting.
			Entry("the sign of a currency", "lc_monetary", "POSIX", "current_setting('lc_monetary')", "C"),
			Entry("the sign of a fraction", "lc_numeric", "POSIX", "current_setting('lc_numeric')", "C"),
			Entry("the name of a month", "lc_time", "POSIX", "current_setting('lc_time')", "C"),
		)

		It("has exactly these settings in every file, whatever the login and the file before it have set", func() {
			all := []string{
				"DateStyle = ISO, YMD",
				"IntervalStyle = postgres",
				"TimeZone = UTC",
				"array_nulls = on",
				"bytea_output = hex",
				"client_encoding = UTF8",
				"default_text_search_config = pg_catalog.simple",
				"extra_float_digits = 1",
				"gin_fuzzy_search_limit = 0",
				"lc_monetary = C",
				"lc_numeric = C",
				"lc_time = C",
				"quote_all_identifiers = off",
				"search_path = public, pg_temp",
				"standard_conforming_strings = on",
				"synchronous_commit = on",
				"timezone_abbreviations = Default",
				"transform_null_equals = off",
				"xmlbinary = base64",
				"xmloption = content",
			}
			// Another value for each of them.
			const other = `
				SET DateStyle = 'German'; SET IntervalStyle = 'sql_standard'; SET TimeZone = 'Asia/Tokyo'; SET array_nulls = off;
				SET bytea_output = 'escape'; SET client_encoding = 'LATIN1'; SET default_text_search_config = 'pg_catalog.english';
				SET extra_float_digits = 0; SET gin_fuzzy_search_limit = 10; SET lc_monetary = 'POSIX'; SET lc_numeric = 'POSIX';
				SET lc_time = 'POSIX'; SET quote_all_identifiers = on; SET search_path = 'pg_catalog'; SET standard_conforming_strings = off;
				SET synchronous_commit = off; SET timezone_abbreviations = 'India'; SET transform_null_equals = on; SET xmlbinary = 'hex';
				SET xmloption = 'document';`
			names := strings.Join(settingNames(all), "', '")
			see := "SELECT name || ' = ' || setting AS v FROM pg_settings WHERE name IN ('" + names + "')"
			run(ctx, owner, other)
			Expect(apply(ctx, owner, with(
				"CREATE TABLE first AS "+see+";"+other,
				"CREATE TABLE second AS "+see,
			))).To(Equal(3))
			Expect(list(ctx, admins, `SELECT v FROM first ORDER BY v COLLATE "C"`)).To(Equal(all))
			Expect(list(ctx, admins, `SELECT v FROM second ORDER BY v COLLATE "C"`)).To(Equal(all))
		})

		It("leaves the login's own limits, and its choices of storage and plan, as they are in every file", func() {
			own := []string{
				"default_tablespace = pg_default",
				"default_toast_compression = lz4",
				"enable_seqscan = off",
				"exit_on_error = on",
				"idle_in_transaction_session_timeout = 3600001",
				"idle_session_timeout = 3600002",
				"lock_timeout = 3600003",
				"statement_timeout = 3600004",
				"transaction_timeout = 3600005",
			}
			for _, s := range own {
				run(ctx, owner, "SET "+s)
			}
			see := "SELECT name || ' = ' || setting AS v FROM pg_settings WHERE name IN ('" + strings.Join(settingNames(own), "', '") + "')"
			Expect(apply(ctx, owner, with("CREATE TABLE first AS "+see, "CREATE TABLE second AS "+see))).To(Equal(3))
			Expect(list(ctx, admins, `SELECT v FROM first ORDER BY v COLLATE "C"`)).To(Equal(own))
			Expect(list(ctx, admins, `SELECT v FROM second ORDER BY v COLLATE "C"`)).To(Equal(own))
		})

		DescribeTable("gives the next file the role and the listed settings again, after:", func(before, file, get, want string) {
			Expect(apply(ctx, owner, with(before, file))).To(Equal(3))
			Expect(read[string](ctx, admins, get)).To(Equal(want))
		},
			Entry("a setting of the transaction", "SET LOCAL TimeZone = 'Asia/Tokyo'",
				"CREATE TABLE seen AS SELECT extract(epoch FROM timestamptz '2026-01-01 00:00')::text AS v", "SELECT v FROM seen", "1767225600.000000"),
			Entry("a setting of the session", "SET standard_conforming_strings = off",
				`CREATE TABLE seen AS SELECT 'a\tb'::text AS v`, "SELECT v FROM seen", `a\tb`),
			Entry("another role", "GRANT CREATE ON SCHEMA public TO PUBLIC; RESET ROLE",
				"CREATE TABLE seen (v INT)", "SELECT tableowner::text FROM pg_tables WHERE tablename = 'seen'", "ledger_owner"),
			Entry("a temporary table with the name of a real one", "CREATE TEMP TABLE cell_counters (LIKE cell_counters)",
				"INSERT INTO cell_counters VALUES ('x', 1)", "SELECT count(*)::text FROM cell_counters", "1"),
		)

		It("records the last file, whatever that file has set", func() {
			Expect(apply(ctx, owner, with("SET LOCAL search_path = ''"))).To(Equal(2))
			Expect(read[int](ctx, admins, "SELECT count(*) FROM schema_migrations")).To(Equal(2))
		})

		It("waits for the disk and is the owner at the commit, whatever the last file has set", func() {
			// A deferred trigger runs during the commit, and sees the values there.
			Expect(apply(ctx, owner, with(`
				CREATE TABLE seen (v TEXT);
				CREATE TABLE fires (v INT);
				CREATE FUNCTION see() RETURNS trigger LANGUAGE plpgsql AS
					$$ BEGIN INSERT INTO public.seen VALUES (current_setting('synchronous_commit') || ' ' || current_setting('role')); RETURN NULL; END $$;
				CREATE CONSTRAINT TRIGGER at_commit AFTER INSERT ON fires DEFERRABLE INITIALLY DEFERRED
					FOR EACH ROW EXECUTE FUNCTION see();
				INSERT INTO fires VALUES (1);
				SET LOCAL synchronous_commit = off;
				RESET ROLE`))).To(Equal(2))
			Expect(list(ctx, admins, "SELECT v FROM seen")).To(Equal([]string{"on ledger_owner"}))
		})

		It("finds every row in a search, whatever the login's own limit is", func() {
			run(ctx, owner, "SET gin_fuzzy_search_limit = 10")
			Expect(apply(ctx, owner, with(`
				CREATE TABLE words AS SELECT to_tsvector('simple', 'cat') AS v FROM generate_series(1, 50000);
				CREATE INDEX words_v ON words USING gin (v);
				SET LOCAL enable_seqscan = off;
				CREATE TABLE seen AS SELECT count(*) AS n FROM words WHERE v @@ 'cat'::tsquery`))).To(Equal(2))
			Expect(read[int](ctx, admins, "SELECT n FROM seen")).To(Equal(50000))
		})

		It("refuses a date that could be two days", func() {
			run(ctx, owner, "SET DateStyle = 'ISO, DMY'")
			_, err := apply(ctx, owner, with("CREATE TABLE seen AS SELECT date '02/03/2026' AS v"))
			Expect(code(err)).To(Equal("22008"))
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
