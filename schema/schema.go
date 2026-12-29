package schema

import (
	"context"
	"crypto/sha256"
	"embed"
	"fmt"
	"io/fs"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5"
)

// ===== Limits =====

const (
	// lockKey makes sure that one program applies the schema at a time. Every
	// version of the program must use the same number.
	lockKey = 119182731994482

	minServer = 170012 // 17.12, included
	maxServer = 180000 // 18.0, excluded
)

// ===== Files =====

// embedded holds the SQL files of this version of the program.
//
//go:embed sql/*.sql
var embedded embed.FS

// fileName is the form of a file's name: four digits, then lowercase words.
var fileName = regexp.MustCompile(`^[0-9]{4}_[a-z0-9_]+\.sql$`)

// file is one numbered SQL file — as load read it, or as applied found it in the
// database, then without its contents. It is suitable for comparing the two and
// for running what load read. It is never changed after load or applied returns,
// so it is safe for concurrent use.
type file struct {
	// ===== Identity =====
	version int    // The number in the name. The first is 1.
	name    string // The name without .sql

	// ===== Contents =====
	sql string            // The whole file, run at once
	sum [sha256.Size]byte // The hash of its bytes, stored with the version
}

// load returns the SQL files of fsys in the order of their numbers, which start
// at 1 and have no gaps. Returns ErrFiles if a name has another form or isn't
// the next number, and the wrapped error if a file can't be read.
func load(fsys fs.FS) ([]file, error) {
	// ===== STEP 1: List the Files =====
	names, err := fs.Glob(fsys, "*.sql")
	if err != nil {
		return nil, fmt.Errorf("list the schema files: %w", err)
	}

	// ===== STEP 2: Check Each Name and Read =====
	files := make([]file, 0, len(names))
	for i, name := range names {
		if !fileName.MatchString(name) || name[:4] != fmt.Sprintf("%04d", i+1) {
			return nil, fmt.Errorf("%w: %s should be number %04d", ErrFiles, name, i+1)
		}
		b, err := fs.ReadFile(fsys, name)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", name, err)
		}
		files = append(files, file{i + 1, strings.TrimSuffix(name, ".sql"), string(b), sha256.Sum256(b)})
	}
	return files, nil
}

// ===== Server =====

// role is what the server says about one of the two roles. It is suitable for
// server only, which checks it. It is a plain value without shared state, so
// copies are safe for concurrent use.
type role struct {
	exists    bool // The server has the role
	login     bool // It can log in
	superuser bool // No right stops it
}

// server is what one PostgreSQL server and one database say about themselves.
// It is suitable for deciding whether the database can hold a cell, before
// anything is written. It is a plain value without shared state, so copies are
// safe for concurrent use.
type server struct {
	// ===== Database =====
	version  int    // As server_version_num: 170012 is 17.12
	encoding string // Of the database, such as UTF8
	provider string // Of the locale: b is PostgreSQL's own, c the operating system's
	locale   string // Such as C.UTF-8. Empty when the provider is c.

	// ===== Roles =====
	owner  role // ledger_owner
	writer role // ledger_writer
	member bool // ledger_writer is a member of another role, so it has that role's rights too
}

// readServer returns what the server and the database of tx say about
// themselves. It doesn't judge the values — check does. A missing role isn't an
// error here. Returns the wrapped error if the query fails or the context ends.
func readServer(ctx context.Context, tx pgx.Tx) (server, error) {
	var s server
	err := tx.QueryRow(ctx, `
SELECT current_setting('server_version_num')::int, pg_encoding_to_char(d.encoding),
       d.datlocprovider::text, coalesce(d.datlocale, ''),
       o.oid IS NOT NULL, coalesce(o.rolcanlogin, false), coalesce(o.rolsuper, false),
       w.oid IS NOT NULL, coalesce(w.rolcanlogin, false), coalesce(w.rolsuper, false),
       EXISTS (SELECT 1 FROM pg_auth_members m WHERE m.member = w.oid)
FROM pg_database d
LEFT JOIN pg_roles o ON o.rolname = 'ledger_owner'
LEFT JOIN pg_roles w ON w.rolname = 'ledger_writer'
WHERE d.datname = current_database()`).
		Scan(&s.version, &s.encoding, &s.provider, &s.locale,
			&s.owner.exists, &s.owner.login, &s.owner.superuser,
			&s.writer.exists, &s.writer.login, &s.writer.superuser, &s.member)
	if err != nil {
		return server{}, fmt.Errorf("read the server's settings: %w", err)
	}
	return s, nil
}

// check decides whether s can hold a cell. Returns ErrServer, with the first
// value that is wrong, in these cases:
//   - the version is older than 17.12, or 18.0 or newer
//   - the encoding isn't UTF8, or the locale isn't PostgreSQL's own C.UTF-8
//   - ledger_owner or ledger_writer is missing, can log in or is a superuser
//   - ledger_writer is a member of another role
func (s server) check() error {
	switch {
	case s.version < minServer || s.version >= maxServer:
		return fmt.Errorf("%w: version %d, need 17.12 or a later 17", ErrServer, s.version)
	case s.encoding != "UTF8":
		return fmt.Errorf("%w: encoding %s, need UTF8", ErrServer, s.encoding)
	case s.provider != "b" || s.locale != "C.UTF-8":
		return fmt.Errorf("%w: locale %q of provider %q, need the built-in C.UTF-8", ErrServer, s.locale, s.provider)
	case !s.owner.exists || !s.writer.exists:
		return fmt.Errorf("%w: the roles ledger_owner and ledger_writer must both exist", ErrServer)
	case s.owner.login || s.writer.login:
		return fmt.Errorf("%w: ledger_owner and ledger_writer must not be able to log in", ErrServer)
	case s.owner.superuser || s.writer.superuser:
		return fmt.Errorf("%w: ledger_owner and ledger_writer must not be superusers", ErrServer)
	case s.member:
		return fmt.Errorf("%w: ledger_writer must not be a member of another role", ErrServer)
	}
	return nil
}

// ===== Apply =====

// Apply brings the database of conn to the newest schema, in one transaction,
// and returns how many files it applied. The login of conn must be a member of
// ledger_owner. Upgrading a cell stops its writer.
//
// Apply waits for another program that applies the schema, and for the writer's
// open batch. Returns the context error if the context is cancelled before the
// start, and an error that wraps it if the context ends during the wait.
//
// Returns ErrServer if the server, the database or a role isn't what the ledger
// needs, ErrChanged if an applied file is different now, ErrUnknownVersion if
// the database has a version that isn't among the files, and ErrFiles if a file
// has a wrong name, commits, or succeeds after it ended the transaction. If a
// file commits and then fails, the error wraps PostgreSQL's too. Any other error
// comes from PostgreSQL or the connection, and is wrapped with the step that
// failed. If Apply can't check what a file did, for example because the
// connection or the context ends first, a commit in that file can go unseen. The
// count is 0 with every error.
//
// After an error from the commit the outcome is unknown. Call Apply again then.
// It is idempotent — it compares first, applies only what is missing, and
// returns 0 if nothing is. Apply logs nothing, so the caller logs the error.
// It is safe for concurrent use with a connection for each call. One connection
// must not be shared.
func Apply(ctx context.Context, conn *pgx.Conn) (int, error) {
	fsys, err := fs.Sub(embedded, "sql")
	if err != nil {
		return 0, fmt.Errorf("open the schema files: %w", err)
	}
	return apply(ctx, conn, fsys)
}

// apply is Apply for the files of fsys. The files are checked before conn is
// used. It has the errors, the return values and the guarantees of Apply.
func apply(ctx context.Context, conn *pgx.Conn, fsys fs.FS) (int, error) {
	// ===== STEP 1: Check the Context =====
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	default:
	}

	// ===== STEP 2: Load the Files =====
	files, err := load(fsys)
	if err != nil {
		return 0, err
	}

	// ===== STEP 3: Begin =====
	// A login can have an isolation level of its own. With a stricter one, the
	// files wouldn't see what was committed while this transaction waited.
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return 0, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// ===== STEP 4: Take the Lock =====
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", int64(lockKey)); err != nil {
		return 0, fmt.Errorf("take the schema lock: %w", err)
	}

	// ===== STEP 5: Check the Server =====
	s, err := readServer(ctx, tx)
	if err != nil {
		return 0, err
	}
	if err := s.check(); err != nil {
		return 0, err
	}

	// ===== STEP 6: Become the Owner =====
	// The tables must belong to the role, not to the login.
	if _, err := tx.Exec(ctx, "SET LOCAL ROLE ledger_owner"); err != nil {
		return 0, fmt.Errorf("become ledger_owner: %w", err)
	}
	// A login can have a search path of its own.
	if _, err := tx.Exec(ctx, "SET LOCAL search_path = public"); err != nil {
		return 0, fmt.Errorf("set the search path: %w", err)
	}
	// A login can have its commits confirmed before they are on disk. A crash
	// could then take back an upgrade that was reported as done.
	if _, err := tx.Exec(ctx, "SET LOCAL synchronous_commit = on"); err != nil {
		return 0, fmt.Errorf("make the commit wait for the disk: %w", err)
	}

	// ===== STEP 7: Compare the Files =====
	done, err := applied(ctx, tx, files)
	if err != nil {
		return 0, err
	}
	todo := files[done:]
	if len(todo) == 0 {
		return 0, nil
	}

	// ===== STEP 8: Raise the Epoch =====
	if done > 0 {
		// Zero rows mean that the cell isn't set up yet. No writer can have
		// started without the row, so there is none to stop.
		if _, err := tx.Exec(ctx, "UPDATE cell_fence SET epoch = epoch + 1"); err != nil {
			return 0, fmt.Errorf("raise the epoch: %w", err)
		}
	}

	// ===== STEP 9: Apply and Record =====
	var before, after string
	if err := tx.QueryRow(ctx, "SELECT pg_current_xact_id()::text").Scan(&before); err != nil {
		return 0, fmt.Errorf("read the transaction ID: %w", err)
	}
	for _, f := range todo {
		// The simple protocol runs a whole file at once.
		results, err := tx.Conn().PgConn().Exec(ctx, f.sql).ReadAll()
		if err != nil {
			// The rollback can't undo what the file committed before it failed.
			for _, r := range results {
				if r.CommandTag.String() == "COMMIT" {
					return 0, fmt.Errorf("%w: %s committed and then failed: %w", ErrFiles, f.name, err)
				}
			}
			return 0, fmt.Errorf("apply %s: %w", f.name, err)
		}
		// A file can end the transaction and open another. Only the ID shows it.
		if err := tx.QueryRow(ctx, "SELECT pg_current_xact_id()::text").Scan(&after); err != nil {
			return 0, fmt.Errorf("read the transaction ID after %s: %w", f.name, err)
		}
		if after != before {
			return 0, fmt.Errorf("%w: %s ended the transaction", ErrFiles, f.name)
		}
		if _, err := tx.Exec(ctx, "INSERT INTO schema_migrations (version, name, sha256) VALUES ($1, $2, $3)",
			f.version, f.name, f.sum[:]); err != nil {
			return 0, fmt.Errorf("record %s: %w", f.name, err)
		}
	}

	// ===== STEP 10: Commit =====
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit the schema, outcome unknown: %w", err)
	}
	return len(todo), nil
}

// applied compares the database of tx with files, and returns how many of them
// it has. A database without the table schema_migrations has none. Returns
// ErrUnknownVersion if the database has a version that isn't among files or a
// gap, ErrChanged if a name or a hash is different, and the wrapped error if a
// query fails or the context ends.
func applied(ctx context.Context, tx pgx.Tx, files []file) (int, error) {
	// ===== STEP 1: Look for the Table =====
	var exists bool
	if err := tx.QueryRow(ctx, "SELECT to_regclass('schema_migrations') IS NOT NULL").Scan(&exists); err != nil {
		return 0, fmt.Errorf("look for schema_migrations: %w", err)
	}
	if !exists {
		return 0, nil
	}

	// ===== STEP 2: Read the Rows =====
	// An error of the query comes out of CollectRows.
	rows, _ := tx.Query(ctx, "SELECT version, name, sha256 FROM schema_migrations ORDER BY version")
	stored, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (file, error) {
		var f file
		var sum []byte
		err := row.Scan(&f.version, &f.name, &sum)
		copy(f.sum[:], sum)
		return f, err
	})
	if err != nil {
		return 0, fmt.Errorf("read schema_migrations: %w", err)
	}

	// ===== STEP 3: Compare =====
	for i, f := range stored {
		if f.version != i+1 || i >= len(files) {
			return 0, fmt.Errorf("%w: %d", ErrUnknownVersion, f.version)
		}
		if f.name != files[i].name || f.sum != files[i].sum {
			return 0, fmt.Errorf("%w: %s", ErrChanged, f.name)
		}
	}
	return len(stored), nil
}
