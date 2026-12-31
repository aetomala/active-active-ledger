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

// embeddedFiles returns the files of this version of the program, as load does,
// with the errors of load.
func embeddedFiles() ([]file, error) {
	fsys, err := fs.Sub(embedded, "sql")
	if err != nil {
		return nil, fmt.Errorf("open the schema files: %w", err)
	}
	return load(fsys)
}

// ===== Settings =====

// setting is one of PostgreSQL's settings, with the value that a transaction of
// this package has. It is suitable for settings, which begin applies. It is a
// plain value without shared state, so copies are safe for concurrent use.
type setting struct {
	name  string // As in pg_settings
	value string // As set_config takes it
}

// settings are settings that could give two cells different data from one file. A
// login, a database and a server can each have their own value, and the hash of
// the file would still match. Each comment says what another value could do.
//
// The list isn't complete, and can't be. So a file must not depend on any other
// setting, for example lc_messages, on the order of rows without ORDER BY, or on
// what a file before it leaves in the session, such as a temporary table.
var settings = []setting{
	// ===== Where, and How Safely =====
	{"search_path", "public, pg_temp"}, // A table would be created in another schema, or a temporary one found first
	{"synchronous_commit", "on"},       // A crash could take back what was reported as done

	// ===== How a File Is Read =====
	{"client_encoding", "UTF8"},           // é would be stored as other letters
	{"standard_conforming_strings", "on"}, // '\t' would be a tab
	{"transform_null_equals", "off"},      // NULL = NULL would be true
	{"array_nulls", "on"},                 // '{NULL}' would hold a text
	{"DateStyle", "ISO, YMD"},             // 02/03/2026 would be a day in February or in March. Here it is an error.
	{"IntervalStyle", "postgres"},         // '-1 2:00' would be another time
	{"TimeZone", "UTC"},                   // A time without a zone would be another moment
	{"timezone_abbreviations", "Default"}, // IST would be another zone
	{"gin_fuzzy_search_limit", "0"},       // A search could miss rows that are there
	{"xmloption", "content"},              // A text that isn't a whole document would be an error

	// ===== How a Value Becomes a Text =====
	{"bytea_output", "hex"},                             // '\x61' would be a
	{"extra_float_digits", "1"},                         // A fraction would have fewer digits
	{"lc_monetary", "C"},                                // An amount would have another currency sign
	{"lc_numeric", "C"},                                 // A number would have another decimal sign
	{"lc_time", "C"},                                    // A month would have another name
	{"quote_all_identifiers", "off"},                    // A name would have quotes, also in the value of the next setting
	{"default_text_search_config", "pg_catalog.simple"}, // Words would be cut to other stems
	{"xmlbinary", "base64"},                             // Bytes in XML would look different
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

	// ===== Session =====
	replication string // As session_replication_role. Foreign keys are off with replica.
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
       EXISTS (SELECT 1 FROM pg_auth_members m WHERE m.member = w.oid),
       current_setting('session_replication_role')
FROM pg_database d
LEFT JOIN pg_roles o ON o.rolname = 'ledger_owner'
LEFT JOIN pg_roles w ON w.rolname = 'ledger_writer'
WHERE d.datname = current_database()`).
		Scan(&s.version, &s.encoding, &s.provider, &s.locale,
			&s.owner.exists, &s.owner.login, &s.owner.superuser,
			&s.writer.exists, &s.writer.login, &s.writer.superuser, &s.member, &s.replication)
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
//   - session_replication_role isn't origin — with replica, foreign keys are off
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
	case s.replication != "origin":
		return fmt.Errorf("%w: session_replication_role %s, need origin", ErrServer, s.replication)
	}
	return nil
}

// CheckNewest compares the database of tx with the files of this version of the
// program, and writes nothing. It is suitable for a program that relies on the
// schema, such as a writer that starts: ledger_writer may read what it needs. The
// search path of tx must contain the schema public. Returns ErrOutdated if files
// are missing in the database, ErrUnknownVersion if it has a version that isn't
// among the files, ErrChanged if an applied file is different now, and the wrapped
// error if a query fails or the context ends. It is safe for concurrent use with a
// transaction for each call.
func CheckNewest(ctx context.Context, tx pgx.Tx) error {
	// ===== STEP 1: Load the Files =====
	files, err := embeddedFiles()
	if err != nil {
		return err
	}

	// ===== STEP 2: Compare =====
	done, err := applied(ctx, tx, files)
	if err != nil {
		return err
	}
	if done < len(files) {
		return fmt.Errorf("%w: %d of %d files", ErrOutdated, done, len(files))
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
// Returns ErrServer if the server, the database, a role or
// session_replication_role isn't what the ledger needs, ErrChanged if an
// applied file is different now, ErrUnknownVersion if the database has a
// version that isn't among the files, and ErrFiles if a file has a wrong name,
// commits, or succeeds after it ended the transaction. If a file commits and
// then fails, the error wraps PostgreSQL's too. Any other error comes from
// PostgreSQL or the connection, and is wrapped with the step that failed. If
// Apply can't check what a file did, for example because the connection or the
// context ends first, a commit in that file can go unseen. The count is 0 with
// every error.
//
// After an error from the commit the outcome is unknown. Call Apply again
// then. It is idempotent — it compares first, applies only what is missing,
// and returns 0 if nothing is. What a file sets or creates for the whole
// session, and not only for the transaction, stays on conn afterwards. Apply
// logs nothing, so the caller logs the error. It is safe for concurrent use
// with a connection for each call. One connection must not be shared.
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

	// ===== STEP 3: Begin as the Owner =====
	tx, err := begin(ctx, conn)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// ===== STEP 4: Compare the Files =====
	done, err := applied(ctx, tx, files)
	if err != nil {
		return 0, err
	}
	todo := files[done:]
	if len(todo) == 0 {
		return 0, nil
	}

	// ===== STEP 5: Raise the Epoch =====
	if done > 0 {
		// Zero rows mean that the cell isn't set up yet. No writer can have
		// started without the row, so there is none to stop.
		if _, err := tx.Exec(ctx, "UPDATE cell_fence SET epoch = epoch + 1"); err != nil {
			return 0, fmt.Errorf("raise the epoch: %w", err)
		}
	}

	// ===== STEP 6: Apply and Record =====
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
		// A new cell gets all files in one transaction, an older one only the new.
		// Another role or another value of settings must not reach the next file, or
		// the two would differ. The last file needs it too, for its own row below and
		// for the commit.
		if err := prepare(ctx, tx); err != nil {
			return 0, fmt.Errorf("after %s: %w", f.name, err)
		}
		if _, err := tx.Exec(ctx, "INSERT INTO schema_migrations (version, name, sha256) VALUES ($1, $2, $3)",
			f.version, f.name, f.sum[:]); err != nil {
			return 0, fmt.Errorf("record %s: %w", f.name, err)
		}
	}

	// ===== STEP 7: Commit =====
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit the schema, outcome unknown: %w", err)
	}
	return len(todo), nil
}

// begin starts a transaction on conn that can change the schema or a cell's
// first rows, and returns it. It holds the schema lock, acts as ledger_owner in
// the schema public, and has the values of settings instead of the login's own.
// All of that ends with the transaction. Waits for another program that holds
// the lock. Returns ErrServer if the server, the database, a role or
// session_replication_role isn't what the ledger needs, and the wrapped error if
// a statement fails or the context ends. After an error no transaction is open.
func begin(ctx context.Context, conn *pgx.Conn) (_ pgx.Tx, err error) {
	// ===== STEP 1: Begin =====
	// A login can have an isolation level of its own. With a stricter one, the
	// transaction wouldn't see what was committed while it waited.
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin: %w", err)
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback(ctx)
		}
	}()

	// ===== STEP 2: Take the Lock =====
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", int64(lockKey)); err != nil {
		return nil, fmt.Errorf("take the schema lock: %w", err)
	}

	// ===== STEP 3: Check the Server =====
	s, err := readServer(ctx, tx)
	if err != nil {
		return nil, err
	}
	if err := s.check(); err != nil {
		return nil, err
	}

	// ===== STEP 4: Replace the Login's Role and Settings =====
	if err := prepare(ctx, tx); err != nil {
		return nil, err
	}
	return tx, nil
}

// prepare gives tx the role ledger_owner and the values of settings, until it
// ends. A transaction needs it at its start, and again after each file, which can
// have changed them. Returns the wrapped error if a statement fails or the
// context ends.
func prepare(ctx context.Context, tx pgx.Tx) error {
	// ===== STEP 1: Become the Owner =====
	// The tables must belong to the role, not to the login.
	if _, err := tx.Exec(ctx, "SET LOCAL ROLE ledger_owner"); err != nil {
		return fmt.Errorf("become ledger_owner: %w", err)
	}

	// ===== STEP 2: Replace the Settings =====
	for _, s := range settings {
		if _, err := tx.Exec(ctx, "SELECT set_config($1, $2, true)", s.name, s.value); err != nil {
			return fmt.Errorf("set %s: %w", s.name, err)
		}
	}
	return nil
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
