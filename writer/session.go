package writer

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/aetomala/active-active-ledger/schema"
)

// ===== Connection =====

// sessionSettings returns the settings of every connection of the writer, from the
// table in docs/design/ledger.md §5.5. They are sent when the connection opens, so
// they win over the values of the login, the database and the server.
func sessionSettings() map[string]string {
	return map[string]string{
		"role":                                "ledger_writer", // A login with more rights could change entries
		"synchronous_commit":                  "on",            // A crash could take back a confirmed posting
		"client_encoding":                     "UTF8",          // Other text would be stored than was hashed
		"search_path":                         "public",
		"TimeZone":                            "UTC",
		"statement_timeout":                   "500ms",
		"idle_in_transaction_session_timeout": "2s",
		"lock_timeout":                        "0",
		"transaction_timeout":                 "0",
		"idle_session_timeout":                "0",
		"enable_seqscan":                      "off", // A new cell has no statistics yet
	}
}

// keptStatements is how many prepared statements a connection keeps. The writer has
// fewer. Without any the query mode of connect doesn't work.
const keptStatements = 64

// errSecondDial is what the driver gets when it dials again for a connection.
var errSecondDial = errors.New("one connection for each set of settings")

// errConnect marks an error of a connection that couldn't be made.
var errConnect = errors.New("connect")

// connect returns a new connection with the settings of the writer. Returns the
// wrapped error if it can't be made before ctx ends, and ErrReplication if
// session_replication_role isn't origin.
func connect(ctx context.Context, base *pgx.ConnConfig) (*pgx.Conn, error) {
	// ===== STEP 1: Prepare the Settings =====
	cfg := base.Copy()
	name := cfg.RuntimeParams["application_name"]
	cfg.RuntimeParams = sessionSettings()
	if name != "" {
		cfg.RuntimeParams["application_name"] = name
	}
	cfg.DefaultQueryExecMode = pgx.QueryExecModeCacheStatement // Two of the others can't send the lists of a batch
	cfg.StatementCacheCapacity = keptStatements
	cfg.AfterConnect = nil // It could change the settings after they were sent
	cfg.DialFunc = once(cfg.DialFunc)

	// ===== STEP 2: Connect =====
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errConnect, err)
	}

	// ===== STEP 3: Check What the Writer May Not Set =====
	var replication string
	if err := conn.QueryRow(ctx, "SELECT current_setting('session_replication_role')").Scan(&replication); err != nil {
		_ = conn.Close(ctx)
		return nil, fmt.Errorf("read session_replication_role: %w", err)
	}
	if replication != "origin" {
		_ = conn.Close(ctx)
		return nil, fmt.Errorf("%w: %s", ErrReplication, replication)
	}
	return conn, nil
}

// once returns a dial function that connects one time. When a commit takes too
// long, the driver would dial again to cancel it. That would end the wait for the
// copy, and show a row that no other copy has.
func once(dial pgconn.DialFunc) pgconn.DialFunc {
	var connected atomic.Bool
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if connected.Load() {
			return nil, errSecondDial
		}
		c, err := dial(ctx, network, addr)
		if err == nil {
			connected.Store(true)
		}
		return c, err
	}
}

// ===== Fence =====

// raised is what a new writer reads after it has raised the epoch, and what it reads
// again after a commit returned an error. It is suitable for one start, and for one
// such look at the cell. Its maps are shared by copies, so it isn't safe for concurrent
// use while the writer runs.
type raised struct {
	epoch    int64            // The writer's own epoch
	buckets  map[int]bool     // The buckets that the cell holds
	counters map[string]int64 // The last number under each name of cell_counters
	head     [32]byte         // The hash of the last entry. Zeros if there is none.
}

// raise raises the epoch of the cell and reads what the writer keeps in memory, in
// one transaction. If something is wrong it rolls back, so the epoch stays and a
// writer that is running goes on, unless a batch that waited for this transaction
// was its third failure in a row, or unless it was finding out what became of a
// commit and waited for this transaction until its time was over. It waits for the
// open batch of that writer.
// Returns ErrNoCell if the database has no fence for the cell, the errors of
// schema.CheckNewest if the schema isn't the one that this program knows,
// ErrHistory if the last entry doesn't have the number of the counter, and the
// wrapped error if a statement fails or limit has passed.
func raise(ctx context.Context, conn *pgx.Conn, cell int, location string, limit time.Duration) (raised, error) {
	// ===== STEP 1: Begin =====
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	tx, err := begin(ctx, conn)
	if err != nil {
		return raised{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := limitStatements(ctx, tx, limit); err != nil {
		return raised{}, err
	}

	// ===== STEP 2: Raise the Epoch =====
	var r raised
	err = tx.QueryRow(ctx, "UPDATE cell_fence SET epoch = epoch + 1 WHERE cell_id = $1 RETURNING epoch", strconv.Itoa(cell)).Scan(&r.epoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return raised{}, fmt.Errorf("%w: %d", ErrNoCell, cell)
	}
	if err != nil {
		return raised{}, fmt.Errorf("raise the epoch: %w", err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO cell_owners (epoch, location) VALUES ($1, $2)", r.epoch, location); err != nil {
		return raised{}, fmt.Errorf("record the owner: %w", err)
	}

	// ===== STEP 3: Check the Schema =====
	if err := schema.CheckNewest(ctx, tx); err != nil {
		return raised{}, err
	}

	// ===== STEP 4: Read the Cell =====
	if err := r.read(ctx, tx); err != nil {
		return raised{}, err
	}

	// ===== STEP 5: Commit =====
	if err := tx.Commit(ctx); err != nil {
		return raised{}, fmt.Errorf("commit the new epoch: %w", err)
	}
	return r, nil
}

// read fills the buckets, the counters and the hash of the last entry. Returns
// ErrHistory if the last entry doesn't have the number of the counter seq, and the
// wrapped error if a query fails.
func (r *raised) read(ctx context.Context, tx pgx.Tx) error {
	// ===== STEP 1: Read the Buckets =====
	r.buckets, r.counters = map[int]bool{}, map[string]int64{}
	var bucket int
	rows, _ := tx.Query(ctx, "SELECT bucket FROM cell_buckets") // An error comes out of ForEachRow
	if _, err := pgx.ForEachRow(rows, []any{&bucket}, func() error { r.buckets[bucket] = true; return nil }); err != nil {
		return fmt.Errorf("read the buckets: %w", err)
	}

	// ===== STEP 2: Read the Counters =====
	var name string
	var last int64
	rows, _ = tx.Query(ctx, "SELECT name, last FROM cell_counters")
	if _, err := pgx.ForEachRow(rows, []any{&name, &last}, func() error { r.counters[name] = last; return nil }); err != nil {
		return fmt.Errorf("read the counters: %w", err)
	}

	// ===== STEP 3: Read the Last Entry =====
	var seq int64
	var hash []byte
	err := tx.QueryRow(ctx, "SELECT seq, hash FROM entries ORDER BY seq DESC LIMIT 1").Scan(&seq, &hash)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("read the last entry: %w", err)
	}
	if seq != r.counters[counterSeq] {
		return fmt.Errorf("%w: the last entry is %d, and the counter is %d", ErrHistory, seq, r.counters[counterSeq])
	}
	copy(r.head[:], hash)
	return nil
}

// begin starts a transaction that can write, whatever the login's own isolation
// level is.
func begin(ctx context.Context, conn *pgx.Conn) (pgx.Tx, error) {
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadWrite})
	if err != nil {
		return nil, fmt.Errorf("begin: %w", err)
	}
	return tx, nil
}

// limitStatements gives each later statement of tx the time d in place of the one
// that the connection has. It is for a transaction that waits for another one's lock.
// Less than a millisecond counts as one, because zero would mean no limit.
func limitStatements(ctx context.Context, tx pgx.Tx, d time.Duration) error {
	ms := strconv.FormatInt(max(1, d.Milliseconds()), 10)
	if _, err := tx.Exec(ctx, "SELECT set_config('statement_timeout', $1, true)", ms); err != nil {
		return fmt.Errorf("set the limit of a statement: %w", err)
	}
	return nil
}

// ===== Errors =====

// passes says if err can go away by itself: a timeout, a full disk or a lost
// connection. Every other error means that the writer doesn't know the state of
// the cell. closed says if the driver has given the connection up.
func passes(err error, closed bool) bool {
	// ===== STEP 1: No New Connection =====
	if errors.Is(err, errConnect) {
		return true
	}

	// ===== STEP 2: An Error of PostgreSQL =====
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		switch pg.Code {
		case "57014", // A statement took too long, or somebody cancelled it
			"25P03",                   // The transaction was idle for too long
			"53100",                   // The disk is full
			"57P01", "57P02", "57P03": // PostgreSQL stops, has crashed or starts
			return true
		}
		return strings.HasPrefix(pg.Code, "08") // The connection
	}

	// ===== STEP 3: An Error of the Connection =====
	return closed || errors.Is(err, context.DeadlineExceeded)
}

// onFloor says if err is the refusal of the constraint balance_floor.
func onFloor(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "23514" && pg.ConstraintName == "balance_floor"
}
