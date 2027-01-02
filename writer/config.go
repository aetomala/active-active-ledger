package writer

import (
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/aetomala/active-active-ledger/internal/observability"
)

// ===== Limits =====

// limits are the numbers of docs/design/ledger.md §5.3 to §5.5. It is suitable for
// one writer, which never changes them. It is a plain value without shared state,
// so copies are safe for concurrent use.
type limits struct {
	// ===== Queue =====
	batch  int           // Requests in one batch, at most
	gather time.Duration // How long a batch gathers requests, from the arrival of the first
	wait   time.Duration // How long a request waits until a batch takes it
	queue  int           // Requests that wait, at most

	// ===== Database =====
	start      time.Duration // The first connection, and then the same again for the transaction that raises the epoch
	statements time.Duration // All statements of a batch together, a new connection included
	commit     time.Duration // The commit of a batch
	resolve    time.Duration // The search for what became of a commit, with every try
	again      time.Duration // From one try of that search to the next
	failures   int           // Batches that fail in a row before the writer stops

	// ===== Pruning =====
	pruneRows  int           // Old keys that one batch deletes, at most
	pruneEvery time.Duration // From one pruning to the next, if there wasn't more to delete
}

// designLimits returns the limits that every writer has outside the tests.
func designLimits() limits {
	return limits{
		batch: 50, gather: 5 * time.Millisecond, wait: time.Second, queue: 2000,
		start: 10 * time.Second, statements: 2 * time.Second, commit: time.Second,
		resolve: 10 * time.Second, again: 50 * time.Millisecond, failures: 3,
		pruneRows: 1000, pruneEvery: time.Minute,
	}
}

const (
	cells        = 64 // Numbered from 0
	maxText      = 255
	firstHome    = "A"           // The only location of step 0
	maxExact     = 1<<53 - 1     // The largest integer that every reader of JSON gets exactly
	bucketNumber = 1000000000000 // An account's number divided by it is the bucket
)

// ===== Config =====

// Config holds configuration for a Writer.
type Config struct {
	// ===== Cell =====
	Cell     int    // The cell's number, 0 to 63. Zero is cell 0, and Start refuses a database of another cell.
	Location string // Optional; where this writer runs. Empty defaults to "A". At most 255 bytes.

	// ===== Database =====
	Connection      *pgx.ConnConfig // Required, from pgx.ParseConfig: one address, a login that is a member of ledger_writer, and sslmode=verify-full. The writer has its own RuntimeParams, query mode, statement cache and AfterConnect.
	AllowUnverified bool            // Optional; true accepts a connection whose server isn't verified, for tests. False refuses it.

	// ===== Observability =====
	Logger  observability.Logger  // Optional; nil defaults to NoOpLogger.
	Metrics observability.Metrics // Optional; nil defaults to NoOpMetrics.
	Tracer  observability.Tracer  // Optional; nil defaults to NoOpTracer.
}

// DefaultConfig returns a Config with every optional field set. Connection is
// missing, and Cell is 0.
func DefaultConfig() Config {
	return Config{
		Location: firstHome,
		Logger:   observability.NoOpLogger{},
		Metrics:  observability.NoOpMetrics{},
		Tracer:   observability.NoOpTracer{},
	}
}

// complete returns c with a default for each missing field, or ErrConfig if a
// field is missing or wrong. The result has its own copy of the connection's
// settings, so later changes by the caller don't affect it.
func (c Config) complete() (Config, error) {
	// ===== STEP 1: Validate Required Fields =====
	if c.Connection == nil {
		return Config{}, fmt.Errorf("%w: no connection", ErrConfig)
	}

	// ===== STEP 2: Reject Invalid Values =====
	if c.Cell < 0 || c.Cell >= cells {
		return Config{}, fmt.Errorf("%w: cell %d, need 0 to %d", ErrConfig, c.Cell, cells-1)
	}
	if len(c.Connection.Fallbacks) > 0 {
		return Config{}, fmt.Errorf("%w: more than one address, or an sslmode that allows two kinds of connection", ErrConfig)
	}
	if t := c.Connection.TLSConfig; !c.AllowUnverified && (t == nil || t.InsecureSkipVerify) {
		return Config{}, fmt.Errorf("%w: the connection needs sslmode=verify-full", ErrConfig)
	}

	// ===== STEP 3: Apply Defaults for Zero Values =====
	if c.Location == "" {
		c.Location = firstHome
	}

	// ===== STEP 4: Validate Ranges (After Defaults) =====
	if err := checkText("location", c.Location); err != nil {
		return Config{}, fmt.Errorf("%w: %w", ErrConfig, err)
	}

	// ===== STEP 5: Enrich Config =====
	if c.Logger == nil {
		c.Logger = observability.NoOpLogger{}
	}
	if c.Metrics == nil {
		c.Metrics = observability.NoOpMetrics{}
	}
	if c.Tracer == nil {
		c.Tracer = observability.NoOpTracer{}
	}
	c.Logger = c.Logger.With("cell", c.Cell)

	// ===== STEP 6: Initialize and Return =====
	c.Connection = c.Connection.Copy()
	return c, nil
}
