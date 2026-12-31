package schema

import (
	"context"
	"fmt"
	"slices"
	"strconv"

	"github.com/jackc/pgx/v5"
)

// ===== Limits =====

const (
	cells           = 64   // Numbered from 0
	customerBuckets = 4096 // Numbered from 0. The bucket of cell 0 itself comes next.
)

// ===== Set Up =====

// SetUp writes the first rows of a new cell into the database of conn, in one
// transaction: the fence with epoch 0, the buckets of customers that the cell
// holds, and the cell's own bucket, which buckets must not name. No writer can
// start without them. The schema must be the newest, and the login of conn must
// be a member of ledger_owner.
//
// It is idempotent — if the database has the same cell with the same buckets, it
// writes nothing and returns no error, whatever the epoch and the account
// numbers given out are by then. SetUp waits for another program that applies
// the schema or sets up the cell. Returns the context error if the context is
// cancelled before the start, and an error that wraps it if the context ends
// during the wait.
//
// Returns ErrCell if cell isn't between 0 and 63, or if buckets is empty, names
// a bucket twice or has one that isn't between 0 and 4,095. Returns ErrOtherCell
// if the database has other first rows, ErrServer if the server, the database, a
// role or session_replication_role isn't what the ledger needs, ErrOutdated if
// schema files are missing in the database, ErrUnknownVersion if it has a file
// that this version of the program doesn't know, and ErrChanged if an applied
// file is different now. Any other error comes from PostgreSQL or the
// connection, and is wrapped with the step that failed.
//
// After an error from the commit the outcome is unknown. Call SetUp again then.
// SetUp logs nothing, so the caller logs the error. It is safe for concurrent
// use with a connection for each call. One connection must not be shared.
func SetUp(ctx context.Context, conn *pgx.Conn, cell int, buckets []int) error {
	// ===== STEP 1: Check the Context =====
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	// ===== STEP 2: Check the Cell and Its Buckets =====
	want, err := bucketsOf(cell, buckets)
	if err != nil {
		return err
	}

	// ===== STEP 3: Begin as the Owner =====
	tx, err := begin(ctx, conn)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// ===== STEP 4: Check the Schema =====
	if err := CheckNewest(ctx, tx); err != nil {
		return err
	}

	// ===== STEP 5: Compare With What Is There =====
	// The number has no leading zeros, because the hash of every entry covers it.
	id := strconv.Itoa(cell)
	fences, held, err := firstRows(ctx, tx)
	if err != nil {
		return err
	}
	if len(fences) > 0 || len(held) > 0 {
		if !slices.Equal(fences, []string{id}) || !slices.Equal(held, want) {
			return fmt.Errorf("%w: cell %q with %d buckets", ErrOtherCell, fences, len(held))
		}
		return nil
	}

	// ===== STEP 6: Write =====
	if _, err := tx.Exec(ctx, "INSERT INTO cell_fence (cell_id, epoch) VALUES ($1, 0)", id); err != nil {
		return fmt.Errorf("write the fence: %w", err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO cell_buckets (bucket) SELECT unnest($1::int[])", want); err != nil {
		return fmt.Errorf("write the buckets: %w", err)
	}

	// ===== STEP 7: Commit =====
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit the first rows, outcome unknown: %w", err)
	}
	return nil
}

// bucketsOf returns every bucket of cell in order — those in buckets and its
// own. Returns ErrCell in the cases that SetUp names. Returns a new slice, and
// buckets doesn't change.
func bucketsOf(cell int, buckets []int) ([]int, error) {
	// ===== STEP 1: Check the Cell =====
	if cell < 0 || cell >= cells {
		return nil, fmt.Errorf("%w: cell %d", ErrCell, cell)
	}

	// ===== STEP 2: Check the Buckets =====
	if len(buckets) == 0 {
		return nil, fmt.Errorf("%w: no buckets", ErrCell)
	}
	all := slices.Sorted(slices.Values(buckets))
	for i, b := range all {
		if b < 0 || b >= customerBuckets {
			return nil, fmt.Errorf("%w: bucket %d", ErrCell, b)
		}
		if i > 0 && b == all[i-1] {
			return nil, fmt.Errorf("%w: bucket %d twice", ErrCell, b)
		}
	}

	// ===== STEP 3: Add Its Own =====
	return append(all, customerBuckets+cell), nil
}

// firstRows returns the cells in the fence and the buckets in order, as the
// database of tx has them. A new cell has neither. Returns the wrapped error if
// a query fails or the context ends.
func firstRows(ctx context.Context, tx pgx.Tx) (fences []string, held []int, err error) {
	// An error of a query comes out of CollectRows.
	rows, _ := tx.Query(ctx, "SELECT cell_id FROM cell_fence")
	if fences, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
		return nil, nil, fmt.Errorf("read the fence: %w", err)
	}
	rows, _ = tx.Query(ctx, "SELECT bucket FROM cell_buckets ORDER BY bucket")
	if held, err = pgx.CollectRows(rows, pgx.RowTo[int]); err != nil {
		return nil, nil, fmt.Errorf("read the buckets: %w", err)
	}
	return fences, held, nil
}
