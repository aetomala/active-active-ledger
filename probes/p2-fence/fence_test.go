// Package p2 asks: does the cell_fence check stop an old writer on real
// PostgreSQL? The design says that an old-epoch batch either commits before the
// raise, where the new owner finds it, or aborts (ledger.md §5.4).
package p2

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/aetomala/active-active-ledger/probes/pgtest"
)

const schema = `
CREATE TABLE cell_fence (
  cell_id           TEXT   PRIMARY KEY,
  epoch             BIGINT NOT NULL,
  mode              TEXT   NOT NULL DEFAULT 'shadow' CHECK (mode IN ('shadow', 'serving')),
  authority_version BIGINT NOT NULL DEFAULT 0,
  fenced_until      TIMESTAMPTZ,
  served_seq        BIGINT NOT NULL DEFAULT 0
);
CREATE TABLE cell_owners (
  cell_id   TEXT        NOT NULL,
  epoch     BIGINT      NOT NULL,
  provider  TEXT        NOT NULL,
  raised_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (cell_id, epoch)
);
-- No unique key on seq, so that a broken fence shows as data, not as an error.
CREATE TABLE entries (cell_id TEXT NOT NULL, seq BIGINT NOT NULL, epoch BIGINT NOT NULL);
CREATE INDEX ON entries (cell_id, seq);`

var errFenced = errors.New("a newer epoch is recorded")

// batch is one writer batch: the fence first, then its rows.
func batch(ctx context.Context, c *pgx.Conn, cell string, epoch, seq int64, lock string, think time.Duration) error {
	return pgx.BeginFunc(ctx, c, func(tx pgx.Tx) error {
		var stored int64
		var mode string
		if err := tx.QueryRow(ctx, "SELECT epoch, mode FROM cell_fence WHERE cell_id = $1 "+lock, cell).Scan(&stored, &mode); err != nil {
			return err
		}
		if stored != epoch || mode != "serving" {
			return errFenced
		}
		time.Sleep(think)
		_, err := tx.Exec(ctx, "INSERT INTO entries VALUES ($1, $2, $3)", cell, seq, epoch)
		return err
	})
}

// raise is the new owner's first transaction after promotion.
func raise(ctx context.Context, c *pgx.Conn, cell string, epoch int64) error {
	return pgx.BeginFunc(ctx, c, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, "UPDATE cell_fence SET epoch = $2 WHERE cell_id = $1 AND epoch <= $2", cell, epoch)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return errFenced // rolls back, so the row below is never written
		}
		_, err = tx.Exec(ctx, "INSERT INTO cell_owners (cell_id, epoch, provider) VALUES ($1, $2, 'B') ON CONFLICT DO NOTHING", cell, epoch)
		return err
	})
}

// takeovers races an old writer against a new owner and counts the takeovers
// after which an old batch still landed.
func takeovers(t *testing.T, s *pgtest.Server, name, lock string, n int) (late, oldBatches int) {
	ctx := context.Background()
	old, owner := s.Conn(t), s.Conn(t)
	for i := range n {
		cell := fmt.Sprintf("%s-%d", name, i)
		if _, err := owner.Exec(ctx, "INSERT INTO cell_fence (cell_id, epoch, mode) VALUES ($1, 42, 'serving')", cell); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			for seq := int64(1); ; seq++ {
				if err := batch(ctx, old, cell, 42, seq, lock, rand.N(300*time.Microsecond)); err != nil {
					done <- err
					return
				}
			}
		}()
		time.Sleep(rand.N(4 * time.Millisecond))
		if err := raise(ctx, owner, cell, 43); err != nil {
			t.Fatal(err)
		}
		// The new owner's tail: whatever isn't here now must never appear.
		var tail int64
		if err := owner.QueryRow(ctx, "SELECT coalesce(max(seq), 0) FROM entries WHERE cell_id = $1", cell).Scan(&tail); err != nil {
			t.Fatal(err)
		}
		for k := int64(1); k <= 3; k++ {
			if err := batch(ctx, owner, cell, 43, tail+k, lock, 0); err != nil {
				t.Fatalf("the new owner's batch: %v", err)
			}
		}
		if err := <-done; !errors.Is(err, errFenced) {
			t.Fatalf("the old writer ended with %v, want the fence", err)
		}
		var all, distinct, last, olds int64
		if err := owner.QueryRow(ctx, `SELECT count(*), count(DISTINCT seq), max(seq), count(*) FILTER (WHERE epoch = 42)
			FROM entries WHERE cell_id = $1`, cell).Scan(&all, &distinct, &last, &olds); err != nil {
			t.Fatal(err)
		}
		oldBatches += int(olds)
		if olds != tail || all != distinct || last != tail+3 {
			late++
		}
	}
	return late, oldBatches
}

func TestOldWriterNeverLandsAfterTheRaise(t *testing.T) {
	s := pgtest.Primary(t)
	if _, err := s.Conn(t).Exec(context.Background(), schema); err != nil {
		t.Fatal(err)
	}
	const n = 3000
	late, batches := takeovers(t, s, "share", "FOR SHARE", n)
	t.Logf("RESULT with FOR SHARE: %d takeovers, %d old batches, %d takeovers broken", n, batches, late)
	if late != 0 {
		t.Errorf("an old batch landed after the raise in %d of %d takeovers", late, n)
	}
	// Without the lock the same race must fail, or this test proves nothing.
	late, batches = takeovers(t, s, "plain", "", n)
	t.Logf("RESULT without the lock: %d takeovers, %d old batches, %d takeovers broken", n, batches, late)
	if late == 0 {
		t.Error("the race never happened even without the lock: the test proves nothing")
	}
}

// A raise waits for a batch that already read the fence, and a batch that comes
// second waits for the raise and then sees it.
func TestRaiseAndBatchWaitForEachOther(t *testing.T) {
	s, ctx := pgtest.Primary(t), context.Background()
	a, b := s.Conn(t), s.Conn(t)
	if _, err := a.Exec(ctx, schema+"INSERT INTO cell_fence (cell_id, epoch, mode) VALUES ('17', 42, 'serving')"); err != nil {
		t.Fatal(err)
	}
	batchDone, raiseDone := make(chan time.Time, 1), make(chan time.Time, 1)
	go func() {
		if err := batch(ctx, a, "17", 42, 1, "FOR SHARE", 300*time.Millisecond); err != nil {
			t.Error(err)
		}
		batchDone <- time.Now()
	}()
	time.Sleep(100 * time.Millisecond)
	if err := raise(ctx, b, "17", 43); err != nil {
		t.Fatal(err)
	}
	raiseDone <- time.Now()
	if d := (<-raiseDone).Sub(<-batchDone); d < -5*time.Millisecond {
		t.Fatalf("the raise finished %v before the batch it had to wait for", -d)
	}

	tx, err := b.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE cell_fence SET epoch = 44 WHERE cell_id = '17'"); err != nil {
		t.Fatal(err)
	}
	second := make(chan error, 1)
	go func() { second <- batch(ctx, a, "17", 43, 2, "FOR SHARE", 0) }()
	select {
	case err := <-second:
		t.Fatalf("the batch didn't wait for the raise: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-second; !errors.Is(err, errFenced) {
		t.Fatalf("the waiting batch ended with %v, want the fence", err)
	}
}

// A lower epoch changes nothing, and leaves no row in cell_owners. That row is
// what lets a copy's acknowledgement count, so a refused raise must roll back.
func TestLowerEpochLeavesNoTrace(t *testing.T) {
	s, ctx := pgtest.Primary(t), context.Background()
	c := s.Conn(t)
	if _, err := c.Exec(ctx, schema+"INSERT INTO cell_fence (cell_id, epoch) VALUES ('17', 44)"); err != nil {
		t.Fatal(err)
	}
	if err := raise(ctx, c, "17", 43); !errors.Is(err, errFenced) {
		t.Fatalf("raise to a lower epoch: %v", err)
	}
	for range 2 { // the same owner may repeat its raise
		if err := raise(ctx, c, "17", 45); err != nil {
			t.Fatal(err)
		}
	}
	var epoch, owners int64
	if err := c.QueryRow(ctx, "SELECT epoch, (SELECT count(*) FROM cell_owners) FROM cell_fence").Scan(&epoch, &owners); err != nil {
		t.Fatal(err)
	}
	if epoch != 45 || owners != 1 {
		t.Fatalf("epoch %d, %d owners: want 45 and one", epoch, owners)
	}
}

// The database's clock decides when a move's fence ends (migration.md §4), and it
// has to be clock_timestamp(): now() stands still while a transaction waits.
func TestFenceEndsByTheDatabaseClock(t *testing.T) {
	s, ctx := pgtest.Primary(t), context.Background()
	c := s.Conn(t)
	if _, err := c.Exec(ctx, schema+"INSERT INTO cell_fence (cell_id, epoch, fenced_until) VALUES ('17', 1, clock_timestamp() + interval '300 ms')"); err != nil {
		t.Fatal(err)
	}
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	read := func() (byNow, byClock bool) {
		if err := tx.QueryRow(ctx, "SELECT fenced_until > now(), fenced_until > clock_timestamp() FROM cell_fence").Scan(&byNow, &byClock); err != nil {
			t.Fatal(err)
		}
		return
	}
	if n, k := read(); !n || !k {
		t.Fatalf("before it ends: now()=%v clock_timestamp()=%v", n, k)
	}
	time.Sleep(400 * time.Millisecond)
	if n, k := read(); !n || k {
		t.Fatalf("after it ended: now()=%v clock_timestamp()=%v, want now() to be wrong", n, k)
	}
}
