// Package p5 asks: when a COMMIT returns an error, can the writer find out
// whether it happened? The design says yes, through a standby's flush position
// and pg_xact_status (§4.4 "A commit error is an unknown outcome").
package p5

import (
	"context"
	"errors"
	"math/rand/v2"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/aetomala/active-active-ledger/probes/pgtest"
)

const (
	commitLimit = time.Second     // the client's timeout on COMMIT
	flushLimit  = 5 * time.Second // then the writer steps down
	pollLimit   = time.Second     // how long "in progress" may be a commit-waiter
)

var errUnknown = errors.New("the outcome stayed unknown: step down")

// batchConn is a connection as the design configures it for batches: one dial
// only, so the driver can't send a cancel request on a second connection.
func batchConn(t *testing.T, cfg *pgx.ConnConfig, idle string) *pgx.Conn {
	t.Helper()
	cfg.RuntimeParams["statement_timeout"] = "500ms"
	cfg.RuntimeParams["idle_in_transaction_session_timeout"] = idle
	var dials atomic.Int64
	cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if dials.Add(1) > 1 {
			return nil, errors.New("one dial per batch connection")
		}
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	c, err := pgx.ConnectConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func waitFlush(ctx context.Context, c *pgx.Conn) error {
	var lsn string
	if err := c.QueryRow(ctx, "SELECT pg_current_wal_lsn()::text").Scan(&lsn); err != nil {
		return err
	}
	for deadline := time.Now().Add(flushLimit); ; time.Sleep(5 * time.Millisecond) {
		var ok bool
		if err := c.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_replication
			WHERE sync_state = 'quorum' AND flush_lsn >= $1::text::pg_lsn)`, lsn).Scan(&ok); err != nil {
			return err
		}
		if ok {
			return nil
		}
		if time.Now().After(deadline) {
			return errUnknown
		}
	}
}

func status(ctx context.Context, c *pgx.Conn, xid string, limit time.Duration) (string, error) {
	for deadline := time.Now().Add(limit); ; time.Sleep(5 * time.Millisecond) {
		var st string
		if err := c.QueryRow(ctx, "SELECT pg_xact_status($1::text::xid8)", xid).Scan(&st); err != nil {
			return "", err
		}
		if st != "in progress" || time.Now().After(deadline) {
			return st, nil
		}
	}
}

// resolve is the design's procedure, on a connection of its own.
func resolve(ctx context.Context, c *pgx.Conn, xid string, pid int32) (st string, terminated bool, err error) {
	if err := waitFlush(ctx, c); err != nil {
		return "", false, err
	}
	if st, err = status(ctx, c, xid, pollLimit); err != nil {
		return "", false, err
	}
	if st == "in progress" { // an orphan: its COMMIT hasn't arrived
		if err := c.QueryRow(ctx, `SELECT count(pg_terminate_backend(pid)) > 0 FROM pg_stat_activity
			WHERE pid = $1 AND backend_xid = $2::text::xid8::xid`, pid, xid).Scan(&terminated); err != nil {
			return "", false, err
		}
		if st, err = status(ctx, c, xid, flushLimit); err != nil {
			return "", terminated, err
		}
	}
	switch st {
	case "aborted":
		return st, terminated, nil
	case "committed": // it may be newer than the position checked above
		return st, terminated, waitFlush(ctx, c)
	default:
		return st, terminated, errUnknown
	}
}

type cluster struct {
	primary, standby *pgtest.Server
	admin, standbyC  *pgx.Conn
}

func newCluster(t *testing.T) cluster {
	t.Helper()
	p := pgtest.Primary(t)
	b := p.Standby(t, "b", p.Port)
	c := cluster{primary: p, standby: b, admin: p.Conn(t), standbyC: b.Conn(t)}
	if _, err := c.admin.Exec(context.Background(), "CREATE TABLE postings (id BIGINT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	p.Quorum(t, "b")
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		var there bool
		if err := c.standbyC.QueryRow(context.Background(), "SELECT to_regclass('postings') IS NOT NULL").Scan(&there); err != nil {
			t.Fatal(err)
		}
		if there {
			return c
		}
		if time.Now().After(deadline) {
			t.Fatal("the standby never replayed the table")
		}
	}
}

func (c cluster) rows(t *testing.T, on *pgx.Conn, id int) (n int) {
	t.Helper()
	if err := on.QueryRow(context.Background(), "SELECT count(*) FROM postings WHERE id = $1", id).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// open starts a batch transaction and returns what the first statement reads.
func open(t *testing.T, bc *pgx.Conn, id int) (tx pgx.Tx, xid string, pid int32) {
	t.Helper()
	ctx := context.Background()
	tx, err := bc.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRow(ctx, "SELECT pg_current_xact_id()::text, pg_backend_pid()").Scan(&xid, &pid); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO postings VALUES ($1)", id); err != nil {
		t.Fatal(err)
	}
	return tx, xid, pid
}

func commit(tx pgx.Tx) error {
	ctx, cancel := context.WithTimeout(context.Background(), commitLimit)
	defer cancel()
	return tx.Commit(ctx)
}

// Four ways to lose a COMMIT, at random moments. The answer must match what the
// database holds in the end, on both copies.
func TestAnswerMatchesTheDatabase(t *testing.T) {
	c, ctx := newCluster(t), context.Background()
	type tally struct {
		n, committed, aborted, terminated int
		took                              []time.Duration
	}
	// The design's 2 s idle timeout ends an orphan just as resolve would (1 s
	// until the commit error, 1 s of polling). The longer one leaves it to resolve.
	cases := []struct{ name, idle string }{
		{"standby stalls", "2s"}, {"answer lost", "2s"}, {"COMMIT lost", "2s"}, {"COMMIT arrives late", "2s"},
		{"COMMIT lost", "20s"}, {"COMMIT arrives late", "20s"},
	}
	got := map[string]*tally{}
	const each = 35
	for i := range each * len(cases) {
		cs := cases[i%len(cases)]
		name := cs.name + ", idle " + cs.idle
		px := pgtest.NewProxy(t, c.primary.Port, 0)
		bc := batchConn(t, c.primary.Config(t, px.Port), cs.idle)
		tx, xid, pid := open(t, bc, i)
		wait := func() {} // until nothing can change any more
		switch cs.name {
		case "standby stalls":
			resume := c.standby.PauseWAL(t, c.standbyC)
			time.AfterFunc(commitLimit+rand.N(3*time.Second), resume)
		case "answer lost":
			px.LoseReplies()
		case "COMMIT lost":
			px.LoseRequests()
		case "COMMIT arrives late":
			// From just before the client gives up to just after the orphan would
			// be terminated: both sides of every step in resolve.
			px.HoldRequests()
			late := commitLimit - 100*time.Millisecond + rand.N(1400*time.Millisecond)
			sent := time.Now()
			time.AfterFunc(late, px.Release)
			wait = func() { time.Sleep(time.Until(sent.Add(late + 200*time.Millisecond))) }
		}
		cerr := commit(tx)
		if cerr == nil {
			wait()
			_ = bc.Close(ctx)
			continue // it arrived in time
		}
		start := time.Now()
		st, terminated, err := resolve(ctx, c.admin, xid, pid)
		took := time.Since(start)
		if err != nil {
			t.Fatalf("%s: %v (commit error: %v)", name, err, cerr)
		}
		wait()
		r := got[name]
		if r == nil {
			r = &tally{}
			got[name] = r
		}
		r.n, r.took = r.n+1, append(r.took, took)
		want := 0
		if st == "committed" {
			want, r.committed = 1, r.committed+1
		} else {
			r.aborted++
		}
		if terminated {
			r.terminated++
		}
		if n := c.rows(t, c.admin, i); n != want {
			t.Errorf("%s: the answer was %q, but the primary holds %d rows", name, st, n)
		}
		time.Sleep(20 * time.Millisecond) // replay on the standby
		if n := c.rows(t, c.standbyC, i); n != want {
			t.Errorf("%s: the answer was %q, but the standby holds %d rows", name, st, n)
		}
	}
	for _, cs := range cases {
		name := cs.name + ", idle " + cs.idle
		r := got[name]
		if r == nil {
			t.Fatalf("%s never produced an unknown outcome", name)
		}
		slices.Sort(r.took)
		t.Logf("RESULT %-30s %d unknown: %d committed, %d aborted, %d orphans terminated; resolved in p50 %v, max %v",
			name, r.n, r.committed, r.aborted, r.terminated,
			r.took[len(r.took)/2].Round(time.Millisecond), r.took[len(r.took)-1].Round(time.Millisecond))
	}
}

// A standby that never comes back: the writer steps down instead of guessing.
func TestStepsDownWhenTheStandbyStaysAway(t *testing.T) {
	c := newCluster(t)
	bc := batchConn(t, c.primary.Config(t, 0), "2s")
	tx, xid, pid := open(t, bc, 1)
	defer c.standby.PauseWAL(t, c.standbyC)()
	if err := commit(tx); err == nil {
		t.Fatal("committed without its standby")
	}
	start := time.Now()
	_, _, err := resolve(context.Background(), c.admin, xid, pid)
	if took := time.Since(start); !errors.Is(err, errUnknown) || took < flushLimit || took > flushLimit+time.Second {
		t.Fatalf("err=%v after %v: want errUnknown after about %v", err, took, flushLimit)
	}
}

// The driver's default ends a timed-out COMMIT with a cancel request, which
// ends the wait for the standby. The row then shows on the primary although no
// other copy has it. Refusing the second dial prevents that.
func TestCancelRequestShowsAnUnreplicatedRow(t *testing.T) {
	c := newCluster(t)
	visible := func(bc *pgx.Conn, id int) bool {
		tx, _, _ := open(t, bc, id)
		resume := c.standby.PauseWAL(t, c.standbyC)
		defer resume()
		if err := commit(tx); err == nil {
			t.Fatal("committed without its standby")
		}
		time.Sleep(time.Second)
		if n := c.rows(t, c.standbyC, id); n != 0 {
			t.Fatal("the standby has the row: it wasn't stalled")
		}
		return c.rows(t, c.admin, id) == 1
	}
	plain, err := pgx.ConnectConfig(context.Background(), c.primary.Config(t, 0))
	if err != nil {
		t.Fatal(err)
	}
	byDefault, refusing := visible(plain, 1), visible(batchConn(t, c.primary.Config(t, 0), "2s"), 2)
	t.Logf("RESULT unreplicated row visible: driver default %v, second dial refused %v", byDefault, refusing)
	if !byDefault || refusing {
		t.Fatal("want it visible by default and hidden when the second dial is refused")
	}
}
