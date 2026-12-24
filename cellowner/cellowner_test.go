package cellowner

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aetomala/worklease"
	"github.com/aetomala/worklease/backend"
	"github.com/aetomala/worklease/backend/memory"
)

// ---- fakes ----

type gen struct{}

func (gen) Generation(context.Context) (uint16, error) { return 1, nil }

// dir has a home that can move; HomeChanged honours afterRev like an etcd
// watch started at afterRev+1.
type dir struct {
	mu   sync.Mutex
	home string
	rev  int64
	fire []func()
}

func (d *dir) SetOwner(context.Context, string, uint64) error { return nil }
func (d *dir) Freeze(context.Context, string, string) error   { return nil }
func (d *dir) Frozen(context.Context, string) (bool, error)   { return false, nil }
func (d *dir) Home(context.Context, string) (string, int64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.home, d.rev, nil
}
func (d *dir) HomeChanged(ctx context.Context, _ string, afterRev int64) <-chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	ch := make(chan struct{})
	var once sync.Once
	closeIt := func() { once.Do(func() { close(ch) }) }
	if afterRev != 0 && d.rev > afterRev {
		closeIt() // it changed between the read and the watch
		return ch
	}
	d.fire = append(d.fire, closeIt)
	go func() { <-ctx.Done(); closeIt() }()
	return ch
}

func (d *dir) setHome(h string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.home, d.rev = h, d.rev+1
	for _, f := range d.fire {
		f()
	}
	d.fire = nil
}

type ledger struct{}

func (ledger) ReadFence(context.Context, string) (uint64, error) { return 0, nil }
func (ledger) RaiseFence(context.Context, string, uint64) error  { return nil }
func (ledger) VerifyFrom(_ context.Context, cp CellCheckpoint) (CellCheckpoint, error) {
	return cp, nil
}

// prom records the first candidate to start promoting, then refuses, so the
// trial ends without serving.
type prom struct {
	provider string
	winner   *atomic.Value
}

func (p prom) Detach(context.Context) error {
	p.winner.CompareAndSwap(nil, p.provider)
	return errors.New("trial over")
}
func (prom) CatchUp(context.Context) error { return nil }
func (prom) Promote(context.Context) error { return nil }
func (prom) Yield(context.Context) error   { return nil }

type server struct{}

func (server) Serve(ctx context.Context, _ uint64, _ CellCheckpoint) error {
	<-ctx.Done()
	return ctx.Err()
}
func (server) AckedHead() CellCheckpoint { return CellCheckpoint{} }

type rec struct{ storeErrs atomic.Int64 }

func (*rec) Takeover(string, worklease.ExitMode, uint64, time.Duration) {}
func (*rec) Fenced(string, string)                                      {}
func (*rec) ChainBroken(string)                                         {}
func (*rec) PromotionStep(string, string, time.Duration, error)         {}
func (*rec) CheckpointFailed(string)                                    {}
func (r *rec) LeaseStoreError(string, string)                           { r.storeErrs.Add(1) }
func (*rec) Waiting(string, bool)                                       {}

type logCount struct{ n atomic.Int64 }

func (c *logCount) Enabled(context.Context, slog.Level) bool  { return true }
func (c *logCount) Handle(context.Context, slog.Record) error { c.n.Add(1); return nil }
func (c *logCount) WithAttrs([]slog.Attr) slog.Handler        { return c }
func (c *logCount) WithGroup(string) slog.Handler             { return c }

type badLease struct {
	worklease.Lease
	n atomic.Int64
}

func (b *badLease) Acquire(context.Context, string, ...worklease.AcquireOption) (worklease.Token, error) {
	b.n.Add(1)
	return worklease.Token{}, errors.New("x509: certificate has expired")
}

func newLease(t *testing.T, be backend.Backend, holder string) worklease.Lease {
	t.Helper()
	l, err := worklease.New(be, worklease.Config{TTL: 10 * time.Second, HolderID: holder})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// ---- tests ----

// A permanent lease-store error is retried fast for 5 s, then joins the backoff,
// and every attempt is counted and logged. (v1.13: 5 attempts/s forever, no log.)
func TestLeaseStoreErrorsCapped(t *testing.T) {
	bl, lg, r := &badLease{}, &logCount{}, &rec{}
	o := New(Config{CellID: "17", Provider: "B", Gen: gen{}, Lease: bl, Dir: &dir{home: "A", rev: 1},
		Recorder: r, Log: slog.New(lg)})
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
	defer cancel()
	_ = Supervise(ctx, o)
	n := bl.n.Load()
	if n < 24 || n > 29 || r.storeErrs.Load() != n || lg.n.Load() < 2 {
		t.Fatalf("attempts=%d counted=%d logs=%d: want ~26 attempts in 7 s, all counted, logged", n, r.storeErrs.Load(), lg.n.Load())
	}
}

// A planned rehome with a realistic drain: both candidates already waiting, the
// home moves A → B, and the old owner releases 0.7–1.3 s later, swept in 40 ms
// steps. Both candidates restart together on the change, so A can win only when
// the release lands in the 50 ms before one of its 750 ms polls: ~1 in 15.
func TestRehomeWonByNewHome(t *testing.T) {
	const trials = 16
	bWins := 0
	for i := 0; i < trials; i++ {
		be := memory.New()
		d := &dir{home: "A", rev: 1}
		var winner atomic.Value
		old := newLease(t, be, "old")
		tok, err := old.Acquire(context.Background(), "cell/17/writer")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		for _, p := range []string{"A", "B"} {
			o := New(Config{CellID: "17", Provider: p, Gen: gen{}, Lease: newLease(t, be, "cand-"+p),
				Ledger: ledger{}, Promoter: prom{provider: p, winner: &winner}, Dir: d, Server: server{},
				Recorder: &rec{}, Log: slog.New(&logCount{})})
			go func() { _ = Supervise(ctx, o) }()
		}
		time.Sleep(300 * time.Millisecond)
		d.setHome("B")
		time.Sleep(700*time.Millisecond + time.Duration(i*40)*time.Millisecond)
		_ = old.Release(context.Background(), tok, worklease.ExitFinished)
		time.Sleep(900 * time.Millisecond)
		if winner.Load() == "B" {
			bWins++
		}
		cancel()
	}
	if bWins < trials-2 {
		t.Fatalf("new home won %d of %d rehomes", bWins, trials)
	}
	t.Logf("new home won %d of %d rehomes", bWins, trials)
}

// downDir: the directory etcd is unreachable.
type downDir struct{ dir }

func (*downDir) Home(context.Context, string) (string, int64, error) {
	return "", 0, errors.New("etcdserver: no leader")
}
func (*downDir) HomeChanged(context.Context, string, int64) <-chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

type countLease struct {
	worklease.Lease
	n atomic.Int64
}

func (c *countLease) Acquire(ctx context.Context, id string, o ...worklease.AcquireOption) (worklease.Token, error) {
	c.n.Add(1)
	return c.Lease.Acquire(ctx, id, o...)
}

// A directory outage while the lease is held: the candidate waits once, as a
// remote candidate, and says so in the log. (v1.16 review: 10 re-entries a
// second, no log line.)
func TestDirectoryOutageWaitsOnce(t *testing.T) {
	be := memory.New()
	if _, err := newLease(t, be, "old").Acquire(context.Background(), "cell/17/writer"); err != nil {
		t.Fatal(err)
	}
	cl, lg := &countLease{Lease: newLease(t, be, "cand")}, &logCount{}
	o := New(Config{CellID: "17", Provider: "A", Gen: gen{}, Lease: cl, Dir: &downDir{}, Recorder: &rec{}, Log: slog.New(lg)})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = Supervise(ctx, o)
	if cl.n.Load() != 1 || lg.n.Load() < 1 {
		t.Fatalf("%d Acquire calls, %d log lines in 3 s: want one wait, logged", cl.n.Load(), lg.n.Load())
	}
}
