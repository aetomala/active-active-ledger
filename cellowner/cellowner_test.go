package cellowner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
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
	mu           sync.Mutex
	home         string
	rev          int64
	fire         []func()
	owner, asked uint64 // the owner's epoch, and the epoch a handoff was requested from
	freezes      atomic.Int64
}

func (d *dir) SetOwner(_ context.Context, _ string, epoch uint64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.owner = epoch
	return nil
}
func (d *dir) Freeze(context.Context, string, string) error { d.freezes.Add(1); return nil }
func (d *dir) Frozen(context.Context, string) (bool, error) { return d.freezes.Load() > 0, nil }

// request asks the current owner, and only that one, to hand the cell off.
func (d *dir) request() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.asked = d.owner
}
func (d *dir) HandoffRequested(ctx context.Context, _ string, epoch uint64) <-chan struct{} {
	ch := make(chan struct{})
	go func() {
		for ctx.Err() == nil {
			d.mu.Lock()
			mine := d.asked == epoch
			d.mu.Unlock()
			if mine {
				close(ch)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	return ch
}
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
func (ledger) VerifyFrom(_ context.Context, cp CellCheckpoint, _ func()) (CellCheckpoint, error) {
	return cp, nil
}

// prom records the first candidate to start promoting, then refuses, so the
// trial ends without serving.
type prom struct {
	provider string
	winner   *atomic.Value
}

func (p prom) Detach(context.Context, uint64, CellCheckpoint) error {
	p.winner.CompareAndSwap(nil, p.provider)
	return errors.New("trial over")
}
func (prom) CatchUp(context.Context, uint64, CellCheckpoint) error { return nil }
func (prom) Promote(context.Context, uint64) error                 { return nil }
func (prom) CountAckers(context.Context, uint64) ([]string, error) { return nil, nil }
func (prom) Ackers(_ context.Context, _ uint64, r []string) []string {
	return r
}
func (prom) Settle(context.Context, uint64) error { return nil }
func (prom) Yield(context.Context, uint64) error  { return nil }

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

// blipDir fails while down is set.
type blipDir struct {
	*dir
	down  atomic.Bool
	reads atomic.Int64
}

func (b *blipDir) Home(ctx context.Context, id string) (string, int64, error) {
	b.reads.Add(1)
	if b.down.Load() {
		return "", 0, errors.New("etcdserver: no leader")
	}
	return b.dir.Home(ctx, id)
}

// A directory blip doesn't leave the home candidate polling slowly for good: it
// reads its home again, once, after the directory is back.
func TestHomeReadAgainAfterBlip(t *testing.T) {
	be := memory.New()
	if _, err := newLease(t, be, "old").Acquire(context.Background(), "cell/17/writer"); err != nil {
		t.Fatal(err)
	}
	d := &blipDir{dir: &dir{home: "A", rev: 1}}
	d.down.Store(true)
	o := New(Config{CellID: "17", Provider: "A", Gen: gen{}, Lease: newLease(t, be, "cand"), Dir: d, Recorder: &rec{}, Log: slog.New(&logCount{})})
	o.homeRetry = 300 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	time.AfterFunc(700*time.Millisecond, func() { d.down.Store(false); d.reads.Store(0) })
	_ = Supervise(ctx, o)
	if n := d.reads.Load(); n != 1 {
		t.Fatalf("%d home reads after the directory came back: want exactly 1", n)
	}
}

// steps is a promoter that records its calls and can fail or stall one of them.
type steps struct {
	name  string
	mu    *sync.Mutex
	calls *[]string
	do    map[string]func() error
}

func (s steps) step(name string) error {
	s.mu.Lock()
	*s.calls = append(*s.calls, s.name+":"+name)
	s.mu.Unlock()
	if f := s.do[name]; f != nil {
		return f()
	}
	return nil
}
func (s steps) Detach(context.Context, uint64, CellCheckpoint) error  { return s.step("detach") }
func (s steps) CatchUp(context.Context, uint64, CellCheckpoint) error { return s.step("catch_up") }
func (s steps) Promote(context.Context, uint64) error                 { return s.step("promote") }
func (s steps) CountAckers(context.Context, uint64) ([]string, error) {
	return []string{"C"}, s.step("count_ackers")
}
func (s steps) Ackers(_ context.Context, _ uint64, r []string) []string { return r }
func (s steps) Settle(context.Context, uint64) error                    { return s.step("settle") }
func (s steps) Yield(context.Context, uint64) error                     { return s.step("yield") }

func count(calls []string, want string) (n int) {
	for _, c := range calls {
		if c == want {
			n++
		}
	}
	return n
}

// A requested handoff reaches the home candidate, yields first, and leaves the
// old owner a candidate. The request names one epoch, so it doesn't bounce the
// cell again when the new owner serves.
func TestRequestedHandoffGoesHomeOnce(t *testing.T) {
	const trials = 6
	for i := 0; i < trials; i++ {
		be := memory.New()
		d := &dir{home: "A", rev: 1}
		var mu sync.Mutex
		var calls []string
		mk := func(p string) *Owner {
			return New(Config{CellID: "17", Provider: p, Gen: gen{}, Lease: newLease(t, be, p), Ledger: ledger{},
				Promoter: steps{name: p, mu: &mu, calls: &calls}, Dir: d, Server: server{}, Recorder: &rec{}, Log: slog.New(&logCount{})})
		}
		ctx, cancel := context.WithCancel(context.Background())
		go func() { _ = Supervise(ctx, mk("B")) }() // the remote candidate won and serves
		time.Sleep(200 * time.Millisecond)
		go func() { _ = Supervise(ctx, mk("A")) }()
		time.Sleep(time.Duration(200+17*i) * time.Millisecond)
		d.request()
		time.Sleep(2500 * time.Millisecond) // well past the cooldown
		cancel()
		mu.Lock()
		if count(calls, "B:yield") != 1 || count(calls, "A:promote") != 1 || count(calls, "B:promote") != 1 || count(calls, "A:yield") != 0 {
			t.Fatalf("trial %d: %v: want B to yield once and A to keep the cell", i, calls)
		}
		mu.Unlock()
		time.Sleep(50 * time.Millisecond)
	}
}

// copies is a cell's three databases, each with the Gate its agent would run.
type copies struct {
	mu      sync.Mutex
	gate    map[string]*Gate
	follows map[string]string // "" = follows nobody; its own name = primary
}

func newCopies(primary string, names ...string) *copies {
	c := &copies{gate: map[string]*Gate{}, follows: map[string]string{}}
	for _, n := range names {
		c.gate[n], c.follows[n] = NewGate(0, func(uint64) error { return nil }), primary
	}
	return c
}
func (c *copies) set(name, upstream string, epoch uint64) error {
	return c.gate[name].Obey(context.Background(), epoch, func(context.Context) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.follows[name] = upstream
		return nil
	})
}

// gated is a promoter for the copy named self; ackers are the others that can
// acknowledge. freeze, if set, is where its candidate is paused.
type gated struct {
	c      *copies
	self   string
	ackers []string
	freeze func()
	out    chan error // Promote's result
}

func (g gated) Detach(_ context.Context, epoch uint64, _ CellCheckpoint) error {
	for _, n := range append([]string{g.self}, g.ackers...) {
		if err := g.c.set(n, "", epoch); err != nil {
			return err
		}
	}
	return nil
}
func (g gated) CatchUp(context.Context, uint64, CellCheckpoint) error {
	if g.freeze != nil {
		g.freeze()
	}
	return nil
}
func (g gated) Promote(_ context.Context, epoch uint64) (err error) {
	defer func() { g.out <- err }()
	for _, n := range g.ackers { // admit the epoch everywhere before changing anything
		if err := g.c.gate[n].Obey(context.Background(), epoch, func(context.Context) error { return nil }); err != nil {
			return err
		}
	}
	if err := g.c.set(g.self, g.self, epoch); err != nil {
		return err
	}
	for _, n := range g.ackers {
		if err := g.c.set(n, g.self, epoch); err != nil {
			return err
		}
	}
	return nil
}
func (g gated) CountAckers(context.Context, uint64) ([]string, error) { return g.ackers, nil }
func (gated) Ackers(_ context.Context, _ uint64, r []string) []string { return r }
func (gated) Settle(context.Context, uint64) error                    { return nil }
func (gated) Yield(context.Context, uint64) error                     { return nil }

// unawareLease never tells its holder that the lease was lost, like a VM whose
// clock stood still while it was paused.
type unawareLease struct{ worklease.Lease }

func (unawareLease) StartRenewal(ctx context.Context, _ worklease.Token, _ ...worklease.RenewalOption) (context.Context, func()) {
	return ctx, func() {}
}

func shortLease(t *testing.T, be backend.Backend, holder string) worklease.Lease {
	t.Helper()
	l, err := worklease.New(be, worklease.Config{TTL: 500 * time.Millisecond, HolderID: holder})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// A candidate that freezes mid-takeover and wakes up unaware can't undo the
// takeover that happened meanwhile: the copies refuse its epoch, it changes
// nothing, and the real owner keeps its standby. (v1.21 review: 11 of 12 woken
// candidates called Promote, and nothing refused them.)
func TestFrozenCandidateRefused(t *testing.T) {
	be := memory.New()
	c := newCopies("old", "A2", "B", "C") // the old primary's node died
	thaw := make(chan struct{})
	stale, fresh := make(chan error, 1), make(chan error, 1)
	mk := func(name string, l worklease.Lease, p Promoter) *Owner {
		return New(Config{CellID: "17", Provider: name, Gen: gen{}, Lease: l, Ledger: ledger{}, Promoter: p,
			Dir: &dir{home: "A2", rev: 1}, Server: server{}, Recorder: &rec{}, Log: slog.New(&logCount{})})
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a := mk("A2", unawareLease{shortLease(t, be, "A2")}, gated{c, "A2", []string{"B", "C"}, func() { <-thaw }, stale})
	go func() { _ = a.Run(ctx) }()
	time.Sleep(100 * time.Millisecond)
	b := mk("B", newLease(t, be, "B"), gated{c, "B", []string{"C"}, nil, fresh})
	go func() { _ = b.Run(ctx) }()
	if err := <-fresh; err != nil {
		t.Fatalf("the new owner couldn't promote: %v", err)
	}
	close(thaw)
	if err := <-stale; !errors.Is(err, ErrStaleCommand) {
		t.Fatalf("the woken candidate's Promote returned %v: want it refused", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.follows["B"] != "B" || c.follows["C"] != "B" || c.follows["A2"] == "A2" {
		t.Fatalf("copies follow %v: want B the only primary, still followed by C", c.follows)
	}
}

// A restarted agent still refuses an old owner, because the Gate saves a new
// epoch before it obeys.
func TestGateSurvivesRestart(t *testing.T) {
	var saved uint64
	save := func(e uint64) error { saved = e; return nil }
	bg := context.Background()
	ok := func(context.Context) error { return nil }
	if err := NewGate(0, save).Obey(bg, 44, ok); err != nil || saved != 44 {
		t.Fatalf("err=%v saved=%d", err, saved)
	}
	g := NewGate(saved, save)
	if err := g.Obey(bg, 43, ok); !errors.Is(err, ErrStaleCommand) {
		t.Fatalf("epoch 43 after a restart: %v", err)
	}
	if err := g.Obey(bg, 44, ok); err != nil { // the same owner may repeat a command
		t.Fatal(err)
	}
	if err := NewGate(0, func(uint64) error { return errors.New("disk full") }).Obey(bg, 1, func(context.Context) error {
		t.Fatal("ran a command whose epoch wasn't saved")
		return nil
	}); err == nil {
		t.Fatal("want the save error")
	}
}

// A command stuck on one copy doesn't trap the next owner: its own command
// gives up when its context does.
func TestGateDoesNotTrapNextOwner(t *testing.T) {
	g := NewGate(0, func(uint64) error { return nil })
	release := make(chan struct{})
	go func() {
		_ = g.Obey(context.Background(), 43, func(context.Context) error { <-release; return nil })
	}()
	time.Sleep(50 * time.Millisecond)
	defer close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := g.Obey(ctx, 44, func(context.Context) error { return nil })
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Second {
		t.Fatalf("err=%v after %v: want the deadline", err, time.Since(start))
	}
}

// Saving the epoch can hang too, on the same stalled disk. The caller still
// gets its answer on time, a newer owner doesn't overtake the stuck command,
// and the command doesn't start once its caller has gone. (v1.24 review: Obey
// didn't return at its deadline.)
func TestGateWithHungSave(t *testing.T) {
	disk := make(chan struct{})
	g := NewGate(0, func(uint64) error { <-disk; return nil })
	var ran atomic.Int64
	try := func(epoch uint64) (time.Duration, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		start := time.Now()
		err := g.Obey(ctx, epoch, func(context.Context) error { ran.Store(int64(epoch)); return nil })
		return time.Since(start), err
	}
	for _, epoch := range []uint64{43, 44} {
		if took, err := try(epoch); !errors.Is(err, context.DeadlineExceeded) || took > time.Second {
			t.Fatalf("epoch %d: err=%v after %v: want the deadline", epoch, err, took)
		}
	}
	close(disk) // the disk comes back, and the stuck save returns
	time.Sleep(50 * time.Millisecond)
	if n := ran.Load(); n != 0 {
		t.Fatalf("the command of epoch %d ran after its caller had gone", n)
	}
	if _, err := try(45); err != nil || ran.Load() != 45 {
		t.Fatalf("after the disk came back: err=%v ran=%d", err, ran.Load())
	}
}

// A candidate that knows its lease is gone stops between steps.
func TestLostLeaseStopsTakeover(t *testing.T) {
	var mu sync.Mutex
	var calls []string
	p := steps{name: "A", mu: &mu, calls: &calls, do: map[string]func() error{
		"catch_up": func() error { time.Sleep(time.Second); return nil }}} // outlives the 500 ms lease
	o := New(Config{CellID: "17", Provider: "A", Gen: gen{}, Lease: shortLease(t, memory.New(), "A"), Ledger: ledger{}, Promoter: p,
		Dir: &dir{home: "A", rev: 1}, Server: server{}, Recorder: &rec{}, Log: slog.New(&logCount{})})
	err := o.Run(context.Background())
	if !errors.Is(err, worklease.ErrLeaseWindowExhausted) || count(calls, "A:promote") != 0 {
		t.Fatalf("err=%v calls=%v: want no promote after the lease ran out", err, calls)
	}
}

// testLedger lets a test choose the stored fence and the verified head.
type testLedger struct {
	ledger
	fence  uint64
	head   uint64
	raised *atomic.Int64
}

func (l testLedger) ReadFence(context.Context, string) (uint64, error) { return l.fence, nil }
func (l testLedger) RaiseFence(context.Context, string, uint64) error  { l.raised.Add(1); return nil }
func (l testLedger) VerifyFrom(context.Context, CellCheckpoint, func()) (CellCheckpoint, error) {
	return CellCheckpoint{LastSeq: l.head}, nil
}

// The three ways a takeover stops before it serves.
func TestTakeoverStopsSafely(t *testing.T) {
	for name, tc := range map[string]struct {
		fence   uint64 // stored in cell_fence
		fail    string // promotion step that fails
		wantErr error
		promote int   // Promote calls
		raised  int64 // RaiseFence calls
		freezes int64
	}{
		"epoch behind touches no database": {fence: 9 << 48, wantErr: ErrEpochBehind},
		"failed step raises no fence":      {fail: "promote", promote: 1},
		"short log freezes the cell":       {wantErr: ErrChainBroken, promote: 1, raised: 1, freezes: 1},
	} {
		t.Run(name, func(t *testing.T) {
			be := memory.New()
			l := newLease(t, be, "A")
			tok, err := l.Acquire(context.Background(), "cell/17/writer")
			if err != nil {
				t.Fatal(err)
			}
			_ = l.Checkpoint(context.Background(), tok, mustJSON(CellCheckpoint{LastSeq: 100})) // the log ends at 90
			_ = l.Release(context.Background(), tok, worklease.ExitAbandoned)

			var mu sync.Mutex
			var calls []string
			var raised atomic.Int64
			d := &dir{home: "A", rev: 1}
			p := steps{name: "A", mu: &mu, calls: &calls, do: map[string]func() error{tc.fail: func() error { return errors.New("disk") }}}
			o := New(Config{CellID: "17", Provider: "A", Gen: gen{}, Lease: l, Ledger: testLedger{fence: tc.fence, head: 90, raised: &raised},
				Promoter: p, Dir: d, Server: server{}, Recorder: &rec{}, Log: slog.New(&logCount{})})
			err = o.Run(context.Background())
			if err == nil || (tc.wantErr != nil && !errors.Is(err, tc.wantErr)) {
				t.Fatalf("err=%v, want %v", err, tc.wantErr)
			}
			if count(calls, "A:promote") != tc.promote || raised.Load() != tc.raised || d.freezes.Load() != tc.freezes {
				t.Fatalf("calls=%v raised=%d freezes=%d", calls, raised.Load(), d.freezes.Load())
			}
			if _, err := newLease(t, be, "next").Acquire(context.Background(), "cell/17/writer"); err != nil {
				t.Fatalf("the lease wasn't given back: %v", err)
			}
		})
	}
}

type stuckServer struct{ server }

func (stuckServer) Serve(context.Context, uint64, CellCheckpoint) error { select {} }

// A Serve that won't drain makes Supervise return, so main can exit the process
// and let the lease lapse.
func TestStuckServeExits(t *testing.T) {
	d := &dir{home: "A", rev: 1}
	var mu sync.Mutex
	var calls []string
	o := New(Config{CellID: "17", Provider: "A", Gen: gen{}, Lease: newLease(t, memory.New(), "A"), Ledger: ledger{},
		Promoter: steps{name: "A", mu: &mu, calls: &calls}, Dir: d, Server: stuckServer{}, Recorder: &rec{}, Log: slog.New(&logCount{})})
	time.AfterFunc(200*time.Millisecond, d.request)
	start := time.Now()
	err := Supervise(context.Background(), o)
	if took := time.Since(start); !errors.Is(err, ErrDrainTimeout) || took < drainLimit || took > drainLimit+2*time.Second {
		t.Fatalf("err=%v after %v: want ErrDrainTimeout after about %v", err, took, drainLimit)
	}
	if count(calls, "A:yield") != 0 {
		t.Fatal("yielded while Serve was still running")
	}
}

// cluster is one cell's three copies, one per provider. Its promoter follows
// the Promoter contract; down copies don't answer.
type cluster struct {
	mu      sync.Mutex
	down    map[string]bool
	forked  map[string]bool // has another history: needs a repair before it can count
	primary string
	was     map[string][]uint64 // the epochs each copy has been primary at
	raised  uint64              // the epoch whose cell_owners row is on the primary
	inUse   []string            // whose acks PostgreSQL counts now
	log     []string
	check   func(inUse []string) // called each time inUse may have changed
}

// cellDB is the Ledger of a copy in a cluster.
type cellDB struct {
	ledger
	c *cluster
}

func (d cellDB) RaiseFence(_ context.Context, _ string, epoch uint64) error {
	d.c.mu.Lock()
	defer d.c.mu.Unlock()
	d.c.raised = epoch
	return nil
}

func (c *cluster) set(name string, down bool) { c.mu.Lock(); c.down[name] = down; c.mu.Unlock() }
func (c *cluster) reachable(except string) (out []string) {
	for _, n := range []string{"A", "B", "C"} {
		if n != except && !c.down[n] {
			out = append(out, n)
		}
	}
	return out
}

type member struct {
	c    *cluster
	self string
}

func (m member) Detach(_ context.Context, _ uint64, last CellCheckpoint) error {
	m.c.mu.Lock()
	defer m.c.mu.Unlock()
	if last.Epoch != 0 && slices.Contains(m.c.was[m.self], last.Epoch) {
		return nil // this copy holds everything itself
	}
	ackers := last.Ackers
	if len(ackers) == 0 { // unknown: every copy that could have acknowledged
		for _, n := range []string{"A", "B", "C"} {
			if n != m.c.primary {
				ackers = append(ackers, n)
			}
		}
	}
	for _, n := range ackers {
		if m.c.down[n] {
			m.c.log = append(m.c.log, m.self+": detach refused, "+n+" is down")
			return errors.New(n + " is unreachable")
		}
	}
	return nil
}
func (m member) CatchUp(context.Context, uint64, CellCheckpoint) error { return nil }
func (m member) Promote(_ context.Context, epoch uint64) error {
	m.c.mu.Lock()
	defer m.c.mu.Unlock()
	if m.c.was == nil {
		m.c.was = map[string][]uint64{}
	}
	m.c.primary, m.c.inUse = m.self, nil
	m.c.was[m.self] = append(m.c.was[m.self], epoch)
	return nil
}

// CountAckers waits for a copy that shows this epoch's row. Without the row
// there is nothing to show, so it can't return before RaiseFence.
func (m member) CountAckers(ctx context.Context, epoch uint64) ([]string, error) {
	for {
		m.c.mu.Lock()
		var set []string
		for _, n := range m.c.reachable(m.self) {
			if m.c.raised == epoch && !m.c.forked[n] {
				set = append(set, n)
			}
		}
		m.c.inUse = slices.Clone(set)
		m.c.mu.Unlock()
		if len(set) > 0 {
			return set, nil
		}
		if !sleep(ctx, 5*time.Millisecond) {
			return nil, errors.New("no copy shows this epoch's row")
		}
	}
}
func (m member) Ackers(_ context.Context, _ uint64, recorded []string) []string {
	m.c.mu.Lock()
	defer m.c.mu.Unlock()
	up := m.c.reachable(m.self)
	var use []string
	for _, n := range up {
		if slices.Contains(m.c.inUse, n) || slices.Contains(recorded, n) {
			use = append(use, n)
		}
	}
	if len(use) > 0 { // never empty: with nobody left to ack, writes stop
		m.c.inUse = use
	}
	if m.c.check != nil {
		m.c.check(m.c.inUse)
	}
	set := slices.Clone(m.c.inUse)
	for _, n := range up {
		if !slices.Contains(set, n) {
			set = append(set, n) // recorded first, used later
		}
	}
	return set
}
func (m member) Settle(context.Context, uint64) error { return nil }
func (m member) Yield(context.Context, uint64) error  { return nil }

// flakyDir fails the next n SetOwner or Frozen calls, like a call that lands on
// the dead etcd member.
type flakyDir struct {
	*dir
	fail       atomic.Int64
	failFrozen atomic.Int64
}

func (f *flakyDir) Frozen(ctx context.Context, id string) (bool, error) {
	if f.failFrozen.Add(-1) >= 0 {
		return false, context.DeadlineExceeded
	}
	return f.dir.Frozen(ctx, id)
}

func (f *flakyDir) SetOwner(ctx context.Context, id string, epoch uint64) error {
	if f.fail.Add(-1) >= 0 {
		return context.DeadlineExceeded
	}
	return f.dir.SetOwner(ctx, id, epoch)
}

type countServer struct {
	server
	n *atomic.Int64
}

func (s countServer) Serve(ctx context.Context, e uint64, cp CellCheckpoint) error {
	s.n.Add(1)
	return s.server.Serve(ctx, e, cp)
}

// With provider A gone, a cell in B survives a directory timeout, and later a
// restart of its writer: no takeover needs the lost copy. (v1.23 review: the
// second takeover was refused until A came back.)
func TestSecondTakeoverWithProviderDown(t *testing.T) {
	be := memory.New()
	seed := newLease(t, be, "A")
	tok, err := seed.Acquire(context.Background(), "cell/17/writer")
	if err != nil {
		t.Fatal(err)
	}
	_ = seed.Checkpoint(context.Background(), tok, mustJSON(CellCheckpoint{Ackers: []string{"B", "C"}}))
	_ = seed.Release(context.Background(), tok, worklease.ExitAbandoned)

	c := &cluster{down: map[string]bool{"A": true}, primary: "A"}
	d := &flakyDir{dir: &dir{home: "A", rev: 1}}
	d.fail.Store(2)
	var served atomic.Int64
	start := func(holder string) context.CancelFunc {
		o := New(Config{CellID: "17", Provider: "B", Gen: gen{}, Lease: newLease(t, be, holder), Ledger: cellDB{c: c},
			Promoter: member{c, "B"}, Dir: d, Server: countServer{n: &served}, Recorder: &rec{}, Log: slog.New(&logCount{})})
		o.every = 20 * time.Millisecond
		ctx, cancel := context.WithCancel(context.Background())
		go func() { _ = Supervise(ctx, o) }()
		return cancel
	}
	stop := start("B1")
	time.Sleep(time.Second)
	if served.Load() != 1 {
		t.Fatalf("served %d times after two directory timeouts: %v", served.Load(), c.log)
	}
	stop() // hours later, a deploy
	time.Sleep(200 * time.Millisecond)
	defer start("B2")()
	time.Sleep(time.Second)
	if served.Load() != 2 {
		t.Fatalf("the restarted writer never served: %v", c.log)
	}
}

// The copy that was the last primary holds everything, so it needs nobody's
// permission to reopen, only someone to acknowledge what comes next. (v1.24
// review: the cell stayed closed with two of three locations healthy.)
func TestLastPrimaryReopens(t *testing.T) {
	for name, after := range map[string]func(*cluster){
		// A rehome: B yielded, A promoted itself and was lost before its first
		// checkpoint. The record still names A and C.
		"the new home is lost before it served": func(c *cluster) { c.set("A", true) },
		// C fails, and A is back but has another history until it's repaired.
		"the only acknowledging copy fails": func(c *cluster) {
			c.set("C", true)
			c.mu.Lock()
			c.forked = map[string]bool{"A": true}
			c.mu.Unlock()
			time.AfterFunc(1300*time.Millisecond, func() { c.mu.Lock(); c.forked = nil; c.mu.Unlock() })
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			be, c := memory.New(), &cluster{down: map[string]bool{}, primary: "B"}
			var served atomic.Int64
			start := func(holder string) context.CancelFunc {
				o := New(Config{CellID: "17", Provider: "B", Gen: gen{}, Lease: newLease(t, be, holder), Ledger: cellDB{c: c},
					Promoter: member{c, "B"}, Dir: &dir{home: "B", rev: 1}, Server: countServer{n: &served}, Recorder: &rec{}, Log: slog.New(&logCount{})})
				o.every, o.stepLimit = 20*time.Millisecond, 200*time.Millisecond
				ctx, cancel := context.WithCancel(context.Background())
				go func() { _ = Supervise(ctx, o) }()
				return cancel
			}
			stop := start("B1")
			time.Sleep(300 * time.Millisecond)
			stop()
			time.Sleep(100 * time.Millisecond)
			after(c)
			defer start("B2")()
			time.Sleep(4500 * time.Millisecond)
			c.mu.Lock()
			defer c.mu.Unlock()
			if served.Load() != 2 || len(c.inUse) != 1 {
				t.Fatalf("served %d times, acks from %v, log %v: want B to reopen with the one good copy", served.Load(), c.inUse, c.log)
			}
		})
	}
}

// seen records what the takeover hands to the promoter.
type seen struct {
	steps
	got *[]CellCheckpoint
}

func (s seen) Detach(_ context.Context, _ uint64, l CellCheckpoint) error {
	*s.got = append(*s.got, l)
	return s.step("detach")
}
func (s seen) CatchUp(_ context.Context, _ uint64, l CellCheckpoint) error {
	*s.got = append(*s.got, l)
	return s.step("catch_up")
}

// flakyLease loses the answer of the next n checkpoints.
type flakyLease struct {
	worklease.Lease
	fail  atomic.Int64
	saved atomic.Value // the last checkpoint in the lease store
}

func (f *flakyLease) Checkpoint(ctx context.Context, tok worklease.Token, b []byte) error {
	if f.fail.Add(-1) >= 0 {
		return errors.New("etcdserver: request timed out")
	}
	f.saved.Store(string(b))
	return f.Lease.Checkpoint(ctx, tok, b)
}

// Two lost answers in a row, from the directory or the lease store, undo
// nothing: each step runs once and the cell opens, with the new epoch and its
// set already recorded. Detach and CatchUp both work from the last owner's
// record. (v1.24 review: a lost first checkpoint ran the whole takeover again,
// and no test noticed the other two.)
func TestLostAnswersUndoNothing(t *testing.T) {
	for _, where := range []string{"frozen", "first checkpoint", "set owner"} {
		be := memory.New()
		old := newLease(t, be, "old")
		tok, err := old.Acquire(context.Background(), "cell/17/writer")
		if err != nil {
			t.Fatal(err)
		}
		last := CellCheckpoint{LastSeq: 100, Epoch: 7, Ackers: []string{"B", "C"}}
		_ = old.Checkpoint(context.Background(), tok, mustJSON(last))
		_ = old.Release(context.Background(), tok, worklease.ExitAbandoned)

		d, l := &flakyDir{dir: &dir{home: "A", rev: 1}}, &flakyLease{Lease: newLease(t, be, "A")}
		switch where {
		case "frozen":
			d.failFrozen.Store(2)
		case "first checkpoint":
			l.fail.Store(2)
		case "set owner":
			d.fail.Store(2)
		}
		var mu sync.Mutex
		var calls []string
		var got []CellCheckpoint
		var served atomic.Int64
		var first CellCheckpoint // what the lease store holds when the cell opens
		opened := func() { s, _ := l.saved.Load().(string); _ = json.Unmarshal([]byte(s), &first) }
		o := New(Config{CellID: "17", Provider: "A", Gen: gen{}, Lease: l, Ledger: ledger{},
			Promoter: seen{steps{name: "A", mu: &mu, calls: &calls}, &got}, Dir: d, Server: checkServer{countServer{n: &served}, opened}, Recorder: &rec{}, Log: slog.New(&logCount{})})
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_ = o.Run(ctx)
		cancel()
		if first.Epoch != o.epoch || !slices.Equal(first.Ackers, []string{"C"}) {
			t.Fatalf("%s: the cell opened with %+v on record, at epoch %d", where, first, o.epoch)
		}
		if served.Load() != 1 || count(calls, "A:promote") != 1 || len(got) != 2 {
			t.Fatalf("%s: served %d times after %v", where, served.Load(), calls)
		}
		for _, g := range got {
			if g.Epoch != last.Epoch || !slices.Equal(g.Ackers, last.Ackers) {
				t.Fatalf("%s: the takeover worked from %+v, want the last owner's record %+v", where, g, last)
			}
		}
	}
}

// unsureLease reports an error for some checkpoints: every fifth isn't saved,
// and every one that shrinks the set is saved without an answer, after which the
// copy that left comes straight back.
type unsureLease struct {
	worklease.Lease
	c     *cluster
	n     int
	saved []string // the set in the lease store
}

func (u *unsureLease) Checkpoint(ctx context.Context, tok worklease.Token, b []byte) error {
	var cp CellCheckpoint
	if err := json.Unmarshal(b, &cp); err != nil {
		return err
	}
	u.n++
	if u.n > 1 && u.n%5 == 0 {
		return errors.New("etcdserver: request timed out")
	}
	shrank := len(cp.Ackers) < len(u.saved)
	if err := u.Lease.Checkpoint(ctx, tok, b); err != nil {
		return err
	}
	u.saved = cp.Ackers
	if shrank {
		u.c.set("B", false)
		return errors.New("etcdserver: request timed out")
	}
	return nil
}

// Whatever fails, the recorded set covers every copy whose acks count: from the
// first posting, while copies come and go, and when a checkpoint's answer is lost.
func TestRecordedSetCoversAckers(t *testing.T) {
	c := &cluster{down: map[string]bool{}, primary: "B"}
	l := &unsureLease{Lease: newLease(t, memory.New(), "A"), c: c}
	tok, err := l.Acquire(context.Background(), "cell/17/writer")
	if err != nil {
		t.Fatal(err)
	}
	// B served alone with C; now A takes over, and both B and C will ack.
	_ = l.Checkpoint(context.Background(), tok, mustJSON(CellCheckpoint{Ackers: []string{"C"}}))
	_ = l.Release(context.Background(), tok, worklease.ExitAbandoned)

	var bad atomic.Value
	two, one := 0, 0
	covered := func(use []string) {
		for _, n := range use {
			if !slices.Contains(l.saved, n) {
				bad.Store(fmt.Sprintf("PostgreSQL counts acks from %v, but the lease store says %v", use, l.saved))
			}
		}
		if len(use) != 2 {
			one++
		} else if two++; two%7 == 0 {
			c.down["B"] = true // the caller holds c.mu
		}
	}
	c.check = covered
	var served atomic.Int64
	o := New(Config{CellID: "17", Provider: "A", Gen: gen{}, Lease: l, Ledger: cellDB{c: c}, Promoter: member{c, "A"},
		Dir: &dir{home: "A", rev: 1}, Server: checkServer{countServer{n: &served}, func() { c.mu.Lock(); covered(c.inUse); c.mu.Unlock() }},
		Recorder: &rec{}, Log: slog.New(&logCount{})})
	o.every = time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = o.Run(ctx)
	if msg := bad.Load(); msg != nil {
		t.Fatal(msg)
	}
	if served.Load() != 1 || two < 50 || one < 20 {
		t.Fatalf("served %d; two copies acked %d times, one %d times: the test proved nothing", served.Load(), two, one)
	}
}

// checkServer looks at the set at the moment the cell opens.
type checkServer struct {
	countServer
	opened func()
}

func (s checkServer) Serve(ctx context.Context, e uint64, cp CellCheckpoint) error {
	s.opened()
	return s.countServer.Serve(ctx, e, cp)
}

// Whatever step of a takeover hangs, it gives up after its deadline, and the
// other provider's candidate takes the cell. (v1.24 review: three of them, all
// reads or writes of the cell's own database, had no deadline.)
func TestHungStepGivesWay(t *testing.T) {
	for _, at := range []string{"read_fence", "detach", "catch_up", "promote", "raise_fence", "count_ackers", "verify_tail"} {
		t.Run(at, func(t *testing.T) {
			t.Parallel()
			be := memory.New()
			var mu sync.Mutex
			var calls []string
			d := &dir{home: "A", rev: 1}
			mk := func(p string, prom Promoter, l Ledger) *Owner {
				o := New(Config{CellID: "17", Provider: p, Gen: gen{}, Lease: newLease(t, be, p), Ledger: l, Promoter: prom,
					Dir: d, Server: server{}, Recorder: &rec{}, Log: slog.New(&logCount{})})
				o.stepLimit = 500 * time.Millisecond
				return o
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			sa, sb := steps{name: "A", mu: &mu, calls: &calls}, steps{name: "B", mu: &mu, calls: &calls}
			go func() { _ = Supervise(ctx, mk("A", hung{sa, at}, hungLedger{at: at})) }()
			time.Sleep(100 * time.Millisecond)
			go func() { _ = Supervise(ctx, mk("B", sb, ledger{})) }()
			time.Sleep(3 * time.Second)
			mu.Lock()
			defer mu.Unlock()
			if count(calls, "B:promote") != 1 || count(calls, "A:detach") > 1 {
				t.Fatalf("%v: want A to give up once and B to take the cell", calls)
			}
		})
	}
}

// stall waits like a stalled disk: it stops only when it's told to.
func stall(ctx context.Context, here bool) error {
	if here {
		<-ctx.Done()
	}
	return ctx.Err()
}

type hung struct {
	steps
	at string
}

func (h hung) Detach(ctx context.Context, _ uint64, _ CellCheckpoint) error {
	return errors.Join(h.step("detach"), stall(ctx, h.at == "detach"))
}
func (h hung) CatchUp(ctx context.Context, _ uint64, _ CellCheckpoint) error {
	return errors.Join(h.step("catch_up"), stall(ctx, h.at == "catch_up"))
}
func (h hung) Promote(ctx context.Context, _ uint64) error {
	return errors.Join(h.step("promote"), stall(ctx, h.at == "promote"))
}
func (h hung) CountAckers(ctx context.Context, _ uint64) ([]string, error) {
	return []string{"C"}, stall(ctx, h.at == "count_ackers")
}

type hungLedger struct {
	ledger
	at string
}

func (h hungLedger) ReadFence(ctx context.Context, _ string) (uint64, error) {
	return 0, stall(ctx, h.at == "read_fence")
}
func (h hungLedger) RaiseFence(ctx context.Context, _ string, _ uint64) error {
	return stall(ctx, h.at == "raise_fence")
}
func (h hungLedger) VerifyFrom(ctx context.Context, cp CellCheckpoint, _ func()) (CellCheckpoint, error) {
	return cp, stall(ctx, h.at == "verify_tail")
}

// hungAckers stalls in the serving loop, not in the takeover.
type hungAckers struct{ steps }

func (hungAckers) Ackers(ctx context.Context, _ uint64, r []string) []string {
	<-ctx.Done()
	return r
}

// failingServer loses its database after a while.
type failingServer struct{ server }

func (failingServer) Serve(ctx context.Context, _ uint64, _ CellCheckpoint) error {
	sleep(ctx, 500*time.Millisecond)
	return errors.New("three batches in a row failed")
}

// A disk that stalls while the cell serves, under the call that keeps the
// acknowledging set, doesn't hold the cell: the owner still hears that Serve
// failed, and the other provider takes over. (v1.25: it never did.)
func TestHungAckersGivesWay(t *testing.T) {
	be := memory.New()
	var mu sync.Mutex
	var calls []string
	mk := func(p string, prom Promoter, s Server) *Owner {
		return New(Config{CellID: "17", Provider: p, Gen: gen{}, Lease: newLease(t, be, p), Ledger: ledger{}, Promoter: prom,
			Dir: &dir{home: "A", rev: 1}, Server: s, Recorder: &rec{}, Log: slog.New(&logCount{})})
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a := mk("A", hungAckers{steps{name: "A", mu: &mu, calls: &calls}}, failingServer{})
	b := mk("B", steps{name: "B", mu: &mu, calls: &calls}, server{})
	a.every, b.every = 200*time.Millisecond, 200*time.Millisecond
	go func() { _ = Supervise(ctx, a) }()
	time.Sleep(100 * time.Millisecond)
	go func() { _ = Supervise(ctx, b) }()
	time.Sleep(3 * time.Second)
	mu.Lock()
	defer mu.Unlock()
	if count(calls, "B:promote") != 1 {
		t.Fatalf("%v: want B to take the cell", calls)
	}
}

// longTail takes four step limits to read the log, but never stands still.
type longTail struct{ ledger }

func (longTail) VerifyFrom(ctx context.Context, cp CellCheckpoint, progress func()) (CellCheckpoint, error) {
	for i := 0; i < 20; i++ {
		if !sleep(ctx, 40*time.Millisecond) {
			return cp, ctx.Err()
		}
		progress()
	}
	return cp, nil
}

// A long verification isn't a hung one: a cell that has to read its whole
// ledger again still opens.
func TestLongVerificationFinishes(t *testing.T) {
	var mu sync.Mutex
	var calls []string
	var served atomic.Int64
	o := New(Config{CellID: "17", Provider: "A", Gen: gen{}, Lease: newLease(t, memory.New(), "A"), Ledger: longTail{},
		Promoter: steps{name: "A", mu: &mu, calls: &calls}, Dir: &dir{home: "A", rev: 1}, Server: countServer{n: &served}, Recorder: &rec{}, Log: slog.New(&logCount{})})
	o.stepLimit = 200 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := o.Run(ctx); served.Load() != 1 {
		t.Fatalf("served %d times: %v", served.Load(), err)
	}
}

// settling can't finish its first CHECKPOINT.
type settling struct {
	steps
	tries *atomic.Int64
}

func (s settling) Settle(ctx context.Context, _ uint64) error {
	if s.tries.Add(1) == 1 {
		<-ctx.Done()
		return ctx.Err()
	}
	return s.step("settle")
}

// drainServer notes how many CHECKPOINTs had been tried when it was told to stop.
type drainServer struct {
	server
	tries *atomic.Int64
	at    *atomic.Int64
}

func (s drainServer) Serve(ctx context.Context, e uint64, cp CellCheckpoint) error {
	err := s.server.Serve(ctx, e, cp)
	s.at.Store(s.tries.Load())
	return err
}

// The CHECKPOINT before a handoff runs while the cell serves. One that can't
// finish postpones the handoff and costs nothing. (v1.24 review: it ran inside
// the 5 s drain, so a slow one ended in a lease expiry.)
func TestSlowCheckpointPostponesHandoff(t *testing.T) {
	be, d := memory.New(), &dir{home: "B", rev: 1}
	var mu sync.Mutex
	var calls []string
	var tries, at atomic.Int64
	o := New(Config{CellID: "17", Provider: "A", Gen: gen{}, Lease: newLease(t, be, "A"), Ledger: ledger{},
		Promoter: settling{steps{name: "A", mu: &mu, calls: &calls}, &tries}, Dir: d, Server: drainServer{tries: &tries, at: &at}, Recorder: &rec{}, Log: slog.New(&logCount{})})
	o.settleFor = 300 * time.Millisecond
	time.AfterFunc(100*time.Millisecond, d.request)
	if err := o.Run(context.Background()); !errors.Is(err, errHandedOff) {
		t.Fatalf("Run: %v", err)
	}
	if tries.Load() != 2 || at.Load() != 2 || count(calls, "A:yield") != 1 {
		t.Fatalf("tries=%d, serving stopped after %d, calls=%v: want it to serve until the second CHECKPOINT", tries.Load(), at.Load(), calls)
	}
	next := newLease(t, be, "B")
	tok, err := next.Acquire(context.Background(), "cell/17/writer")
	if err != nil {
		t.Fatal(err)
	}
	if cp, _ := next.ReadCheckpoint(context.Background(), tok); cp.PrevExit != worklease.ExitFinished {
		t.Fatalf("PrevExit=%v, want finished", cp.PrevExit)
	}
}

// slowYield can't stop its primary in time.
type slowYield struct{ steps }

func (slowYield) Yield(ctx context.Context, _ uint64) error { <-ctx.Done(); return ctx.Err() }

// A clean shutdown that takes too long still gives the lease back at once, and
// says it wasn't clean. (v1.23 review: the successor waited for the TTL.)
func TestSlowYieldStillReleases(t *testing.T) {
	be := memory.New()
	var mu sync.Mutex
	var calls []string
	d := &dir{home: "B", rev: 1}
	o := New(Config{CellID: "17", Provider: "A", Gen: gen{}, Lease: newLease(t, be, "A"), Ledger: ledger{},
		Promoter: slowYield{steps{name: "A", mu: &mu, calls: &calls}}, Dir: d, Server: server{}, Recorder: &rec{}, Log: slog.New(&logCount{})})
	time.AfterFunc(200*time.Millisecond, d.request)
	start := time.Now()
	if err := o.Run(context.Background()); !errors.Is(err, errHandedOff) {
		t.Fatalf("Run: %v", err)
	}
	next := newLease(t, be, "B")
	tok, err := next.Acquire(context.Background(), "cell/17/writer")
	if err != nil {
		t.Fatalf("%v after the request, the lease is still held: %v", time.Since(start), err)
	}
	if cp, _ := next.ReadCheckpoint(context.Background(), tok); cp.PrevExit != worklease.ExitAbandoned {
		t.Fatalf("PrevExit=%v, want abandoned", cp.PrevExit)
	}
}

// refusingDir says a newer owner is already recorded.
type refusingDir struct{ *dir }

func (refusingDir) SetOwner(context.Context, string, uint64) error { return worklease.ErrFenced }

// An owner the directory refuses, or a cell frozen while the candidate was
// waiting for the lease, is never served.
func TestRefusedOwnerNeverServes(t *testing.T) {
	frozen := &dir{home: "A", rev: 1}
	frozen.freezes.Store(1)
	for name, tc := range map[string]struct {
		dir  Directory
		want error
	}{
		"newer owner recorded": {refusingDir{&dir{home: "A", rev: 1}}, worklease.ErrFenced},
		"cell frozen":          {frozen, ErrFrozen},
	} {
		var mu sync.Mutex
		var calls []string
		var served atomic.Int64
		o := New(Config{CellID: "17", Provider: "A", Gen: gen{}, Lease: newLease(t, memory.New(), "A"), Ledger: ledger{},
			Promoter: steps{name: "A", mu: &mu, calls: &calls}, Dir: tc.dir, Server: countServer{n: &served},
			Recorder: &rec{}, Log: slog.New(&logCount{})})
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := o.Run(ctx)
		cancel()
		if !errors.Is(err, tc.want) || served.Load() != 0 {
			t.Fatalf("%s: err=%v served=%d", name, err, served.Load())
		}
	}
}
