package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aetomala/worklease"
	"github.com/aetomala/worklease/backend"
	"github.com/aetomala/worklease/backend/memory"
)

// ---- fakes ----

type rec struct {
	mu                                                sync.Mutex
	applied                                           []uint64
	dups, unfillable, regressed, handedBack, poisoned int
}

func (r *rec) Applied(_, _ string, e Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e.TenantSeq != 0 {
		r.applied = append(r.applied, e.TenantSeq)
	} else {
		r.applied = append(r.applied, e.OutboxSeq)
	}
}
func (r *rec) Duplicate(_, _ string)           { r.mu.Lock(); r.dups++; r.mu.Unlock() }
func (r *rec) Backfilled(_, _ string, _ int)   {}
func (r *rec) CheckpointFailed(_, _ string)    {}
func (r *rec) GapUnfillable(_, _ string)       { r.mu.Lock(); r.unfillable++; r.mu.Unlock() }
func (r *rec) GapWaitExceeded(_, _ string)     {}
func (r *rec) SequenceRegressed(_, _ string)   { r.mu.Lock(); r.regressed++; r.mu.Unlock() }
func (r *rec) PoisonHeld(_, _ string)          { r.mu.Lock(); r.poisoned++; r.mu.Unlock() }
func (r *rec) HandedBack(_, _ string)          { r.mu.Lock(); r.handedBack++; r.mu.Unlock() }
func (r *rec) OutsideHome(_, _ string, _ bool) {}
func (r *rec) LeaseStoreError(_, _ string)     {}
func (r *rec) OwnerWatchError(_, _ string)     {}

// cgen is the consumer lease store's generation.
type cgen uint16

func (g cgen) Generation(context.Context) (uint16, error) { return uint16(g), nil }

// owners: home is one provider and never moves.
type owners struct{ provider string }

func (o owners) OwnerProvider(context.Context, string) (string, int64, error) {
	return o.provider, 1, nil
}
func (o owners) OwnerChanged(ctx context.Context, _ string, _ int64) <-chan struct{} {
	ch := make(chan struct{})
	go func() { <-ctx.Done(); close(ch) }()
	return ch
}

// logs delivers a fixed feed, then blocks; it records who subscribed last.
type logs struct {
	name   string
	mu     *sync.Mutex
	holder *string
	tenant *string
	feed   []Event
}

func (l logs) Subscribe(ctx context.Context, _, tenant string, _ uint64) (<-chan Event, <-chan error) {
	if l.mu != nil {
		l.mu.Lock()
		*l.holder = l.name
		if l.tenant != nil {
			*l.tenant = tenant
		}
		l.mu.Unlock()
	}
	ch := make(chan Event)
	go func() {
		for _, e := range l.feed {
			select {
			case ch <- e:
			case <-ctx.Done():
				return
			}
		}
	}()
	return ch, nil
}

// gaps serves rows by sequence number, or a fixed error.
type gaps struct {
	rows   map[uint64]Event
	err    error
	tenant bool
}

func (g gaps) Range(_ context.Context, _, _ string, from, to uint64) ([]Event, error) {
	if g.err != nil {
		return nil, g.err
	}
	var out []Event
	for s := from; s <= to; s++ {
		if e, ok := g.rows[s]; ok {
			out = append(out, e)
		}
	}
	return out, nil
}

// store is a stateful, fenced handler, like fraud's feature store.
type store struct {
	mu             sync.Mutex
	wm             uint64
	token          uint64 // the fence value this instance got
	partitionFence uint64 // the partition's fence row: Begin refuses a lower value
	calls          []string
}

var errStaleFence = errors.New("partition fence holds a higher value")

func (s *store) Begin(_ context.Context, _ string, fence uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if fence < s.partitionFence {
		return errStaleFence
	}
	s.partitionFence, s.token = fence, fence
	s.calls = append(s.calls, "begin")
	return nil
}
func (s *store) Position(context.Context, string) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, "position")
	return s.wm, nil
}
func (s *store) Apply(_ context.Context, e Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e.OutboxSeq > s.wm {
		s.wm = e.OutboxSeq
	}
	return nil
}

type nop struct{}

func (nop) Apply(context.Context, Event) error { return nil }

func newLease(t *testing.T, be backend.Backend, holder string) worklease.Lease {
	t.Helper()
	l, err := worklease.New(be, worklease.Config{TTL: time.Second, HolderID: holder})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func seed(t *testing.T, l worklease.Lease, workID string, p Position) {
	t.Helper()
	ctx := context.Background()
	tok, err := l.Acquire(ctx, workID)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(p)
	if err := l.Checkpoint(ctx, tok, b); err != nil {
		t.Fatal(err)
	}
	if err := l.Release(ctx, tok, worklease.ExitFinished); err != nil {
		t.Fatal(err)
	}
}

func readPos(t *testing.T, l worklease.Lease, workID string) Position {
	t.Helper()
	ctx := context.Background()
	tok, err := l.Acquire(ctx, workID)
	if err != nil {
		t.Fatal(err)
	}
	cp, err := l.ReadCheckpoint(ctx, tok)
	if err != nil {
		t.Fatal(err)
	}
	var p Position
	_ = json.Unmarshal(cp.State, &p)
	_ = l.Release(ctx, tok, worklease.ExitFinished)
	return p
}

func base(l worklease.Lease, lg Logs, g Gaps, h Handler, r Recorder) Config {
	return Config{Name: "fraud", CellID: "17", Provider: "A", Owners: owners{"A"}, Gen: cgen(1), Lease: l, Logs: lg,
		Gaps: g, Handler: h, Recorder: r, Every: 50 * time.Millisecond, Renew: 300 * time.Millisecond,
		HomePoll: 100 * time.Millisecond, RemotePoll: 300 * time.Millisecond,
		HandBackAfter: 300 * time.Millisecond, Cooldown: time.Second}
}

func runFor(c *Consumer, d time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	return c.Run(ctx)
}

func ev(seq, epoch uint64) Event {
	return Event{EventID: "e", Kind: "posting.committed", OutboxSeq: seq, Epoch: epoch}
}

func equal(a []uint64, from, to uint64) bool {
	if uint64(len(a)) != to-from+1 {
		return false
	}
	for i, v := range a {
		if v != from+uint64(i) {
			return false
		}
	}
	return true
}

// ---- tests ----

// A provider loss: the lost instance checkpointed 4; the new owner sees 5, then
// 12–14 from the new owner's log, backfills 6–11, and ends at 14, epoch 2.
func TestFailoverBackfill(t *testing.T) {
	l := newLease(t, memory.New(), "B")
	seed(t, l, "consumer/fraud/cell/17", Position{Applied: 4, Epoch: 1})
	rows := map[uint64]Event{}
	for s := uint64(6); s <= 11; s++ {
		rows[s] = ev(s, 1)
	}
	r := &rec{}
	feed := []Event{ev(5, 1), ev(12, 2), ev(13, 2), ev(14, 2)}
	_ = runFor(New(base(l, logs{feed: feed}, gaps{rows: rows}, nop{}, r)), 500*time.Millisecond)
	if !equal(r.applied, 5, 14) {
		t.Fatalf("applied %v, want 5..14 once, in order", r.applied)
	}
	if p := readPos(t, l, "consumer/fraud/cell/17"); p.Applied != 14 || p.Epoch != 2 {
		t.Fatalf("checkpoint %+v, want 14 at epoch 2", p)
	}
}

// A store whose replica lags the checkpoint resumes at its own watermark, and
// gets the fencing token before its position is read.
func TestLaggingReplicaFenced(t *testing.T) {
	l := newLease(t, memory.New(), "B")
	seed(t, l, "consumer/fraud/cell/17", Position{Applied: 5005, Epoch: 3})
	rows := map[uint64]Event{}
	for s := uint64(4991); s <= 5011; s++ {
		rows[s] = ev(s, 3)
	}
	st := &store{wm: 4990}
	r := &rec{}
	feed := []Event{ev(5012, 4), ev(5013, 4), ev(5014, 4)}
	_ = runFor(New(base(l, logs{feed: feed}, gaps{rows: rows}, st, r)), 500*time.Millisecond)
	if !equal(r.applied, 4991, 5014) {
		t.Fatalf("applied %d events from %v, want 4991..5014", len(r.applied), r.applied[:1])
	}
	if len(st.calls) < 2 || st.calls[0] != "begin" || st.calls[1] != "position" || st.token == 0 {
		t.Fatalf("calls %v token %d: want begin (with a token) before position", st.calls, st.token)
	}
}

// The hand-back reaches the home candidate: the releasing instance stays out of
// the race for Cooldown. (Without it, the releaser won 40 of 40 in the v1.13 review.)
func TestHandBackGoesHome(t *testing.T) {
	home := 0
	const trials = 8
	for i := 0; i < trials; i++ {
		be := memory.New()
		var mu sync.Mutex
		holder := ""
		mk := func(name, provider string) *Consumer {
			c := base(newLease(t, be, name), logs{name: name, mu: &mu, holder: &holder}, gaps{}, nop{}, &rec{})
			c.Provider = provider
			return New(c)
		}
		ctx, cancel := context.WithCancel(context.Background())
		r, h := mk("R", "B"), mk("H", "A") // the cell is served in A
		go func() { _ = Supervise(ctx, r) }()
		time.Sleep(150 * time.Millisecond)
		go func() { _ = Supervise(ctx, h) }()
		time.Sleep(1500 * time.Millisecond)
		mu.Lock()
		if holder == "H" {
			home++
		}
		mu.Unlock()
		cancel()
	}
	if home != trials {
		t.Fatalf("home candidate held the cell after hand-back in %d of %d trials", home, trials)
	}
}

// A re-flip that restarted the sequence: a number below the position from a
// newer epoch pages and holds; a true duplicate from the same epoch is dropped.
func TestSequenceRegressionPages(t *testing.T) {
	l := newLease(t, memory.New(), "B")
	seed(t, l, "consumer/fraud/cell/17", Position{Applied: 50000, Epoch: 7})
	r := &rec{}
	feed := []Event{ev(49999, 7), ev(1, 9), ev(2, 9)}
	err := runFor(New(base(l, logs{feed: feed}, gaps{}, nop{}, r)), 400*time.Millisecond)
	if !errors.Is(err, ErrSequenceRegressed) || r.regressed != 1 || r.dups != 1 || len(r.applied) != 0 {
		t.Fatalf("err=%v regressed=%d dups=%d applied=%v", err, r.regressed, r.dups, r.applied)
	}
}

// An outside per-bank consumer reads its tenant's stream by tenant_seq, and its
// gap ranges are complete without seeing another tenant's rows.
func TestTenantStream(t *testing.T) {
	l := newLease(t, memory.New(), "B")
	var mu sync.Mutex
	holder, tenant := "", ""
	tev := func(ts, os uint64) Event {
		return Event{EventID: "e", Tenant: "bank-x", TenantSeq: ts, OutboxSeq: os, Epoch: 1}
	}
	feed := []Event{tev(1, 10), tev(2, 11), tev(5, 40)}
	rows := map[uint64]Event{3: tev(3, 23), 4: tev(4, 31)}
	r := &rec{}
	c := base(l, logs{name: "B", mu: &mu, holder: &holder, tenant: &tenant, feed: feed}, gaps{rows: rows}, nop{}, r)
	c.Tenant = "bank-x"
	_ = runFor(New(c), 400*time.Millisecond)
	if !equal(r.applied, 1, 5) || tenant != "bank-x" {
		t.Fatalf("applied %v from stream %q, want tenant_seq 1..5 from bank-x", r.applied, tenant)
	}
}

// A gap server that says the rows don't exist: page once, hold the lease, and
// leave the checkpoint at the last applied event.
func TestGapUnfillableHolds(t *testing.T) {
	l := newLease(t, memory.New(), "B")
	seed(t, l, "consumer/fraud/cell/17", Position{Applied: 2, Epoch: 1})
	r := &rec{}
	start := time.Now()
	err := runFor(New(base(l, logs{feed: []Event{ev(3, 1), ev(9, 1)}}, gaps{err: ErrNoSuchRows}, nop{}, r)), 400*time.Millisecond)
	if !errors.Is(err, ErrNoSuchRows) || r.unfillable != 1 || time.Since(start) < 350*time.Millisecond {
		t.Fatalf("err=%v unfillable=%d returned after %v: want a hold until cancelled", err, r.unfillable, time.Since(start))
	}
	if p := readPos(t, l, "consumer/fraud/cell/17"); p.Applied != 3 {
		t.Fatalf("checkpoint %d, want 3", p.Applied)
	}
}

// A stale instance can't write: a partition fence already raised by a newer
// lease (here a later lease-store generation) refuses Begin, and nothing is applied.
func TestStaleFenceRefused(t *testing.T) {
	l := newLease(t, memory.New(), "B")
	st := &store{wm: 10, partitionFence: 2 << 48}
	r := &rec{}
	err := runFor(New(base(l, logs{feed: []Event{ev(11, 1)}}, gaps{}, st, r)), 300*time.Millisecond)
	if !errors.Is(err, errStaleFence) || len(r.applied) != 0 {
		t.Fatalf("err=%v applied=%v: want the stale fence refused before any apply", err, r.applied)
	}
}

// The fence value carries the consumer lease store's generation, so a restored
// store's lower tokens still fence above everything before the restore.
func TestFenceCarriesGeneration(t *testing.T) {
	l := newLease(t, memory.New(), "B")
	st := &store{wm: 10}
	c := base(l, logs{}, gaps{}, st, &rec{})
	c.Gen = cgen(3)
	_ = runFor(New(c), 200*time.Millisecond)
	if st.token>>48 != 3 || st.token&(1<<48-1) == 0 {
		t.Fatalf("fence %#x: want generation 3 in the top bits and the token below", st.token)
	}
}

// downOwners: the directory is unreachable; OwnerChanged closes at once, as
// its contract says it does on a watch error.
type downOwners struct{ reads atomic.Int64 }

func (d *downOwners) OwnerProvider(context.Context, string) (string, int64, error) {
	d.reads.Add(1)
	return "", 0, errors.New("etcdserver: no leader")
}
func (d *downOwners) OwnerChanged(context.Context, string, int64) <-chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

// A directory outage doesn't make a holder spin. (v1.16 review: 184,695
// reads in 1 s from one instance.) Reads back off from 100 ms to 5 s.
func TestOwnersOutageNoSpin(t *testing.T) {
	l := newLease(t, memory.New(), "B")
	d := &downOwners{}
	c := base(l, logs{}, gaps{}, nop{}, &rec{})
	c.Owners = d
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = Supervise(ctx, New(c))
	if n := d.reads.Load(); n > 12 {
		t.Fatalf("%d directory reads in 2 s: want a few, backing off", n)
	}
}

// moving owners: home can change, and OwnerChanged honours afterRev.
type movOwners struct {
	mu   sync.Mutex
	home string
	rev  int64
	fire []func()
}

func (o *movOwners) OwnerProvider(context.Context, string) (string, int64, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.home, o.rev, nil
}
func (o *movOwners) OwnerChanged(ctx context.Context, _ string, afterRev int64) <-chan struct{} {
	o.mu.Lock()
	defer o.mu.Unlock()
	ch := make(chan struct{})
	var once sync.Once
	closeIt := func() { once.Do(func() { close(ch) }) }
	if afterRev != 0 && o.rev > afterRev {
		closeIt()
		return ch
	}
	o.fire = append(o.fire, closeIt)
	go func() { <-ctx.Done(); closeIt() }()
	return ch
}
func (o *movOwners) set(h string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.home, o.rev = h, o.rev+1
	for _, f := range o.fire {
		f()
	}
	o.fire = nil
}

// A holder outside home whose home then moves to it doesn't hand back: the
// watch re-arms and the hand-back timer stops.
func TestHomeMovesToHolder(t *testing.T) {
	l := newLease(t, memory.New(), "R")
	o := &movOwners{home: "A", rev: 1}
	r := &rec{}
	c := base(l, logs{}, gaps{}, nop{}, r)
	c.Owners, c.Provider = o, "B"
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	go func() { time.Sleep(100 * time.Millisecond); o.set("B") }()
	_ = Supervise(ctx, New(c))
	if r.handedBack != 0 {
		t.Fatalf("handed back %d times after home moved to the holder", r.handedBack)
	}
}

// With nobody at home, the releasing instance gets the cell straight back, so
// each later hand-back waits twice as long instead of churning every interval.
func TestHandBackBacksOffWithoutHome(t *testing.T) {
	l := newLease(t, memory.New(), "R")
	r := &rec{}
	c := base(l, logs{}, gaps{}, nop{}, r)
	c.Provider, c.HandBackAfter, c.Cooldown = "B", 150*time.Millisecond, 50*time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	_ = Supervise(ctx, New(c))
	// Fixed interval: a hand-back every ~200 ms, ~7 in 1.5 s.
	// Doubling: 150 + 50 + 300 + 50 + 600 ms, then the next is due at 2.35 s: 3.
	if r.handedBack < 2 || r.handedBack > 4 {
		t.Fatalf("%d hand-backs in 1.5 s: want ~3, each interval doubling", r.handedBack)
	}
}

// A quiet tenant's lost tail shows on the next head marker, with no later event.
func TestHeadMarkerExposesTail(t *testing.T) {
	l := newLease(t, memory.New(), "B")
	seed(t, l, "consumer/fraud/cell/17/tenant/bank-x", Position{Applied: 3, Epoch: 1})
	tev := func(ts uint64) Event {
		return Event{EventID: "e", Kind: "posting.committed", Tenant: "bank-x", TenantSeq: ts, Epoch: 1}
	}
	head := Event{Kind: HeadKind, Tenant: "bank-x", TenantSeq: 5, Epoch: 1}
	r := &rec{}
	c := base(l, logs{feed: []Event{head}}, gaps{rows: map[uint64]Event{4: tev(4), 5: tev(5)}}, nop{}, r)
	c.Tenant = "bank-x"
	_ = runFor(New(c), 300*time.Millisecond)
	if !equal(r.applied, 4, 5) {
		t.Fatalf("applied %v, want 4..5 from the head marker alone", r.applied)
	}
}

// countGaps records the largest range asked of the gap server.
type countGaps struct {
	mu       sync.Mutex
	calls    int
	maxRange uint64
}

func (g *countGaps) Range(_ context.Context, _, _ string, from, to uint64) ([]Event, error) {
	g.mu.Lock()
	g.calls++
	g.maxRange = max(g.maxRange, to-from+1)
	g.mu.Unlock()
	out := make([]Event, 0, to-from+1)
	for s := from; s <= to; s++ {
		out = append(out, ev(s, 1))
	}
	return out, nil
}

// A long gap is fetched a page at a time, never in one call.
func TestLongGapPaged(t *testing.T) {
	l := newLease(t, memory.New(), "B")
	g := &countGaps{}
	r := &rec{}
	_ = runFor(New(base(l, logs{feed: []Event{ev(25001, 1)}}, g, nop{}, r)), 2*time.Second)
	if !equal(r.applied, 1, 25001) || g.calls != 3 || g.maxRange > 10000 {
		t.Fatalf("applied %d, %d calls, largest %d: want 25,001 in 3 pages of at most 10,000", len(r.applied), g.calls, g.maxRange)
	}
}

// slow takes a millisecond per event.
type slow struct{ n atomic.Int64 }

func (s *slow) Apply(context.Context, Event) error {
	time.Sleep(time.Millisecond)
	s.n.Add(1)
	return nil
}

// ckptLease counts checkpoints.
type ckptLease struct {
	worklease.Lease
	n atomic.Int64
}

func (c *ckptLease) Checkpoint(ctx context.Context, t worklease.Token, b []byte) error {
	c.n.Add(1)
	return c.Lease.Checkpoint(ctx, t, b)
}

// A gap that takes seconds to apply doesn't stop the housekeeping: checkpoints
// keep going, and an instance outside home hands the cell back part-way, at the
// exact position it reached.
func TestLongGapKeepsHousekeeping(t *testing.T) {
	l := &ckptLease{Lease: newLease(t, memory.New(), "R")}
	h, r := &slow{}, &rec{}
	c := base(l, logs{feed: []Event{ev(5000, 1)}}, &countGaps{}, h, r) // over 5 s of backfill
	c.Provider = "B"                                                   // home is A: the hand-back is due after 300 ms
	err := runFor(New(c), 3*time.Second)
	n := uint64(h.n.Load())
	if !errors.Is(err, ErrHandedBack) || n == 0 || n >= 4999 || l.n.Load() < 3 {
		t.Fatalf("err=%v after %d events and %d checkpoints: want a hand-back part-way, with checkpoints", err, n, l.n.Load())
	}
	if p := readPos(t, l, "consumer/fraud/cell/17"); p.Applied != n {
		t.Fatalf("checkpoint %d, want %d", p.Applied, n)
	}
}

// poison can't apply event 5.
type poison struct{ tries atomic.Int64 }

func (p *poison) Apply(_ context.Context, e Event) error {
	if e.OutboxSeq != 5 {
		return nil
	}
	p.tries.Add(1)
	return fmt.Errorf("%w: unknown account class", ErrPoison)
}

// A poison event is neither skipped nor passed around: one try, one page, and
// the cell is held with the checkpoint just before it.
func TestPoisonHolds(t *testing.T) {
	l := newLease(t, memory.New(), "B")
	p, r := &poison{}, &rec{}
	feed := []Event{ev(1, 1), ev(2, 1), ev(3, 1), ev(4, 1), ev(5, 1), ev(6, 1)}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = Supervise(ctx, New(base(l, logs{feed: feed}, gaps{}, p, r)))
	if p.tries.Load() != 1 || r.poisoned != 1 || !equal(r.applied, 1, 4) {
		t.Fatalf("tried %d times, paged %d, applied %v: want one try, one page, 1..4", p.tries.Load(), r.poisoned, r.applied)
	}
	if p := readPos(t, l, "consumer/fraud/cell/17"); p.Applied != 4 {
		t.Fatalf("checkpoint %d, want 4", p.Applied)
	}
}
