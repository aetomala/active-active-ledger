// Package consumer runs one downstream consumer (notifications, fraud, live
// push, an outside team's client) for one ledger cell. One instance per
// (consumer, cell) holds a worklease lease; its checkpoint is the last
// sequence number it applied and the newest writer epoch it has seen.
//
// Seven properties, each from one mechanism:
//   - Never miss an event: the sequence is gap-free (outbox_seq per cell, or
//     tenant_seq per (cell, tenant)), so a jump is visible on the next event,
//     and a head marker on every topic every few seconds names the last number
//     published, so a lost tail shows even when no later event comes. Missing
//     rows are fetched from the cell's own outbox (cell/<id>/gaps), a page at
//     a time, instead of waited for.
//   - Never depend on one provider's log: the subscription reads every serving
//     provider's log; a duplicate is the same number seen twice and is dropped.
//   - Never mistake a reset for a duplicate: a new owner never reuses a number,
//     so a number at or below the position from a newer epoch pages and holds.
//   - Never skip what a stateful handler hasn't seen: a handler that keeps its
//     own state reports its watermark, and the run starts from the lower of
//     that and the etcd checkpoint. It also gets the fence value before
//     anything else, so its store can refuse a fenced instance.
//   - Run at home: candidates watch where the consumer's home is and poll fast
//     there; a holder elsewhere hands the cell back after HandBackAfter and
//     stays out of the race for Cooldown, so the home candidate wins.
//   - Never spin on a broken directory: a failed read keeps the last known
//     home and retries after a growing delay.
//   - At-least-once only inside the checkpoint window: Handler.Apply must be
//     idempotent by EventID (worklease's stated limit, §4.2).
package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/aetomala/worklease"
)

// Event is one outbox row as a cell's relay publishes it, or a head marker.
type Event struct {
	EventID   string // UUIDv5(txn_id, cell + ":" + kind): unique per event, never txn_id alone
	TxnID     string // the join key; correlates a cross-cell transfer's events in two cells
	Kind      string // from the closed list in §5.8, or HeadKind
	Tenant    string // every event names its tenant (§5.8 contract)
	CellID    string
	OutboxSeq uint64 // gap-free per cell, assigned only by the cell's writer
	TenantSeq uint64 // gap-free per (cell, tenant), assigned by the same writer loop
	Epoch     uint64 // epoch of the writer that wrote the row; republished rows keep it
	Payload   []byte
}

// HeadKind marks a head marker, not an outbox row. The relay publishes one on
// every topic every few seconds, carrying the last number it has published
// there (OutboxSeq on a cell topic, TenantSeq on a tenant topic). A head above
// the position is a gap and is filled like any other; a marker is never applied.
const HeadKind = "stream.head"

// Logs subscribes to one cell in every serving provider's log and merges them.
// tenant "" is the cell stream (every tenant, by outbox_seq, needs an
// all-tenant grant); otherwise the tenant's stream (by tenant_seq). Losing one
// provider's log is not an error; it reports an error only when none can be
// read. The implementation maps sequence numbers to each log's offsets. The
// relay advances its high-water mark only after every topic for a row has
// acknowledged it, so a relay crash re-publishes rows, which are dropped here
// as duplicates, rather than losing one topic's copy.
type Logs interface {
	Subscribe(ctx context.Context, cellID, tenant string, from uint64) (<-chan Event, <-chan error)
}

// Gaps reads rows [from, to] through cell/<id>/gaps: by outbox_seq for the cell
// stream, by tenant_seq for a tenant's. ErrNotYetPublished means retry;
// ErrNoSuchRows means the sequence is broken.
type Gaps interface {
	Range(ctx context.Context, cellID, tenant string, from, to uint64) ([]Event, error)
}

// Owners says where this consumer's home is now, with the revision it read.
// For a stateful consumer it is the provider that holds its state's writable
// copy (fraud: the cell's partition); for the others, the provider that serves
// the cell (the directory's owner). OwnerChanged is closed on the first change
// after afterRev (0: after now), on a watch error, or when ctx is done.
type Owners interface {
	OwnerProvider(ctx context.Context, cellID string) (provider string, rev int64, err error)
	OwnerChanged(ctx context.Context, cellID string, afterRev int64) <-chan struct{}
}

// GenerationSource reads the consumer lease store's generation, written into
// the store itself when it is created or restored, as §4.2 does for the
// writer's. A restored store's tokens start lower, and the generation keeps
// every fence value above the old ones.
type GenerationSource interface {
	Generation(ctx context.Context) (uint16, error)
}

var (
	ErrNotYetPublished   = errors.New("gap rows not yet published")
	ErrNoSuchRows        = errors.New("gap rows do not exist")
	ErrGapUnfilled       = errors.New("gap server returned an incomplete range")
	ErrGapStuck          = errors.New("gap rows still not published after the wait limit")
	ErrSequenceRegressed = errors.New("a newer epoch reused a sequence number at or below the position")
	ErrHandedBack        = errors.New("handed the cell back to a candidate at home")

	errOwnerChanged = errors.New("the consumer's home changed while waiting: re-poll")
	errLeaseStore   = errors.New("consumer lease store unavailable")
)

const (
	gapWaitLimit = 30 * time.Second // "not yet published" longer than this is not normal
	gapPage      = 10_000           // rows per gap-server call, so a long gap is never loaded at once
	maxHandBack  = time.Hour        // the hand-back interval doubles up to this while nobody at home takes the cell
)

// Handler applies one event. It must be idempotent by EventID.
type Handler interface {
	Apply(ctx context.Context, e Event) error
}

// Positioned is implemented by a handler that keeps its own state. Position
// returns the last sequence number its state holds for the cell (fraud: the
// watermark committed with the features). Run never starts above it.
type Positioned interface {
	Position(ctx context.Context, cellID string) (uint64, error)
}

// Fenced is implemented by a handler whose store fences writers itself. Begin
// gets the fence value (the lease store's generation × 2^48 + the lease's
// token) before Position and before any Apply. The store raises its
// per-partition fence to it and refuses writes with a lower one, as cell_fence
// does for the ledger (§4.3). Begin also handles a provider loss: if the
// partition's writable copy has been unreachable for 5 s and the directory
// shows the cell served in this instance's provider, it promotes the local
// replica, raises its fence and records the partition's new provider, so the
// lost copy can only rejoin as a replica (design §5.8). Store calls time out
// at 2 s, well inside the lease window.
type Fenced interface {
	Begin(ctx context.Context, cellID string, fence uint64) error
}

// Recorder keeps metrics out of the control flow.
type Recorder interface {
	Applied(consumer, cell string, e Event)
	Duplicate(consumer, cell string)                 // consumer_duplicate_events_total
	Backfilled(consumer, cell string, n int)         // consumer_backfilled_events_total
	CheckpointFailed(consumer, cell string)          // consumer_checkpoint_failures_total
	GapUnfillable(consumer, cell string)             // consumer_gap_unfillable_total: pages
	GapWaitExceeded(consumer, cell string)           // consumer_gap_wait_exceeded_total: warns
	SequenceRegressed(consumer, cell string)         // consumer_sequence_regressed_total: pages
	HandedBack(consumer, cell string)                // consumer_handbacks_total
	OutsideHome(consumer, cell string, outside bool) // consumer_leases_outside_home
	LeaseStoreError(consumer, cell string)           // consumer_lease_store_errors_total
	OwnerWatchError(consumer, cell string)           // consumer_owner_watch_errors_total
}

// Position is the checkpoint.
type Position struct {
	Applied uint64 `json:"applied"` // last sequence number applied
	Epoch   uint64 `json:"epoch"`   // newest writer epoch among applied events
}

type Config struct {
	Name, CellID  string
	Tenant        string // "" for the cell stream; a tenant ID for that tenant's stream
	Provider      string // where this instance runs
	Owners        Owners
	Gen           GenerationSource
	Lease         worklease.Lease
	Logs          Logs
	Gaps          Gaps
	Handler       Handler
	Recorder      Recorder
	Every         time.Duration // checkpoint interval: 1 s for notifications, 5 s otherwise
	Renew         time.Duration // 3 s against a 10 s TTL, as the cell writer
	HomePoll      time.Duration // 1 s at home
	RemotePoll    time.Duration // 3 s elsewhere
	HandBackAfter time.Duration // 5 min held outside home, then hand back
	Cooldown      time.Duration // 10 s out of the race after a hand-back: longer than any poll
}

type Consumer struct {
	c        Config
	handBack time.Duration // current hand-back interval
	waited   time.Duration // how long the last acquire waited
}

func New(c Config) *Consumer { return &Consumer{c: c, handBack: c.HandBackAfter} }

// seq is the number this consumer orders by.
func (k *Consumer) seq(e Event) uint64 {
	if k.c.Tenant != "" {
		return e.TenantSeq
	}
	return e.OutboxSeq
}

// fenceOf folds the consumer lease store's generation into the token, as
// epochOf does for the writer (§4.2).
func fenceOf(gen uint16, token uint64) (uint64, error) {
	if gen >= 1<<15 || token >= 1<<48 {
		return 0, fmt.Errorf("generation %d, token %d: out of range for a signed 64-bit fence", gen, token)
	}
	return uint64(gen)<<48 | token, nil
}

// acquire waits for the lease with the poll interval for this instance's role,
// and starts over if the consumer's home changes meanwhile: worklease fixes
// the poll interval for the whole wait. The home is read first and watched
// from that revision, so a change between the two isn't missed. If the
// directory can't answer, it polls as a remote candidate and doesn't watch,
// so a broken directory can't make it re-enter in a loop.
func (k *Consumer) acquire(ctx context.Context, workID string) (worklease.Token, error) {
	c := k.c
	poll, rev, watch := c.RemotePoll, int64(0), false
	if p, r, err := c.Owners.OwnerProvider(ctx, c.CellID); err == nil {
		rev, watch = r, true
		if p == c.Provider {
			poll = c.HomePoll
		}
	} else {
		c.Recorder.OwnerWatchError(c.Name, c.CellID)
	}
	acqCtx, stopWait := context.WithCancel(ctx)
	defer stopWait()
	if watch {
		moved := c.Owners.OwnerChanged(acqCtx, c.CellID, rev)
		go func() {
			select {
			case <-moved:
				stopWait()
			case <-acqCtx.Done():
			}
		}()
	}
	start := time.Now()
	tok, err := c.Lease.Acquire(acqCtx, workID, worklease.WithWaitForLease(), worklease.WithPollInterval(poll))
	k.waited = time.Since(start)
	changed := acqCtx.Err() != nil && ctx.Err() == nil
	if err != nil {
		switch {
		case changed:
			return worklease.Token{}, errOwnerChanged
		case ctx.Err() != nil:
			return worklease.Token{}, ctx.Err()
		}
		return worklease.Token{}, fmt.Errorf("acquire %s: %w", workID, errors.Join(errLeaseStore, err))
	}
	return tok, nil
}

// Run consumes the cell until ctx is cancelled (ExitFinished), the cell is
// handed back (ExitFinished, then ErrHandedBack), or something fails
// (ExitAbandoned, checkpoint at the last applied event). Call it through
// Supervise. A broken or regressed sequence is the exception: Run holds the
// lease and pages instead of releasing, so no successor repeats the failure.
func (k *Consumer) Run(ctx context.Context) error {
	c := k.c
	workID := "consumer/" + c.Name + "/cell/" + c.CellID
	if c.Tenant != "" {
		workID += "/tenant/" + c.Tenant
	}
	gen, err := c.Gen.Generation(ctx) // from the lease store itself, never local config
	if err != nil {
		return fmt.Errorf("read consumer lease-store generation: %w", errors.Join(errLeaseStore, err))
	}
	tok, err := k.acquire(ctx, workID)
	if err != nil {
		return err
	}
	prior, err := c.Lease.ReadCheckpoint(ctx, tok)
	if err != nil {
		if errors.Is(err, worklease.ErrFenced) {
			return err
		}
		// A lease-store blip right after Acquire: give the lease back now
		// rather than leave it to lapse by TTL.
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return errors.Join(errLeaseStore, err, c.Lease.Release(rctx, tok, worklease.ExitAbandoned))
	}
	var pos Position
	if prior.State != nil {
		if err := json.Unmarshal(prior.State, &pos); err != nil {
			return fmt.Errorf("decode checkpoint: %w", err)
		}
	}
	renewCtx, stop := c.Lease.StartRenewal(ctx, tok, worklease.WithRenewalInterval(c.Renew))
	defer stop()

	// The store's fence first, so nothing this instance writes can land after a
	// successor's Begin; then its position, read after the fence is raised.
	if f, ok := c.Handler.(Fenced); ok {
		fence, err := fenceOf(gen, tok.FencingToken())
		if err == nil {
			err = f.Begin(renewCtx, c.CellID, fence)
		}
		if err != nil {
			return k.finish(ctx, renewCtx, stop, tok, pos, fmt.Errorf("handler begin: %w", err))
		}
	}
	if p, ok := c.Handler.(Positioned); ok {
		hp, err := p.Position(renewCtx, c.CellID)
		if err != nil {
			return k.finish(ctx, renewCtx, stop, tok, pos, fmt.Errorf("handler position: %w", err))
		}
		if hp < pos.Applied {
			pos.Applied = hp
		}
	}

	next := pos.Applied + 1
	maxEpoch := pos.Epoch
	// A checkpoint written before positions carried an epoch decodes as epoch 0.
	// Treat that as unknown until the first apply, so a republished duplicate
	// isn't mistaken for a regressed sequence.
	epochKnown := pos.Epoch != 0 || pos.Applied == 0
	at := func() Position { return Position{Applied: next - 1, Epoch: maxEpoch} }
	events, errs := c.Logs.Subscribe(renewCtx, c.CellID, c.Tenant, next)
	tick := time.NewTicker(c.Every)
	defer tick.Stop()

	// Hand-back: watch where home is; held elsewhere for k.handBack, give it back.
	var (
		handBack   <-chan time.Time
		handTimer  *time.Timer
		stopWatch  = func() {}
		ownerMoved <-chan struct{}
		rearm      <-chan time.Time
		watchDelay time.Duration
	)
	// watch reads home and watches it from that revision. A failed read keeps
	// the last known home and the hand-back timer, and tries again after a
	// growing delay (100 ms doubling to 5 s); a watch that closes is re-armed no
	// sooner than 100 ms. Either way a broken directory can't make this spin.
	watch := func() {
		stopWatch()
		ownerMoved, rearm = nil, nil
		p, rev, err := c.Owners.OwnerProvider(renewCtx, c.CellID)
		if err != nil {
			c.Recorder.OwnerWatchError(c.Name, c.CellID)
			watchDelay = min(max(2*watchDelay, 100*time.Millisecond), 5*time.Second)
			rearm = time.After(watchDelay)
			return
		}
		watchDelay = 0
		wctx, cancel := context.WithCancel(renewCtx)
		stopWatch = cancel
		ownerMoved = c.Owners.OwnerChanged(wctx, c.CellID, rev)
		outside := p != c.Provider
		switch {
		case outside && handTimer == nil:
			handTimer = time.NewTimer(k.handBack)
			handBack = handTimer.C
		case !outside && handTimer != nil:
			handTimer.Stop()
			handTimer, handBack = nil, nil
		}
		c.Recorder.OutsideHome(c.Name, c.CellID, outside)
	}
	watch()
	defer func() {
		stopWatch()
		if handTimer != nil {
			handTimer.Stop()
		}
		c.Recorder.OutsideHome(c.Name, c.CellID, false)
	}()

	hold := func(err error) error {
		<-renewCtx.Done() // until an operator cancels ctx, or the lease is lost
		return k.finish(ctx, renewCtx, stop, tok, at(), err)
	}
	apply := func(e Event) error {
		if err := c.Handler.Apply(renewCtx, e); err != nil {
			return fmt.Errorf("apply %s seq %d: %w", e.Kind, k.seq(e), err)
		}
		c.Recorder.Applied(c.Name, c.CellID, e)
		next++
		maxEpoch, epochKnown = max(maxEpoch, e.Epoch), true
		return nil
	}
	// catchUp fetches and applies everything up to and including to, a page
	// at a time. Rows stranded in a lost provider's log, or not here yet:
	// never wait on the log.
	catchUp := func(to uint64) error {
		n := 0
		for next <= to {
			missing, err := k.fill(renewCtx, next, min(to, next+gapPage-1))
			if err != nil {
				return err
			}
			for _, m := range missing {
				if err := apply(m); err != nil {
					return err
				}
			}
			n += len(missing)
		}
		c.Recorder.Backfilled(c.Name, c.CellID, n)
		return nil
	}
	gapFailed := func(err error) error {
		switch {
		case errors.Is(err, ErrNoSuchRows), errors.Is(err, ErrGapUnfilled):
			// The sequence itself is broken (§5.2). A successor would fail
			// the same way: hold the cell and page.
			c.Recorder.GapUnfillable(c.Name, c.CellID)
			return hold(err)
		case errors.Is(err, ErrGapStuck):
			c.Recorder.GapWaitExceeded(c.Name, c.CellID)
		}
		return k.finish(ctx, renewCtx, stop, tok, at(), err)
	}

	for {
		select {
		case <-renewCtx.Done():
			if errors.Is(context.Cause(renewCtx), worklease.ErrLeaseWindowExhausted) {
				c.Recorder.LeaseStoreError(c.Name, c.CellID) // renewal kept failing
			}
			return k.finish(ctx, renewCtx, stop, tok, at(), nil)
		case err := <-errs:
			return k.finish(ctx, renewCtx, stop, tok, at(), err)
		case <-ownerMoved:
			ownerMoved, rearm = nil, time.After(100*time.Millisecond)
		case <-rearm:
			watch()
		case <-handBack:
			if err := k.finish(ctx, renewCtx, stop, tok, at(), nil); err != nil {
				return err
			}
			c.Recorder.HandedBack(c.Name, c.CellID)
			return ErrHandedBack
		case <-tick.C:
			if err := c.Lease.Checkpoint(renewCtx, tok, mustJSON(at())); err != nil {
				if errors.Is(err, worklease.ErrFenced) {
					stop()
					return worklease.ErrFenced
				}
				if renewCtx.Err() == nil {
					c.Recorder.CheckpointFailed(c.Name, c.CellID) // a lease-store blip: retry next tick
				}
			}
		case e, ok := <-events:
			if !ok {
				return k.finish(ctx, renewCtx, stop, tok, at(), errors.New("subscription closed"))
			}
			s := k.seq(e)
			if e.Kind == HeadKind {
				// The tail check: every number up to the head was published, so
				// any above the position is a gap, even with no later event.
				if s >= next {
					if err := catchUp(s); err != nil {
						return gapFailed(err)
					}
				}
				continue
			}
			if s < next {
				if epochKnown && e.Epoch > maxEpoch {
					// A newer owner never reuses a number: the sequence went back.
					c.Recorder.SequenceRegressed(c.Name, c.CellID)
					return hold(fmt.Errorf("%w: seq %d at epoch %d, position %d at epoch %d",
						ErrSequenceRegressed, s, e.Epoch, next-1, maxEpoch))
				}
				c.Recorder.Duplicate(c.Name, c.CellID) // the other provider's log, or a republish
				continue
			}
			if s > next {
				if err := catchUp(s - 1); err != nil {
					return gapFailed(err)
				}
			}
			if err := apply(e); err != nil {
				return k.finish(ctx, renewCtx, stop, tok, at(), err)
			}
		}
	}
}

// fill fetches [from, to] from the gap server, retrying while the rows are not
// yet published (at most gapWaitLimit), and checks that it got exactly that
// range, in order.
func (k *Consumer) fill(ctx context.Context, from, to uint64) ([]Event, error) {
	deadline := time.Now().Add(gapWaitLimit)
	for {
		rows, err := k.c.Gaps.Range(ctx, k.c.CellID, k.c.Tenant, from, to)
		if errors.Is(err, ErrNotYetPublished) {
			if time.Now().After(deadline) {
				return nil, fmt.Errorf("%w: rows %d to %d", ErrGapStuck, from, to)
			}
			t := time.NewTimer(200 * time.Millisecond)
			select {
			case <-ctx.Done():
				t.Stop()
				return nil, ctx.Err()
			case <-t.C:
				continue
			}
		}
		if err != nil {
			return nil, err
		}
		if want := to - from + 1; uint64(len(rows)) != want {
			return nil, fmt.Errorf("%w: wanted %d rows from %d, got %d", ErrGapUnfilled, want, from, len(rows))
		}
		for i, r := range rows {
			if k.seq(r) != from+uint64(i) {
				return nil, fmt.Errorf("%w: row %d where %d was expected", ErrGapUnfilled, k.seq(r), from+uint64(i))
			}
		}
		return rows, nil
	}
}

// finish checkpoints the last applied position and releases, so the next
// instance starts at once instead of waiting out the TTL. Fenced, or the lease
// window ran out: write nothing (a late Checkpoint could revive a lapsed lease).
func (k *Consumer) finish(ctx, renewCtx context.Context, stop func(), tok worklease.Token, p Position, workErr error) error {
	stop()
	cause := context.Cause(renewCtx)
	if errors.Is(cause, worklease.ErrFenced) || errors.Is(workErr, worklease.ErrFenced) {
		return worklease.ErrFenced
	}
	if errors.Is(cause, worklease.ErrLeaseWindowExhausted) {
		return errors.Join(workErr, worklease.ErrLeaseWindowExhausted)
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	mode := worklease.ExitFinished
	if workErr != nil {
		mode = worklease.ExitAbandoned
	}
	if err := k.c.Lease.Checkpoint(cctx, tok, mustJSON(p)); err != nil {
		return errors.Join(workErr, err)
	}
	if err := k.c.Lease.Release(cctx, tok, mode); err != nil {
		return errors.Join(workErr, err)
	}
	return workErr
}

// Supervise runs one instance for one cell until ctx is done.
//   - After a hand-back it stays out of the race for Cooldown: worklease's
//     Acquire tries once at once, so re-entering at once would win the lease
//     straight back from the home candidate, whose next poll is up to 1 s away.
//     If nobody at home took the cell (this instance got it back at once), the
//     next hand-back waits twice as long, up to an hour.
//   - A lease-store error is retried every 200 ms, 25 times (5 s), then joins
//     the growing backoff; every one is counted.
//   - A home change re-enters after 100 ms. Anything else backs off 1 s
//     doubling to 30 s.
func Supervise(ctx context.Context, k *Consumer) error {
	const (
		maxBackoff       = 30 * time.Second
		storeRetry       = 200 * time.Millisecond
		fastStoreRetries = 25
	)
	backoff, storeErrs, handedBack := time.Second, 0, false
	for {
		err := k.Run(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, errLeaseStore) {
			storeErrs++
			k.c.Recorder.LeaseStoreError(k.c.Name, k.c.CellID)
		} else {
			storeErrs = 0
		}
		var wait time.Duration
		switch {
		case errors.Is(err, ErrHandedBack):
			if handedBack && k.waited < k.c.RemotePoll { // got it straight back: nobody at home
				k.handBack = min(2*k.handBack, maxHandBack)
			} else {
				k.handBack = k.c.HandBackAfter
			}
			backoff, wait = time.Second, k.c.Cooldown
		case err == nil, errors.Is(err, worklease.ErrFenced):
			backoff = time.Second
		case errors.Is(err, errOwnerChanged):
			backoff, wait = time.Second, 100*time.Millisecond
		case errors.Is(err, errLeaseStore) && storeErrs <= fastStoreRetries:
			wait = storeRetry
		default:
			wait, backoff = backoff, min(2*backoff, maxBackoff)
		}
		handedBack = errors.Is(err, ErrHandedBack)
		if wait > 0 && !sleep(ctx, wait) {
			return ctx.Err()
		}
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
