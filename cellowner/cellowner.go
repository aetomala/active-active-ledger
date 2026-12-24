// Package cellowner runs the single writer for one ledger cell.
//
// Two fencing layers, on purpose, each covering a different failure:
//   - Storage (stale primaries): a commit needs a synchronous ack from a
//     standby in another provider, and before promoting, the new owner makes
//     every standby stop following the old primary (Promoter.Detach). An old
//     primary that is still running then has nobody to ack it.
//   - Application (stale writers): the worklease fencing token is written into
//     cell_fence and checked inside every posting transaction, so a zombie
//     owner that still reaches the database is rejected by the resource it
//     writes to.
package cellowner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/aetomala/worklease"
)

const (
	renewEvery = 3 * time.Second // lease TTL is 10 s (worklease.Config); the default would be TTL/2
	// Candidates in the cell's home provider poll faster, so after a release
	// (a node failure, a deploy) the home candidate wins about 14 times in 15:
	// with random phases, the remote candidate's next poll comes first with
	// probability 50/750. If a remote candidate wins, that is still safe: the cell
	// moves providers and is rehomed later. The worklease default is 2 s.
	homePoll   = 100 * time.Millisecond
	remotePoll = 750 * time.Millisecond
)

// CellCheckpoint is what one owner leaves for the next. It is a lower bound,
// not the truth: entries committed after the last checkpoint and before a crash
// are in the replicated log, and the successor finds them there.
type CellCheckpoint struct {
	LastSeq   uint64 `json:"last_seq"`
	ChainHead string `json:"chain_head"` // hex SHA-256 of entry LastSeq
	OutboxHWM uint64 `json:"outbox_hwm"` // highest outbox seq the relay has sent; see §3.3 for SENT re-sends
}

// Ledger is the cell's own store, always the local copy. ReadFence runs before
// promotion, on whatever the local copy is (a standby can answer it);
// RaiseFence and VerifyFrom run after takePrimary has made it the primary.
type Ledger interface {
	// ReadFence returns cell_fence.epoch as the local copy has it. A takeover
	// checks it before promoting anything, so an owner whose epoch is behind
	// (a lease-store generation that wasn't raised) never touches a database.
	ReadFence(ctx context.Context, cellID string) (uint64, error)
	// RaiseFence sets cell_fence.epoch = epoch if epoch is at least the stored
	// value, so a retried raise by the same owner is a no-op. It returns
	// worklease.ErrFenced when a higher epoch is already recorded.
	RaiseFence(ctx context.Context, cellID string, epoch uint64) error
	// VerifyFrom walks committed entries after cp.LastSeq, recomputes the hash
	// chain from cp.ChainHead, and returns the new head. A break is ErrChainBroken.
	VerifyFrom(ctx context.Context, cp CellCheckpoint) (CellCheckpoint, error)
}

// Promoter makes this node's copy of the cell the primary. Only the lease
// holder calls it; the database operator's automatic failover is off, so there
// is one election per cell, not two (§4.5).
type Promoter interface {
	// Detach makes every copy that can acknowledge a commit (the members of
	// synchronous_standby_names), except the one that was primary, stop
	// following its upstream, and the local copy too. It fails if any of those
	// can't be reached: then we can't prove we hold every acknowledged commit,
	// and the cell stays closed (fail closed, §1.3). Async copies, such as the
	// in-provider replica of a failed provider, are detached if reachable and
	// never required. Detach is idempotent.
	Detach(ctx context.Context) error
	// CatchUp brings the local copy up to the most advanced (timeline, flushed
	// LSN) among the detached copies that can acknowledge, streaming the
	// missing WAL from that copy. A local copy on an older timeline is rewound
	// first. This is also what makes an async replica safe to promote (§4.5).
	CatchUp(ctx context.Context) error
	// Promote makes the local copy the primary (a no-op if it already is),
	// sets synchronous_standby_names to the new acknowledging set, points the
	// other copies at it (async ones when reachable), and demotes the old
	// primary if reachable. Rewinding a returning old primary is the
	// cell/<id>/rejoin job's work, not this call's.
	Promote(ctx context.Context) error
	// Yield is the old owner's half of a planned handoff, called after Serve
	// has drained: it stops the local primary with a shutdown checkpoint and
	// returns once an acknowledging standby has flushed it. The successor then
	// promotes a copy at the same LSN, and this copy rejoins without a rewind.
	Yield(ctx context.Context) error
}

// Directory is the routing directory (§2.2). SetOwner records this owner only
// if the stored epoch is lower (a compare-and-swap), so an old owner can never
// overwrite a newer one; a higher stored epoch returns worklease.ErrFenced.
// Gateways watch it.
type Directory interface {
	SetOwner(ctx context.Context, cellID string, epoch uint64) error
	// Home is the cell's home provider and the directory revision it was read
	// at. A planned rehome changes it first, so the new provider's candidate
	// polls fast and wins the handoff.
	Home(ctx context.Context, cellID string) (provider string, rev int64, err error)
	// HomeChanged is closed on the first change to the cell's home after
	// afterRev (0: after now), on a watch error such as compaction, or when
	// ctx is done. An etcd watch must start at afterRev+1, because one created
	// without a start revision registers later, at whatever revision the
	// server has then, and would miss a change in between. A waiting candidate
	// restarts its Acquire on it, because worklease fixes the poll interval
	// when Acquire is called.
	HomeChanged(ctx context.Context, cellID string, afterRev int64) <-chan struct{}
	// Freeze marks a cell so that no candidate tries to take it (a takeover
	// found the log shorter than the checkpoint). Only an operator clears it,
	// after the runbook in Failure 17.
	Freeze(ctx context.Context, cellID, reason string) error
	Frozen(ctx context.Context, cellID string) (bool, error)
}

// GenerationSource reads the lease-store generation that was written into the
// lease store itself when the store was created, so a replaced or restored
// store carries its own (§4.2). It is never a per-process setting, so two
// candidates can't disagree about it during a rollout.
type GenerationSource interface {
	Generation(ctx context.Context) (uint16, error)
}

// Server runs the cell's single writer loop until ctx is done. It gathers up
// to 50 items or 5 ms, whichever comes first, and commits them as ONE
// transaction: cell_fence is read once (abort if it isn't epoch), and each
// item gets a savepoint so a decline rolls back only that item. Every write
// to the cell is an item here: customer postings, the relay's outcome updates
// and reversals, stand-in entries, freezes and statement markers. seq,
// account_seq, outbox_seq and the chain link are assigned in memory, and only
// once an item's savepoint succeeds, so a decline leaves no gap. So is
// tenant_seq, gap-free per (cell, tenant), for each tenant's own stream. Each
// batch also writes the last numbers it assigned to the cell's counter table
// (cell_counters: one row for the cell, one per tenant in it), so the counters
// never depend on the outbox, which is pruned, and never go back. A decline's
// idempotency row, holding the decline response, is written after the
// rollback to the savepoint, so a retry gets the same decline. Batches commit one after another, never
// in parallel; that is what makes a gap-free seq and a hash chain cheap (§7).
//
// The cell's mode in the directory decides what the loop does. In "shadow"
// (rungs 1–2, and after a rung-3 rollback) it is the CDC applier: legacy's
// postings, with the outbox and the velocity pre-check off and no gateway
// traffic. In "serving" it takes postings. The switch happens between batches,
// at the same epoch, so one lease holder writes the cell in every mode, and a
// takeover during a shadow period works like any other (§6.1 rules 1 and 7).
//
// A commit that returns an error is an UNKNOWN outcome, not a failure: a
// commit cancelled while it waits for the standby's ack stays committed
// locally and still streams to the standbys. So Serve answers every posting in
// that batch "outcome unknown, retry with the same key" (never a definitive
// failure), stops taking postings, and waits up to 5 s for a standby's flush
// position to pass the primary's WAL position read after the error. Then it
// polls pg_xact_status until the answer isn't "in progress". An answer still
// "in progress" after the flush passed is an orphan whose COMMIT never
// arrived: Serve terminates its backend and waits for an answer other than
// "in progress" ("aborted", or "committed" if it was a commit-waiter after
// all). Then it re-reads every cell_counters row (seq, outbox_seq and each
// tenant_seq) and carries on. If the standby never passes, Serve
// returns ErrOutcomeUnknown and the next owner learns the truth from a
// promoted copy (§4.4 "A commit error is an unknown outcome").
//
// Serve also returns an error when it loses its database: three batches in a
// row that can't reach it, or no connection for 2 s. Holding the lease with a
// dead primary would keep the cell closed with nobody able to take over.
type Server interface {
	// Serve starts from the verified head and runs until ctx is done.
	Serve(ctx context.Context, epoch uint64, from CellCheckpoint) error
	// AckedHead is the position of the last batch this writer saw committed
	// AND replicated. Checkpoints record it, never the database's own head,
	// which can include a local-only commit no standby holds.
	AckedHead() CellCheckpoint
}

// Recorder keeps metrics out of the control flow so it stays testable.
type Recorder interface {
	Takeover(cell string, prev worklease.ExitMode, catchUpEntries uint64, d time.Duration)
	Fenced(cell, where string)
	ChainBroken(cell string)
	PromotionStep(cell, step string, d time.Duration, err error)
	CheckpointFailed(cell string)
	// LeaseStoreError counts every lease-store error before ownership
	// (lease_store_errors_total{cell,op}); op is generation, acquire or
	// read_checkpoint.
	LeaseStoreError(cell, op string)
	// Waiting is true while this candidate is inside Acquire
	// (cell_candidate_waiting{cell,writer}), so a cell whose only failover
	// candidate is broken shows up before it's needed.
	Waiting(cell string, waiting bool)
}

var (
	ErrChainBroken    = errors.New("hash chain broken: refusing to serve")
	ErrDrainTimeout   = errors.New("serve did not drain in time: exit the process so the lease lapses")
	ErrOutcomeUnknown = errors.New("a batch commit's outcome stayed unknown: step down")
	ErrEpochBehind    = errors.New("cell_fence holds a higher epoch than this owner's: check the lease-store generation")
	ErrFrozen         = errors.New("cell is frozen: an operator must clear it")

	// errHomeChanged: the cell's home moved while this candidate waited, so
	// it re-enters Acquire with the poll interval for its new role.
	errHomeChanged = errors.New("cell home changed while waiting: re-poll")
	// errLeaseStore marks a lease-store error before anything was owned (an
	// etcd leader election, a timeout). It is retried quickly 25 times (5 s),
	// then joins the growing backoff, so a permanent error (an expired client
	// certificate, a missing generation key) is logged and paged, not spun.
	errLeaseStore = errors.New("lease store unavailable")
)

const drainLimit = 5 * time.Second // in-flight batches finish well inside this

// Config wires one candidate for one cell.
type Config struct {
	CellID   string
	Provider string // where this candidate runs, next to a copy of the cell
	Gen      GenerationSource
	Lease    worklease.Lease
	Ledger   Ledger
	Promoter Promoter
	Dir      Directory
	Server   Server
	Recorder Recorder
	Log      *slog.Logger
}

type Owner struct {
	cellID   string
	lease    worklease.Lease
	ledger   Ledger
	prom     Promoter
	dir      Directory
	srv      Server
	rec      Recorder
	log      *slog.Logger
	every    time.Duration // checkpoint interval, 1 s
	provider string
	gen      GenerationSource
}

func New(c Config) *Owner {
	return &Owner{cellID: c.CellID, lease: c.Lease, ledger: c.Ledger, prom: c.Promoter, dir: c.Dir,
		srv: c.Server, rec: c.Recorder, log: c.Log, every: time.Second, provider: c.Provider, gen: c.Gen}
}

// epochOf folds the lease-store generation into the fencing token, so epochs
// keep rising when the lease store is replaced or restored and its tokens
// start again from a lower number (§4.2). cell_fence.epoch is a signed BIGINT,
// so the generation must stay below 2^15.
func epochOf(gen uint16, token uint64) (uint64, error) {
	if gen >= 1<<15 {
		return 0, fmt.Errorf("lease-store generation %d: must be below 32768 to fit a signed BIGINT", gen)
	}
	if token >= 1<<48 {
		return 0, fmt.Errorf("fencing token %d needs more than 48 bits: raise the lease-store generation", token)
	}
	return uint64(gen)<<48 | token, nil
}

// Run owns the cell until ctx is cancelled (planned handoff) or the lease is
// lost. Call it through Supervise, which adds backoff and the freeze check.
func (o *Owner) Run(ctx context.Context) error {
	gen, err := o.gen.Generation(ctx) // from the lease store itself, never local config
	if err != nil {
		o.rec.LeaseStoreError(o.cellID, "generation")
		return fmt.Errorf("read lease-store generation: %w", errors.Join(errLeaseStore, err))
	}
	workID := "cell/" + o.cellID + "/writer"

	// Poll fast in the cell's home provider (homePoll), slower elsewhere. Read
	// the home first and watch from that revision, so a change in between
	// isn't missed. If the directory can't answer, poll as a remote candidate
	// and don't watch: a watch on a failing directory closes at once, and
	// re-entering on it would loop every 100 ms.
	poll, rev, watchHome := remotePoll, int64(0), false
	if home, r, err := o.dir.Home(ctx, o.cellID); err == nil {
		rev, watchHome = r, true
		if home == o.provider {
			poll = homePoll
		}
	} else {
		o.log.Warn("directory unreachable: waiting as a remote candidate", "cell", o.cellID, "err", err)
	}

	// Wait for the lease, but start over if the cell's home moves meanwhile:
	// worklease fixes the poll interval for the whole wait. A cancel that races
	// a successful acquire leaves an unrenewed lease that lapses by TTL. That
	// is safe, and it can only happen if the home changes while the lease is
	// free (a rehome overlapping a takeover); it costs up to one TTL, and the
	// successor sees ExitExpired.
	acqCtx, stopWait := context.WithCancel(ctx)
	if watchHome {
		homeMoved := o.dir.HomeChanged(acqCtx, o.cellID, rev)
		go func() {
			select {
			case <-homeMoved:
				stopWait()
			case <-acqCtx.Done():
			}
		}()
	}
	o.rec.Waiting(o.cellID, true)
	tok, err := o.lease.Acquire(acqCtx, workID, worklease.WithWaitForLease(), worklease.WithPollInterval(poll))
	o.rec.Waiting(o.cellID, false)
	homeChanged := acqCtx.Err() != nil && ctx.Err() == nil
	stopWait()
	if err != nil {
		switch {
		case homeChanged:
			return errHomeChanged
		case ctx.Err() != nil:
			return ctx.Err()
		}
		o.rec.LeaseStoreError(o.cellID, "acquire")
		return fmt.Errorf("acquire %s: %w", workID, errors.Join(errLeaseStore, err))
	}
	epoch, err := epochOf(gen, tok.FencingToken()) // monotonic, not contiguous: compare, never subtract
	if err != nil {
		return err // the lease lapses by TTL; no candidate can serve until this is fixed
	}
	start := time.Now()

	prior, err := o.lease.ReadCheckpoint(ctx, tok)
	if err != nil {
		if errors.Is(err, worklease.ErrFenced) {
			return err // a newer owner already won; we never served
		}
		// A lease-store blip right after Acquire: give the lease back now,
		// so the next attempt doesn't wait out our own unrenewed lease.
		o.rec.LeaseStoreError(o.cellID, "read_checkpoint")
		return o.abandon(ctx, func() {}, tok, errors.Join(errLeaseStore, err))
	}
	var cp CellCheckpoint
	if prior.State != nil {
		if err := json.Unmarshal(prior.State, &cp); err != nil {
			return fmt.Errorf("decode checkpoint: %w", err)
		}
	}

	renewCtx, stopRenewal := o.lease.StartRenewal(ctx, tok, worklease.WithRenewalInterval(renewEvery))
	defer stopRenewal()

	// A candidate that was waiting inside Acquire when the cell was frozen must
	// not take it. If we can't tell, don't take it either.
	if frozen, err := o.dir.Frozen(renewCtx, o.cellID); err != nil || frozen {
		return o.abandon(ctx, stopRenewal, tok, errors.Join(ErrFrozen, err))
	}

	// 0. Before touching any database: is our epoch behind what the cell has
	//    already seen? Then the generation wasn't raised, and promoting would
	//    only churn the cell before RaiseFence refused us anyway.
	if stored, err := o.ledger.ReadFence(renewCtx, o.cellID); err != nil {
		return o.abandon(ctx, stopRenewal, tok, fmt.Errorf("read fence: %w", err))
	} else if stored > epoch {
		o.rec.Fenced(o.cellID, "read_fence")
		return o.abandon(ctx, stopRenewal, tok, ErrEpochBehind)
	}

	// 1. Make our copy the only primary (§4.5). If this fails, nothing was
	//    served under this epoch, so the checkpoint stays as it was.
	if err := o.takePrimary(renewCtx); err != nil {
		return o.abandon(ctx, stopRenewal, tok, err)
	}

	// 2. Fence BEFORE reading the tail. Once this commits, any posting from an
	//    older epoch aborts, so the tail we verify next cannot grow behind us.
	if err := o.ledger.RaiseFence(renewCtx, o.cellID, epoch); err != nil {
		if errors.Is(err, worklease.ErrFenced) {
			o.rec.Fenced(o.cellID, "raise_fence") // only a real fence rejection counts here
			err = ErrEpochBehind
		}
		return o.abandon(ctx, stopRenewal, tok, err)
	}

	// 3. Catch up by VERIFYING, never by re-executing. After ExitExpired or
	//    ExitAbandoned the log may hold committed entries past the checkpoint;
	//    after ExitFinished it should not, and we check anyway.
	head, err := o.ledger.VerifyFrom(renewCtx, cp)
	if err == nil && head.LastSeq < cp.LastSeq {
		// The log ends before the last checkpoint. Checkpoints record only the
		// acknowledged, replicated head, so acknowledged postings are missing.
		err = fmt.Errorf("%w: log ends at %d, checkpoint at %d", ErrChainBroken, head.LastSeq, cp.LastSeq)
	}
	if err != nil {
		if errors.Is(err, ErrChainBroken) {
			// Page once and freeze the cell so no candidate retries the same
			// takeover in a loop; an operator clears the freeze (Failure 17).
			// If the freeze can't be written, hold the lease instead.
			o.rec.ChainBroken(o.cellID)
			if ferr := o.dir.Freeze(renewCtx, o.cellID, err.Error()); ferr != nil {
				<-renewCtx.Done() // until an operator cancels ctx, or the lease is lost
				stopRenewal()
				return errors.Join(err, ferr)
			}
			return o.abandon(ctx, stopRenewal, tok, err)
		}
		return o.giveBack(ctx, renewCtx, stopRenewal, tok, cp, err)
	}
	o.rec.Takeover(o.cellID, prior.PrevExit, head.LastSeq-cp.LastSeq, time.Since(start))
	if err := o.lease.Checkpoint(renewCtx, tok, mustJSON(head)); err != nil {
		return o.giveBack(ctx, renewCtx, stopRenewal, tok, cp, err)
	}

	// 4. Point traffic here. Compare-and-swap on the epoch, so a higher stored
	//    epoch means a newer owner already exists (ErrFenced).
	if err := o.dir.SetOwner(renewCtx, o.cellID, epoch); err != nil {
		return o.giveBack(ctx, renewCtx, stopRenewal, tok, head, err)
	}

	// 5. Serve, checkpointing on a timer. Checkpoint = "alive, and here is where I am".
	//    stopRenewal does not cancel renewCtx, so serving gets its own cancel.
	serveCtx, stopServing := context.WithCancelCause(renewCtx)
	defer stopServing(nil)
	serveErr := make(chan error, 1)
	go func() { serveErr <- o.srv.Serve(serveCtx, epoch, head) }()

	t := time.NewTicker(o.every)
	defer t.Stop()
	for {
		select {
		case err := <-serveErr:
			return o.giveBack(ctx, renewCtx, stopRenewal, tok, o.srv.AckedHead(), err)
		case <-renewCtx.Done():
			// Lease lost, fenced or shut down: serveCtx is cancelled with it.
			// Bound the wait on this path too; a Serve that won't return must
			// not keep the process alive with nobody serving.
			select {
			case err := <-serveErr:
				return o.giveBack(ctx, renewCtx, stopRenewal, tok, o.srv.AckedHead(), err)
			case <-time.After(drainLimit):
				stopRenewal()
				return errors.Join(context.Cause(renewCtx), ErrDrainTimeout)
			}
		case <-t.C:
			h := o.srv.AckedHead() // acknowledged AND replicated, never a local-only commit
			if err := o.lease.Checkpoint(renewCtx, tok, mustJSON(h)); err != nil {
				if renewCtx.Err() != nil {
					continue // the renewCtx.Done branch handles it
				}
				// Checkpoint returns ErrLeaseExpired only after our own Release,
				// which can't have happened here, so ErrFenced is the only
				// terminal error. Anything else is a lease-store blip (an etcd
				// leader election, a timeout): keep serving and retry next tick.
				if !errors.Is(err, worklease.ErrFenced) {
					o.rec.CheckpointFailed(o.cellID)
					continue
				}
				o.rec.Fenced(o.cellID, "checkpoint")
				return o.stepDown(ctx, renewCtx, stopRenewal, stopServing, serveErr, tok, err)
			}
		}
	}
}

// abandon gives the lease back without touching the checkpoint, for failures
// before anything was served under this epoch. The successor starts at once.
func (o *Owner) abandon(ctx context.Context, stop func(), tok worklease.Token, cause error) error {
	stop()
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return errors.Join(cause, o.lease.Release(rctx, tok, worklease.ExitAbandoned))
}

// Supervise runs one candidate. After a failed attempt it backs off, 1 s
// doubling to 30 s, so a cell whose promotion keeps failing doesn't spin, and
// it never tries a frozen cell. A lease-store error before ownership (an etcd
// leader election during a provider loss) is retried after 200 ms, 25 times,
// so it doesn't stretch the failover; after that it joins the growing backoff
// and is logged each time, because an error that outlasts 5 s is rarely an
// election. A home change re-enters after 100 ms, a floor in case a watch
// keeps closing. It returns when ctx is done, or with ErrDrainTimeout, which
// main must answer by exiting the process so the lease lapses.
func Supervise(ctx context.Context, o *Owner) error {
	const (
		maxBackoff       = 30 * time.Second
		storeRetry       = 200 * time.Millisecond
		fastStoreRetries = 25
	)
	backoff, storeErrs := time.Second, 0
	for {
		if frozen, err := o.dir.Frozen(ctx, o.cellID); err == nil && frozen {
			if !sleep(ctx, 5*time.Second) {
				return ctx.Err()
			}
			continue
		}
		err := o.Run(ctx)
		if errors.Is(err, errLeaseStore) {
			storeErrs++
		} else {
			storeErrs = 0
		}
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case errors.Is(err, ErrDrainTimeout):
			return err
		case err == nil, errors.Is(err, worklease.ErrFenced):
			backoff = time.Second // a clean handoff, or another candidate won
			continue
		case errors.Is(err, errHomeChanged):
			backoff = time.Second
			if !sleep(ctx, 100*time.Millisecond) {
				return ctx.Err()
			}
			continue
		case errors.Is(err, errLeaseStore) && storeErrs <= fastStoreRetries:
			if storeErrs == 1 {
				o.log.Warn("lease store error, retrying every 200 ms", "cell", o.cellID, "err", err)
			}
			if !sleep(ctx, storeRetry) {
				return ctx.Err()
			}
			continue
		}
		o.log.Warn("ownership attempt failed", "cell", o.cellID, "err", err, "retry_in", backoff)
		if !sleep(ctx, backoff) {
			return ctx.Err()
		}
		backoff = min(2*backoff, maxBackoff)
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

// stepDown stops renewal first, then serving, and waits a bounded time for
// in-flight batches (each still checks the fence). A Serve that won't return
// must not keep a lease alive while nothing is served: on timeout the caller
// exits the process, and the lease lapses.
func (o *Owner) stepDown(ctx, renewCtx context.Context, stopRenewal func(), stopServing context.CancelCauseFunc,
	serveErr <-chan error, tok worklease.Token, cause error) error {
	stopRenewal()
	stopServing(cause)
	select {
	case <-serveErr:
	case <-time.After(drainLimit):
		return errors.Join(cause, ErrDrainTimeout)
	}
	return o.giveBack(ctx, renewCtx, stopRenewal, tok, o.srv.AckedHead(), cause)
}

// takePrimary detaches, catches up and promotes, in that order.
//   - Detach first: an old primary that is still running then has no standby
//     left to ack it, even if nothing ever demotes it.
//   - Catch up before promoting: under ANY 1 (B, C) the last acknowledged
//     commits may exist only in C, which is never promoted.
func (o *Owner) takePrimary(ctx context.Context) error {
	steps := []struct {
		name string
		do   func(context.Context) error
	}{
		{"detach", o.prom.Detach},
		{"catch_up", o.prom.CatchUp},
		{"promote", o.prom.Promote},
	}
	for _, s := range steps {
		start := time.Now()
		err := s.do(ctx)
		o.rec.PromotionStep(o.cellID, s.name, time.Since(start), err)
		if err != nil {
			return fmt.Errorf("promotion step %s: %w", s.name, err)
		}
	}
	return nil
}

// giveBack ends ownership. Fenced or lapsed: write nothing, the successor sees
// ExitExpired. Otherwise: final checkpoint, then Release so the successor
// starts immediately instead of waiting out the TTL.
func (o *Owner) giveBack(ctx, renewCtx context.Context, stop func(), tok worklease.Token, last CellCheckpoint, workErr error) error {
	stop() // the renewal goroutine must exit before ownership is surrendered
	cause := context.Cause(renewCtx)
	if errors.Is(workErr, worklease.ErrFenced) || errors.Is(cause, worklease.ErrFenced) {
		return worklease.ErrFenced
	}
	if errors.Is(cause, worklease.ErrLeaseWindowExhausted) {
		return errors.Join(workErr, worklease.ErrLeaseWindowExhausted)
	}

	// Final writes must survive cancellation of ctx without hanging shutdown.
	// last is the acknowledged head: never re-read the database's own head here.
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	mode := worklease.ExitFinished // planned handoff: the checkpoint is final for this epoch
	if workErr != nil && !errors.Is(workErr, context.Canceled) {
		mode = worklease.ExitAbandoned
	}
	if mode == worklease.ExitFinished {
		// Stop our primary cleanly, so the successor promotes a copy at the same
		// LSN and ours rejoins without a rewind. If that fails, say so: the
		// successor then treats this as a failover.
		if err := o.prom.Yield(cctx); err != nil {
			o.log.Warn("clean switchover failed", "cell", o.cellID, "err", err)
			mode = worklease.ExitAbandoned
		}
	}
	if err := o.lease.Checkpoint(cctx, tok, mustJSON(last)); err != nil {
		return errors.Join(workErr, err)
	}
	if err := o.lease.Release(cctx, tok, mode); err != nil {
		return errors.Join(workErr, err) // ErrLeaseExpired: successor sees ExitExpired
	}
	return workErr
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err) // CellCheckpoint has no field that can fail to marshal
	}
	return b
}
