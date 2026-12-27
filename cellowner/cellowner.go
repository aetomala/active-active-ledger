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
	// The lease TTL is 10 s (worklease.Config). Every 3 s left too little time
	// between the longest renewal gap with a hung etcd member and the writer's
	// pause with 2 s left: docs/design/ledger.md §6.2.
	renewEvery = 2 * time.Second
	// Candidates in the cell's home provider poll faster, so after a release
	// (a node failure, a deploy) the home candidate wins about 14 times in 15:
	// with random phases, the remote candidate's next poll comes first with
	// probability 50/750. If a remote candidate wins, that is still safe: the cell
	// moves providers and is handed back later. The worklease default is 2 s.
	homePoll   = 100 * time.Millisecond
	remotePoll = 750 * time.Millisecond
	// handoffCooldown keeps an owner that handed its cell off out of the race.
	// Acquire tries once at once, so without it the releaser wins its own lease
	// straight back. It is longer than any poll.
	handoffCooldown = time.Second
)

// CellCheckpoint is what one owner leaves for the next. It is a lower bound,
// not the truth: entries committed after the last checkpoint and before a crash
// are in the replicated log, and the successor finds them there.
type CellCheckpoint struct {
	LastSeq   uint64 `json:"last_seq"`
	ChainHead string `json:"chain_head"` // hex SHA-256 of entry LastSeq
	OutboxHWM uint64 `json:"outbox_hwm"` // highest outbox seq the relay has published to the cell topic
	// Epoch is the last epoch that may have served. The copy that was primary at
	// that epoch holds everything that was ever acknowledged.
	Epoch uint64 `json:"epoch,omitempty"`
	// Ackers are the copies whose acknowledgement that primary may have relied
	// on. The next candidate must detach every one of them, unless its own copy
	// is that primary. The set recorded here always covers the set PostgreSQL is
	// using: it grows here first and shrinks here last (Promoter.Ackers). Empty
	// means unknown: every copy that could ever acknowledge.
	Ackers []string `json:"ackers,omitempty"`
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
	// worklease.ErrFenced when a higher epoch is already recorded. In the same
	// transaction it adds (epoch, provider) to cell_owners. That row is the proof
	// that a copy shares this primary's history (Promoter.CountAckers), so the
	// transaction commits locally (synchronous_commit = local): no copy counts
	// yet, and nothing has been served.
	RaiseFence(ctx context.Context, cellID string, epoch uint64) error
	// VerifyFrom walks committed entries after cp.LastSeq, recomputes the hash
	// chain from cp.ChainHead, and returns the new head. A break is
	// ErrChainBroken. It calls progress at least once per batch of rows, because
	// it has no fixed time limit, only a limit on standing still.
	VerifyFrom(ctx context.Context, cp CellCheckpoint, progress func()) (CellCheckpoint, error)
}

// Gate is the check a copy's agent makes before it obeys a takeover command
// (detach, follow, promote, demote, rewind), whether a candidate or the rejoin
// job sends it. It refuses an epoch below the highest it has seen. It saves a
// new highest before the command runs, so a restarted agent still refuses an
// old owner. The value is kept next to the data directory, not in cell_fence,
// because a standby's database is read-only. Commands run one at a time, so a
// slow old one can't finish after a new one.
//
// No caller waits past its context, not even for a disk that has stopped
// answering: a write to one can't be interrupted. The stuck command keeps its
// turn until it really ends, so nothing newer can overtake it.
type Gate struct {
	busy    chan struct{} // holds one token while a command runs
	highest uint64        // read and written only with the token
	save    func(epoch uint64) error
}

func NewGate(saved uint64, save func(epoch uint64) error) *Gate {
	return &Gate{busy: make(chan struct{}, 1), highest: saved, save: save}
}

// Obey runs cmd if epoch is current, and returns ErrStaleCommand if it isn't.
func (g *Gate) Obey(ctx context.Context, epoch uint64, cmd func(context.Context) error) error {
	select {
	case g.busy <- struct{}{}:
	case <-ctx.Done():
		return fmt.Errorf("an earlier command is still running on this copy: %w", ctx.Err())
	}
	done := make(chan error, 1)
	go func() {
		err := g.run(ctx, epoch, cmd)
		<-g.busy
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return fmt.Errorf("this copy didn't finish the command: %w", ctx.Err())
	}
}

func (g *Gate) run(ctx context.Context, epoch uint64, cmd func(context.Context) error) error {
	if epoch < g.highest {
		return fmt.Errorf("%w: command at epoch %d, this copy has seen %d", ErrStaleCommand, epoch, g.highest)
	}
	if epoch > g.highest {
		if err := g.save(epoch); err != nil {
			return fmt.Errorf("save epoch %d: %w", epoch, err)
		}
		g.highest = epoch
	}
	if ctx.Err() != nil {
		return ctx.Err() // the save took too long, and the caller has gone
	}
	return cmd(ctx)
}

// Promoter makes this node's copy of the cell the primary. Only the lease
// holder calls it; the database operator's automatic failover is off, so there
// is one election per cell, not two (§4.5).
//
// Every command carries the caller's epoch, and every copy's agent passes it
// through its Gate. The lease can't do this job: a candidate that freezes in
// the middle of a takeover wakes up believing it still owns the cell. Without
// the Gate it would promote itself over the real owner, demote it and take its
// standbys away.
//
// Every call must return when its context ends. Run gives each step 5 s, so a
// copy on a stalled disk can't hold the cell while a healthy one waits. A
// takeover never rewinds or rebuilds a copy, because an interrupted pg_rewind
// ruins the copy. A candidate whose copy needs that returns ErrNeedsRepair,
// gives the lease back, and leaves the work to the rejoin job (§4.5).
type Promoter interface {
	// Detach makes every copy in last.Ackers (empty means every copy that could
	// acknowledge), and the local copy, stop following its upstream. It is the
	// first command at a new epoch, so it is what raises those copies' Gates:
	// from then on they refuse any older candidate. It fails if any of them can't
	// be reached: then we can't prove we hold every acknowledged commit, and the
	// cell stays closed (fail closed, §1.3).
	//
	// One exception: if the local copy has been the primary at last.Epoch and
	// hasn't been rewound or rebuilt since, it holds every acknowledged commit
	// itself. Then the others are detached if reachable and not required. So is
	// any copy outside the set, such as the async replica of a failed provider.
	// Idempotent.
	Detach(ctx context.Context, epoch uint64, last CellCheckpoint) error
	// CatchUp brings the local copy up to the most advanced (timeline, flushed
	// LSN) among last.Ackers, streaming the missing WAL from that copy. This is
	// also what makes an async replica safe to promote (§4.5). It has nothing to
	// do if the local copy has been the primary at last.Epoch. It keeps what it has
	// streamed, so a retry after the deadline goes on from there. It returns
	// ErrNeedsRepair if the local copy's history isn't a prefix of the source's:
	// the local log runs past the fork, or the epoch this copy was last promoted
	// at isn't in the source's cell_owners.
	CatchUp(ctx context.Context, epoch uint64, last CellCheckpoint) error
	// Promote first asks every copy it can reach to admit the epoch, and stops
	// with ErrStaleCommand if one refuses, so a stale candidate changes nothing.
	// Then it sets synchronous_standby_names to a name that no copy has, so every
	// ordinary commit waits; makes the local copy the primary (a no-op if it
	// already is); points the other copies at it; and demotes the old primary if
	// reachable. Each copy keeps a list of the epochs it has been primary at,
	// next to its Gate's epoch, and only a rewind or a rebuild clears it. If a
	// newer owner's Detach lands between the check and the local promotion, this
	// copy becomes a primary nobody will ack (§4.5).
	Promote(ctx context.Context, epoch uint64) error
	// CountAckers chooses whose acknowledgements count. A copy qualifies only
	// when this epoch's cell_owners row can be read on it. A flushed position
	// isn't enough: a copy with a different history can report one that is ahead
	// of ours, and PostgreSQL would believe it. CountAckers waits until at least
	// one copy in another location qualifies, makes PostgreSQL count exactly
	// those that do (synchronous_standby_names and synchronized_standby_slots,
	// creating the physical slots they name), and returns the set. Run records it
	// before anything is served.
	CountAckers(ctx context.Context, epoch uint64) (ackers []string, err error)
	// Ackers keeps the set current while the cell serves. It returns at once, or
	// at the latest when its context ends (Run gives it 1 s), with a set that
	// covers what PostgreSQL is using:
	//   - a copy leaves when its flushed position hasn't passed where our log was
	//     10 s ago, whether its network or its disk is the reason. First
	//     PostgreSQL stops counting its acks, then the copies that remain flush
	//     everything up to that point, and only then does the returned set lose
	//     it. Its replication connection is ended too, or a clean shutdown would
	//     wait for it (Yield);
	//   - a copy that shows this epoch's row and has caught up joins the returned
	//     set at once, but PostgreSQL starts counting its acks only when it is in
	//     recorded, the set of the last checkpoint that is known to have been
	//     saved.
	// The set never becomes empty: with no copy left to ack, writes stop.
	Ackers(ctx context.Context, epoch uint64, recorded []string) []string
	// Settle runs a CHECKPOINT while the cell still takes postings, so the one
	// that Yield's clean shutdown makes is short.
	Settle(ctx context.Context, epoch uint64) error
	// Yield is the old owner's half of a planned handoff, called after Serve
	// has drained: it stops the local primary with a shutdown checkpoint and
	// returns once an acknowledging standby has flushed it. The successor then
	// promotes a copy at the same LSN, and this copy rejoins without a rewind.
	Yield(ctx context.Context, epoch uint64) error
}

// Directory is the routing directory (§2.2). SetOwner records this owner only
// if the stored epoch is lower (a compare-and-swap), so an old owner can never
// overwrite a newer one; a higher stored epoch returns worklease.ErrFenced.
// Gateways watch it. Every call gives up after 1.5 s (§4.2 rule 2), and Run
// tries again on another member, because the first call after a provider loss
// often lands on the dead one. The directory also shows each cell's mode, but
// only as a routing hint: the mode that decides who may write is in the cell's
// own cell_fence row (§4.3).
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
	// HandoffRequested is closed when someone (a rehome, or the rejoin job
	// after it rebuilt the home replica) asks the owner at this epoch to hand
	// the cell off. A request names one epoch, so it is good for one handoff:
	// if the cell comes back, it comes back at a higher epoch, and the old
	// request no longer applies. That is what stops a handoff loop. It reads
	// the request before it watches, from that revision, so a request made just
	// before the call isn't missed. A broken watch is retried inside; it never
	// closes the channel.
	HandoffRequested(ctx context.Context, cellID string, epoch uint64) <-chan struct{}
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
// transaction, in about 11 statements however many items there are: read
// cell_fence once (abort if the epoch isn't ours), read every item's key and
// every account at once, decide each item in memory in order, then write all
// the rows with array inserts. A declined item writes only its idempotency
// row, so nothing has to be rolled back. If the database still refuses the
// batch (a constraint the decision didn't foresee), the batch rolls back and
// its items run again one per transaction, so one bad item can't fail the
// others. A constraint's refusal is stored under the item's key, so a client
// that keeps retrying it gets that answer and can't slow the cell down. A
// timeout or a full disk is never stored: it says nothing about the item.
//
// Every write to the cell is an item here: customer postings, the relay's
// outcome updates and reversals, stand-in entries, freezes, flips and statement
// markers. seq, account_seq, outbox_seq and the chain link are assigned in
// memory, and only to items that post, so a decline leaves no gap. So is
// tenant_seq, gap-free per (cell, tenant), for each tenant's own stream. Each
// batch also writes the last numbers it assigned to the cell's counter table
// (cell_counters: one row for the cell, one per tenant in it), so the counters
// never depend on the outbox, which is pruned, and never go back. A decline's
// idempotency row holds the decline response, so a retry gets the same
// decline. Batches commit one after another, never
// in parallel; that is what makes a gap-free seq and a hash chain cheap (§7).
//
// The mode in the cell_fence row decides what the loop does, and every batch
// reads it with the epoch. In "shadow"
// (rungs 1–2, and after a rung-3 rollback) it is the CDC applier: legacy's
// postings, with the outbox and the velocity pre-check off and no gateway
// traffic. In "serving" it takes postings. The switch is itself a batch item,
// committed with the authority marker, at the same epoch. So one lease holder
// writes the cell in every mode, and a new owner always finds the mode and the
// marker in agreement (§6.1 rules 1 and 7). That item is always alone in its
// batch: the batch read the mode at the start, so a posting next to it could
// land on the wrong side of the marker.
//
// A commit that returns an error is an UNKNOWN outcome, not a failure: a
// commit cancelled while it waits for the standby's ack stays committed
// locally and still streams to the standbys. So Serve answers every posting in
// that batch "outcome unknown, retry with the same key" (never a definitive
// failure), stops taking postings, and waits up to 5 s for the flush position
// of a standby that can acknowledge (sync_state = 'quorum') to pass the
// primary's WAL position read after the error. Then it
// polls pg_xact_status until the answer isn't "in progress". An answer still
// "in progress" after the flush passed is an orphan whose COMMIT never
// arrived: Serve terminates its backend and waits for an answer other than
// "in progress" ("aborted", or "committed" if it was a commit-waiter after
// all). If the answer is "committed", it reads the WAL position again and waits
// for that one too, because a late COMMIT may have arrived after the first
// check. Then it re-reads every cell_counters row (seq, outbox_seq and each
// tenant_seq) and carries on. If the standby never passes, Serve
// returns ErrOutcomeUnknown and the next owner learns the truth from a
// promoted copy (§4.4 "A commit error is an unknown outcome").
//
// Serve also returns an error when it loses its database: three batches in a
// row that can't reach it, or no connection for 2 s, or 5 s without progress
// in what it reads before the first posting (counters, the stand-in log).
// Holding the lease with a dead or stalled primary would keep the cell closed
// with nobody able to take over.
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
	ErrStaleCommand   = errors.New("a newer owner has already commanded this copy")
	ErrNeedsRepair    = errors.New("this copy must be rewound or rebuilt first: leave it to the rejoin job")

	// errNoProgress: a tail verification stood still for a whole step limit.
	errNoProgress = errors.New("no progress")
	// errHomeChanged: the cell's home moved while this candidate waited (or
	// couldn't be read and is due another try), so it re-enters Acquire with
	// the poll interval for its role.
	errHomeChanged = errors.New("cell home changed while waiting: re-poll")
	// errHandedOff: this owner handed the cell off on request.
	errHandedOff = errors.New("handed the cell off on request")
	// errLeaseStore marks a lease-store error before anything was owned (an
	// etcd leader election, a timeout). It is retried quickly 25 times (5 s),
	// then joins the growing backoff, so a permanent error (an expired client
	// certificate, a missing generation key) is logged and paged, not spun.
	errLeaseStore = errors.New("lease store unavailable")
)

const (
	drainLimit  = 5 * time.Second        // in-flight batches finish well inside this
	yieldLimit  = 5 * time.Second        // a clean shutdown; longer means a failover instead
	storeLimit  = 5 * time.Second        // all tries of one lease-store or directory call together
	storeRetry  = 100 * time.Millisecond // between two of them
	settleLimit = time.Minute            // the CHECKPOINT before a handoff; the cell serves meanwhile
)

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

	homeRetry time.Duration // how long to wait as a remote candidate before reading the home again, 5 s
	stepLimit time.Duration // how long one takeover step may take, or stand still, 5 s
	settleFor time.Duration // settleLimit, and the wait before another try

	// Set by Run once it holds the lease; one Run at a time.
	epoch  uint64
	ackers []string // covers the acknowledging set in use; goes into every checkpoint
}

func New(c Config) *Owner {
	return &Owner{cellID: c.CellID, lease: c.Lease, ledger: c.Ledger, prom: c.Promoter, dir: c.Dir,
		srv: c.Server, rec: c.Recorder, log: c.Log, every: time.Second, provider: c.Provider, gen: c.Gen,
		homeRetry: 5 * time.Second, stepLimit: 5 * time.Second, settleFor: settleLimit}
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

// Run owns the cell until someone requests a handoff, ctx is cancelled (the
// process is shutting down), or the lease is lost. Both of the first two are
// clean: drain, Yield, ExitFinished. Call it through Supervise, which adds
// backoff, the cooldown after a handoff and the freeze check.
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
	// re-entering on it would loop every 100 ms. Read the home again after
	// homeRetry instead, so one directory blip doesn't leave the home candidate
	// polling slowly until the lease next changes hands.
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
	// is safe, and it can only happen if the home changes, or a retry of the
	// home read comes due, while the lease is free; it costs up to one TTL, and
	// the successor sees ExitExpired.
	acqCtx, stopWait := context.WithCancel(ctx)
	if !watchHome {
		defer time.AfterFunc(o.homeRetry, stopWait).Stop()
	} else {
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
	o.epoch = epoch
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
	var frozen bool
	err = retry(renewCtx, func() (err error) { frozen, err = o.dir.Frozen(renewCtx, o.cellID); return err })
	if err != nil {
		return o.abandon(ctx, stopRenewal, tok, fmt.Errorf("read the freeze flag: %w", err))
	}
	if frozen {
		return o.abandon(ctx, stopRenewal, tok, ErrFrozen)
	}

	// 0. Before touching any database: is our epoch behind what the cell has
	//    already seen? Then the generation wasn't raised, and promoting would
	//    only churn the cell before RaiseFence refused us anyway.
	var stored uint64
	if err := o.step(renewCtx, "read_fence", func(c context.Context) (err error) {
		stored, err = o.ledger.ReadFence(c, o.cellID)
		return err
	}); err != nil {
		return o.abandon(ctx, stopRenewal, tok, err)
	}
	if stored > epoch {
		o.rec.Fenced(o.cellID, "read_fence")
		return o.abandon(ctx, stopRenewal, tok, ErrEpochBehind)
	}

	// 1. Make our copy the only primary (§4.5). If this fails, nothing was
	//    served under this epoch, so the checkpoint stays as it was.
	if err := o.takePrimary(renewCtx, cp); err != nil {
		if errors.Is(err, ErrStaleCommand) {
			o.rec.Fenced(o.cellID, "takeover")
		}
		return o.abandon(ctx, stopRenewal, tok, err)
	}

	// 2. Fence BEFORE reading the tail. Once this commits, any posting from an
	//    older epoch aborts, so the tail we verify next cannot grow behind us.
	//    Then let a copy count only once it shows that very commit.
	if err := o.step(renewCtx, "raise_fence", func(c context.Context) error {
		return o.ledger.RaiseFence(c, o.cellID, epoch)
	}); err != nil {
		if errors.Is(err, worklease.ErrFenced) {
			o.rec.Fenced(o.cellID, "raise_fence") // only a real fence rejection counts here
			err = ErrEpochBehind
		}
		return o.abandon(ctx, stopRenewal, tok, err)
	}
	if err := o.step(renewCtx, "count_ackers", func(c context.Context) (err error) {
		o.ackers, err = o.prom.CountAckers(c, epoch)
		return err
	}); err != nil {
		return o.abandon(ctx, stopRenewal, tok, err)
	}

	// 3. Catch up by VERIFYING, never by re-executing. After ExitExpired or
	//    ExitAbandoned the log may hold committed entries past the checkpoint;
	//    after ExitFinished it should not, and we check anyway.
	head, err := o.verify(renewCtx, cp)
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
			why := err.Error()
			if ferr := retry(renewCtx, func() error { return o.dir.Freeze(renewCtx, o.cellID, why) }); ferr != nil {
				<-renewCtx.Done() // until an operator cancels ctx, or the lease is lost
				stopRenewal()
				return errors.Join(err, ferr)
			}
			return o.abandon(ctx, stopRenewal, tok, err)
		}
		return o.abandon(ctx, stopRenewal, tok, err)
	}
	o.rec.Takeover(o.cellID, prior.PrevExit, head.LastSeq-cp.LastSeq, time.Since(start))
	// Record this epoch and its acknowledging set before anything is served under
	// them. Until this succeeds, the old record stands, and it still covers every
	// commit. One lost answer must not undo the takeover, so this is retried too.
	head.Epoch, head.Ackers = epoch, o.ackers
	if err := retry(renewCtx, func() error { return o.lease.Checkpoint(renewCtx, tok, mustJSON(head)) }); err != nil {
		return o.giveBack(ctx, renewCtx, stopRenewal, tok, cp, err)
	}

	// 4. Point traffic here. Compare-and-swap on the epoch, so a higher stored
	//    epoch means a newer owner already exists (ErrFenced).
	if err := retry(renewCtx, func() error { return o.dir.SetOwner(renewCtx, o.cellID, epoch) }); err != nil {
		return o.giveBack(ctx, renewCtx, stopRenewal, tok, head, err)
	}

	// 5. Serve, checkpointing on a timer. Checkpoint = "alive, and here is where I am".
	//    stopRenewal does not cancel renewCtx, so serving gets its own cancel.
	serveCtx, stopServing := context.WithCancelCause(renewCtx)
	defer stopServing(nil)
	serveErr := make(chan error, 1)
	go func() { serveErr <- o.srv.Serve(serveCtx, epoch, head) }()

	handoff := o.dir.HandoffRequested(renewCtx, o.cellID, epoch)
	settled := make(chan error, 1)
	settle := func() {
		sctx, cancel := context.WithTimeout(renewCtx, o.settleFor)
		defer cancel()
		settled <- o.prom.Settle(sctx, epoch)
	}
	recorded := o.ackers // the set of the last checkpoint known to be saved
	t := time.NewTicker(o.every)
	defer t.Stop()
	for {
		select {
		case err := <-serveErr:
			return o.giveBack(ctx, renewCtx, stopRenewal, tok, o.position(), err)
		case <-handoff:
			handoff = nil // one request, one handoff
			go settle()
		case err := <-settled:
			if err != nil {
				// A CHECKPOINT that can't finish means a clean shutdown can't
				// either. Keep serving, and try again later.
				o.log.Warn("handoff postponed", "cell", o.cellID, "err", err, "retry_in", o.settleFor)
				go func() {
					if sleep(renewCtx, o.settleFor) {
						settle()
					}
				}()
				continue
			}
			// Drain with the lease still being renewed, then give it back as a
			// clean exit. Supervise keeps this process out of the race for
			// handoffCooldown, and it stays a candidate after that.
			stopServing(errHandedOff)
			select {
			case err := <-serveErr:
				if err := o.giveBack(ctx, renewCtx, stopRenewal, tok, o.position(), err); err != nil && !errors.Is(err, context.Canceled) {
					return err
				}
				return errHandedOff
			case <-time.After(drainLimit):
				stopRenewal()
				return errors.Join(errHandedOff, ErrDrainTimeout)
			}
		case <-renewCtx.Done():
			// Lease lost, fenced or shut down: serveCtx is cancelled with it.
			// Bound the wait on this path too; a Serve that won't return must
			// not keep the process alive with nobody serving.
			select {
			case err := <-serveErr:
				return o.giveBack(ctx, renewCtx, stopRenewal, tok, o.position(), err)
			case <-time.After(drainLimit):
				stopRenewal()
				return errors.Join(context.Cause(renewCtx), ErrDrainTimeout)
			}
		case <-t.C:
			// Bounded like a takeover step: while a stalled disk held this call,
			// nobody would hear that Serve had failed, and the lease would stay held.
			actx, cancel := context.WithTimeout(renewCtx, o.every)
			o.ackers = o.prom.Ackers(actx, epoch, recorded)
			cancel()
			h := o.position()
			if err := o.lease.Checkpoint(renewCtx, tok, mustJSON(h)); err != nil {
				recorded = nil // it may or may not have been saved, so no copy may join on it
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
			recorded = h.Ackers
		}
	}
}

// position is what a checkpoint records while the cell serves: the last batch
// that was acknowledged AND replicated, never a local-only commit, and a set
// that covers every copy whose ack it may have relied on.
func (o *Owner) position() CellCheckpoint {
	h := o.srv.AckedHead()
	h.Epoch, h.Ackers = o.epoch, o.ackers
	return h
}

// retry repeats one lease-store or directory call until it works, the answer is
// final, or storeLimit is up. One slow answer must not undo a takeover.
func retry(ctx context.Context, call func() error) error {
	deadline := time.Now().Add(storeLimit)
	for {
		err := call()
		if err == nil || errors.Is(err, worklease.ErrFenced) || errors.Is(err, worklease.ErrLeaseExpired) || time.Now().After(deadline) {
			return err
		}
		if !sleep(ctx, storeRetry) {
			return errors.Join(err, context.Cause(ctx))
		}
	}
}

// step runs one takeover step under a deadline and records it. A healthy step
// takes 1 or 2 s. One that hangs would keep the lease alive and the other
// provider's candidate waiting, because renewal talks to the lease store, not
// to the stalled disk. It starts nothing once the lease is known to be lost.
func (o *Owner) step(ctx context.Context, name string, do func(context.Context) error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("before takeover step %s: %w", name, context.Cause(ctx))
	}
	start := time.Now()
	sctx, cancel := context.WithTimeout(ctx, o.stepLimit)
	defer cancel()
	err := do(sctx)
	o.rec.PromotionStep(o.cellID, name, time.Since(start), err)
	if err != nil {
		return fmt.Errorf("takeover step %s: %w", name, err)
	}
	return nil
}

// verify is the one step that may rightly take long: after a lost checkpoint
// it reads the whole ledger. So it is limited by progress, not by the clock.
func (o *Owner) verify(ctx context.Context, cp CellCheckpoint) (CellCheckpoint, error) {
	start := time.Now()
	vctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	idle := time.AfterFunc(o.stepLimit, func() { cancel(errNoProgress) })
	defer idle.Stop()
	head, err := o.ledger.VerifyFrom(vctx, cp, func() { idle.Reset(o.stepLimit) })
	if err != nil && errors.Is(context.Cause(vctx), errNoProgress) {
		err = fmt.Errorf("verify the tail: %w for %v", errNoProgress, o.stepLimit)
	}
	o.rec.PromotionStep(o.cellID, "verify_tail", time.Since(start), err)
	return head, err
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
// doubling to 30 s, so a cell whose promotion keeps failing doesn't spin. The
// first wait is longer than remotePoll, so after a failed takeover the other
// provider's candidate gets the next turn. It never tries a frozen cell. A
// lease-store error before ownership (an etcd leader election during a
// provider loss) is retried after 200 ms, 25 times, so it doesn't stretch the
// failover; after that it joins the growing backoff and is logged each time,
// because an error that outlasts 5 s is rarely an election. A home change re-enters after 100 ms, a floor in case a watch
// keeps closing. After a requested handoff it stays out for handoffCooldown,
// then waits as a candidate again. It returns when ctx is done, or with
// ErrDrainTimeout, which main must answer by exiting the process so the lease
// lapses.
func Supervise(ctx context.Context, o *Owner) error {
	const (
		maxBackoff       = 30 * time.Second
		fastStoreRetry   = 200 * time.Millisecond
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
			backoff = time.Second // Serve ended cleanly, or another candidate won
			continue
		case errors.Is(err, errHandedOff):
			backoff = time.Second
			if !sleep(ctx, handoffCooldown) {
				return ctx.Err()
			}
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
			if !sleep(ctx, fastStoreRetry) {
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
	return o.giveBack(ctx, renewCtx, stopRenewal, tok, o.position(), cause)
}

// takePrimary detaches, catches up and promotes, in that order.
//   - Detach first: an old primary that is still running then has no standby
//     left to ack it, even if nothing ever demotes it.
//   - Catch up before promoting: under ANY 1 (B, C) the last acknowledged
//     commits may exist only in C, which is never promoted.
//   - Every step carries the epoch, and the copies refuse an old one (Gate).
//     The check between steps stops a candidate that already knows it lost the
//     lease. It is not the fence: a candidate that has just woken from a freeze
//     may not know yet.
func (o *Owner) takePrimary(ctx context.Context, last CellCheckpoint) error {
	if err := o.step(ctx, "detach", func(c context.Context) error { return o.prom.Detach(c, o.epoch, last) }); err != nil {
		return err
	}
	if err := o.step(ctx, "catch_up", func(c context.Context) error { return o.prom.CatchUp(c, o.epoch, last) }); err != nil {
		return err
	}
	return o.step(ctx, "promote", func(c context.Context) error { return o.prom.Promote(c, o.epoch) })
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
	mode := worklease.ExitFinished // planned handoff: the checkpoint is final for this epoch
	if workErr != nil && !errors.Is(workErr, context.Canceled) {
		mode = worklease.ExitAbandoned
	}
	if mode == worklease.ExitFinished {
		// Stop our primary cleanly, so the successor promotes a copy at the same
		// LSN and ours rejoins without a rewind. If that fails or takes too long,
		// say so: the successor then treats this as a failover.
		yctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), yieldLimit)
		err := o.prom.Yield(yctx, o.epoch)
		cancel()
		if err != nil {
			o.log.Warn("clean switchover failed", "cell", o.cellID, "err", err)
			mode = worklease.ExitAbandoned
		}
		workErr = nil // it was only our own cancellation; don't let it hide an error below
	}
	// Their own time limit: a slow Yield must not use up the time for these.
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeLimit)
	defer cancel()
	if err := retry(cctx, func() error { return o.lease.Checkpoint(cctx, tok, mustJSON(last)) }); err != nil {
		return errors.Join(workErr, err)
	}
	if err := retry(cctx, func() error { return o.lease.Release(cctx, tok, mode) }); err != nil {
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
