# Ledger design

**Status:** draft for review. **Date:** 2026-12-26.

A bank ledger that starts as one small part in one place and grows, step by step, until two cloud providers take writes at the same time. Each account always has exactly one writer. At every step the bank has a ledger that is correct and can be run.

| Document | Covers |
|---|---|
| **This one** | The rules, the parts, the five steps, takeover, transfers between cells, reconciliation |
| [`migration.md`](migration.md) | Joining from a ledger that already exists |
| `consumers.md` | The event contract, fraud, notifications, statements. Written when step 2 needs it |
| `cards.md` | Card approvals while a cell is paused. Written when a bank that issues cards needs it |

Decisions are in [`docs/adr/`](../adr/), measurements in [`probes/`](../../probes/). A number here is an **estimate** unless it links to a probe or says that it was measured. §16 maps the sections of the earlier design (v1.26), which the code comments still cite.

---

## 1. Scope and targets

**What it does**

- Posts double-entry transfers between accounts of one bank. Many banks (tenants) can share the ledger.
- Rejects a debit that would take an account below zero, unless the account allows it.
- Gives every request exactly one result, however often the client retries.
- Keeps an audit trail that can't be changed without anyone noticing.
- Tells other systems about every committed posting, and never misses one.
- Survives the loss of a server, then a zone, then a whole provider, depending on the step.

**What it doesn't do:** foreign exchange, interest, a second metro, and payments to other banks. An external payment is a transfer to a settlement account here. Its own process then follows it to the outside.

**Targets**

| Property | Target |
|---|---|
| Load | 5,000 transfers/s at peak, ~1,500 average; 250,000 balance reads/s |
| Size | 50 million customers with 2 or 3 accounts each |
| Transfer, end to end | p99 ≤ 500 ms |
| Posting, arrival to commit | p99 ≤ 50 ms |
| Lost confirmed postings | None, after losing any one location |
| Write pause when a location is lost | ≤ 30 s for each affected cell, ~20 s expected |
| Two locations lost | Writes stop. That is a choice, agreed with the bank beforehand |
| Correctness | No broken rule from §2, no unexplained reconciliation break |
| Retention | At least 5 years, in storage that can't be rewritten. Confirm per jurisdiction |

---

## 2. Rules that never change

Every step keeps all of these. A change that breaks one needs an ADR, and a test should name the rule it checks.

| # | Rule |
|---|---|
| **R1** | Every account has one home cell, and every cell has one writer at a time |
| **R2** | Every write to a cell is an item in its writer's batch. Nothing else writes |
| **R3** | Money moves in balanced entries that are never updated or deleted. A correction is a new entry |
| **R4** | The idempotency row commits in the same transaction as the money |
| **R5** | The database itself checks the writer's epoch in every batch. Lease timing decides when to start, never what is safe |
| **R6** | "Done" means that a copy in another location has the posting on disk |
| **R7** | A copy's confirmation counts only after the copy has shown the current owner's epoch |
| **R8** | The recorded set of confirming copies always covers the set in use: record more before using more, use fewer before recording fewer |
| **R9** | A new owner stops the old primary's copies first, catches up second and promotes third |
| **R10** | A new owner verifies what is in the log. It never runs a posting again |
| **R11** | An error on commit means "unknown", never "failed" |
| **R12** | A cross-cell transfer debits first, and the payee's cell stores its answer once, for both outcomes |
| **R13** | Sequence numbers have no gaps and never go back |

---

## 3. The parts

### 3.1 Cells and locations

A **cell** is a slice of customers with its own PostgreSQL, its own writer and its own hash chain. Customers are assigned to cells, not accounts, so a transfer between one customer's accounts never leaves the cell. There are 64 cells, about 780,000 customers each.

**Why cells exist from launch.** Moving a cell between places is something this design has to do well anyway (§6.7). Splitting customers out of a shared database is a much harder job, and [`migration.md`](migration.md) shows what it takes. A bank that launches with 64 cells never has to do it.

A **location** is wherever a copy lives and can fail on its own. In steps 1 and 2 the locations are three zones of one provider. From step 3 on they are three providers. The takeover rules use only the word "location", so they don't change.

| Location | Role |
|---|---|
| **A** and **B** | Serve: writers, gateways and copies of every cell |
| **C** | Holds a copy and a vote. It never runs a writer |

**Why three.** Two locations can't break a tie. If each confirmed the other's commits, losing either would stop both.

**Why C has data and not only a vote.** A vote can't confirm a commit. With a copy in C, A keeps its promise to customers (R6) while B is down.

**Why the same shape in every step.** Inside one provider, C could serve too. Keeping it idle costs some capacity, but step 3 then adds nothing new to prove.

```mermaid
flowchart LR
    Client["Channels and partner APIs"]:::ext --> GW["Gateways in A and B"]:::svc
    GW --> DIR["Directory: customer to cell, cell to owner"]:::cp
    subgraph A["Location A: serves"]
        WA["Writer, cell 17"]:::svc --> PA[("Primary, cell 17")]:::store
        GA["Agent"]:::cp --> PA
    end
    subgraph B["Location B: serves"]
        WB["Candidate, cell 17"]:::svc
        GB["Agent"]:::cp --> SB[("Copy, cell 17")]:::store
    end
    subgraph C["Location C: data and a vote"]
        GC["Agent"]:::cp --> SC[("Copy, cell 17")]:::store
    end
    GW --> WA
    PA -- "any 1 of B, C confirms" --> SB
    PA --> SC
    WA -. "lease" .-> L["Lease store: etcd, one member per location"]:::cp
    WB -. "waits for the lease" .-> L
    classDef svc fill:#1f4e8c,stroke:#90caf9,color:#fff
    classDef store fill:#7b1f2e,stroke:#f48fb1,color:#fff
    classDef ext fill:#1b5e20,stroke:#a5d6a7,color:#fff
    classDef cp fill:#b26a00,stroke:#ffe082,color:#fff
```

### 3.2 Who does what

| Part | Job | From step |
|---|---|---|
| **Writer** | Turns requests into batches and commits them. Runs the relay in the same process | 0 |
| **Owner** (`cellowner`) | Holds the lease, runs a takeover or a handoff, and starts and stops the writer | 1 |
| **Agent** | Changes the role of one PostgreSQL copy when the owner says so (§6.4) | 1 |
| **Lease store** | etcd. Decides who may own a cell. [worklease](https://github.com/aetomala/worklease) is the library on top | 1 |
| **Repair job** | Rebuilds copies that a takeover left unfit (§6.8) | 1 |
| **Directory** | etcd. Maps customers to cells and cells to owners. Gateways watch it | 2 |
| **Gateway** | Checks identity and limits, finds the cell, forwards the request | 2 |
| **Verifiers** | Recompute chains and totals on every copy (§8) | 2 |

Identity, keys and the edge in front of the gateways are named here as interfaces, not products. From step 3 none of them may depend on a single provider, or that provider comes back as a hidden single point of failure.

### 3.3 Data in a cell

One PostgreSQL instance holds one cell. This is the schema of step 0. Later steps add tables and change none.

```sql
-- One row. Only a new owner raises the epoch.
CREATE TABLE cell_fence (
  cell_id TEXT   PRIMARY KEY,
  epoch   BIGINT NOT NULL
);

-- Every epoch that became an owner, and where. A copy that shows the current
-- epoch's row shares the primary's history (R7).
CREATE TABLE cell_owners (
  epoch     BIGINT      PRIMARY KEY,
  location  TEXT        NOT NULL,
  raised_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The last numbers assigned: one row for the cell (tenant = ''), one per tenant.
CREATE TABLE cell_counters (
  tenant     TEXT   PRIMARY KEY,
  last_seq   BIGINT NOT NULL,
  outbox_seq BIGINT NOT NULL
);

CREATE TABLE accounts (
  id                BIGINT  PRIMARY KEY,
  tenant            TEXT    NOT NULL,
  class             TEXT    NOT NULL DEFAULT 'customer',
  currency          CHAR(3) NOT NULL,
  balance_minor     BIGINT  NOT NULL DEFAULT 0,
  account_seq       BIGINT  NOT NULL DEFAULT 0,
  overdraft_allowed BOOLEAN NOT NULL DEFAULT false,
  status            TEXT    NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'frozen', 'closed')),
  CONSTRAINT account_class CHECK (class IN ('customer', 'clearing', 'settlement', 'sub_ledger')),
  -- A clearing account is below zero while another cell owes this one (§7).
  CONSTRAINT balance_floor CHECK (balance_minor >= 0 OR overdraft_allowed OR class = 'clearing')
);

-- A decline has a row too, with no txn_id.
CREATE TABLE idempotency (
  key          TEXT        PRIMARY KEY,
  request_hash BYTEA       NOT NULL,
  txn_id       UUID,
  status_code  SMALLINT    NOT NULL,
  response     JSONB       NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE transactions (
  txn_id       UUID        PRIMARY KEY,
  tenant       TEXT        NOT NULL,
  kind         TEXT        NOT NULL,
  amount_minor BIGINT      NOT NULL CHECK (amount_minor > 0),
  currency     CHAR(3)     NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Append-only. The hash covers every field and the previous entry's hash.
CREATE TABLE entries (
  seq           BIGINT      PRIMARY KEY,
  txn_id        UUID        NOT NULL REFERENCES transactions,
  account_id    BIGINT      NOT NULL REFERENCES accounts,
  account_seq   BIGINT      NOT NULL,
  amount_minor  BIGINT      NOT NULL CHECK (amount_minor <> 0),  -- debit < 0, credit > 0
  currency      CHAR(3)     NOT NULL,
  balance_after BIGINT      NOT NULL,
  kind          TEXT        NOT NULL,
  reverses      UUID,
  epoch         BIGINT      NOT NULL,
  posted_at     TIMESTAMPTZ NOT NULL,
  actor TEXT NOT NULL, channel TEXT NOT NULL, request_id TEXT NOT NULL,
  reason_code TEXT NOT NULL DEFAULT '', policy_version TEXT NOT NULL DEFAULT '',
  prev_hash     BYTEA       NOT NULL,
  hash          BYTEA       NOT NULL,
  UNIQUE (account_id, account_seq)
);

-- Events, written with the money. Pruned 7 days after publishing.
CREATE TABLE outbox (
  outbox_seq   BIGINT      PRIMARY KEY,
  event_id     UUID        NOT NULL,
  tenant       TEXT        NOT NULL,
  tenant_seq   BIGINT      NOT NULL,
  kind         TEXT        NOT NULL,
  txn_id       UUID        NOT NULL,
  payload      JSONB       NOT NULL,
  epoch        BIGINT      NOT NULL,
  published_at TIMESTAMPTZ,
  UNIQUE (tenant, tenant_seq)
);
```

`cell_counters` is separate from the outbox because the outbox is pruned and the numbers must never go back (R13). Grants forbid `UPDATE` and `DELETE` on `entries`, `transactions` and `cell_owners`.

---

## 4. The steps

| Step | What exists at the end | What it survives |
|---|---|---|
| **0. One cell** | One writer, one PostgreSQL | A crash of the process, with no lost or doubled posting |
| **1. Takeover** | Three copies, the lease store, an agent on each copy | One server or zone |
| **2. Many cells** | 64 cells, the directory, transfers between cells, reconciliation, one consumer | The same. **A bank can launch here** |
| **3. More than one provider** | Copies and votes in three providers. Every cell still has its home in the first | One provider, with nothing confirmed lost |
| **4. Active-active** | Half the cells have their home in the second provider | The same, and only half the bank pauses |

Takeover comes before many cells because it is the riskiest part, and one cell is enough to test it.

### Step 0: one cell

**Build:** the API, the batch loop, the schema of §3.3, the hash chain and outbox rows. The fence check is in every batch already, with the epoch fixed at 1. No lease, no copies.

**Done when**

- [x] An old epoch can't write: [P-2](../../probes/p2-fence/RESULT.md).
- [x] A batch is cheap enough: [P-3](../../probes/p3-batch-cost/RESULT.md).
- [x] An unknown commit can be resolved: [P-5](../../probes/p5-unknown-commit/RESULT.md).
- [ ] The writer does the same in its own code, not only in a probe.
- [ ] A process killed at any moment loses nothing confirmed, doubles nothing and leaves no gap. Every retry gets its first answer.

### Step 1: takeover

**Build:** the agent, `cellowner` against real PostgreSQL and etcd, the repair job, planned handoff.

**Needs:** worklease v1.1.0, which isn't released yet, and a disk for etcd that flushes in under 4 ms (§6.2).

**Still missing in `cellowner`:** the pause close to the end of the lease (§6.2). Today it serves until the lease ends.

**Done when** a location that stops, freezes, slows down or loses its network costs one pause within the target and no confirmed posting. That is probes P-7, P-8, P-1, P-4 and P-9.

### Step 2: many cells

**Build:** the directory, gateways, clearing accounts, the relay, the three reconciliation checks, the archive and one consumer.

**Done when**

- A transfer delivered twice never pays twice, and two payers with the same key both get a correct answer (P-6).
- All three checks of §8 run for 14 days with nothing unexplained.
- Losing a zone with 32 cells in it stays within the target.

**Not covered at launch:** losing the provider. A bank that needs that on day one launches after step 3 instead.

### Step 3: more than one provider

Nothing in the takeover changes, but the copies and the votes move. Each move is reversible until the old copy is deleted.

1. **Add copies.** For each cell, build one in B's new provider and one in C's. Each joins the confirming set by the normal rule (§6.5).
2. **Remove the zone copies from the set.** Only then does losing the first provider lose nothing confirmed, because until then a copy in the same provider may be the only one that confirmed.
3. **Keep one zone copy as a local replica.** It serves reads, and it lets a single server failure stay inside the provider. It never confirms commits.
4. **Move the etcd members one at a time:** add the new member as a learner, wait until it has caught up, make it a voter, then remove an old one. Start with C's. The cluster keeps its history, so epochs keep rising and the generation (§6.3) stays the same.
5. **Give the edge, identity, keys and metrics a second provider.**

**Done when** a drill that drops the first provider's traffic loses nothing confirmed and every cell reopens within the target. Step 4 hasn't started, so that drill pauses the whole bank. Do it in a window.

**Nobody has tried 2 and 4 yet.** They need their own probes before this step (§15).

### Step 4: active-active

**Build:** nothing. Move half the cells to B, one at a time, by planned handoff (§6.7).

**Done when** two full-provider drills pass, one for each provider. Each drill includes a second failure while the provider is still down.

---

## 5. Posting money

### 5.1 The API

```
POST /v1/transfers        Idempotency-Key: <UUID>
{ "from_account": 123, "to_account": 456, "amount_minor": 5000, "currency": "USD" }
```

| Answer | Meaning |
|---|---|
| `201` | Posted. A retry with the same key gets the same body with `200` |
| `202` | Accepted: the payer is debited, and the payee's cell will answer (§7). From step 2 |
| `422` | Declined, or the key was used before with a different request. Final for this key |
| `421` | This writer doesn't own the account. The gateway refreshes its map and retries |
| `503` | Try again with the **same** key. The outcome may be unknown |

`GET /v1/accounts/{id}/balance` returns the balance and the time it is from.

### 5.2 One key, one result

`txn_id` is UUIDv5 of the key, `uuid.NewSHA1(uuid.NameSpaceOID, key)`. The request hash is stored with the key.

| What happened before the retry | What the retry gets |
|---|---|
| The request never arrived | It runs once |
| It committed, but the answer was lost | The stored answer |
| It is in a batch right now | It waits for that batch |
| The writer died with it | Nothing was committed, so it runs once on the new owner |
| The commit's outcome is unknown | The stored answer if it committed, or it runs once |
| It was declined | The same decline |
| The key came with another request | `422`, and nothing posts |

There is no "in progress" state to get stuck in, because the key and the money commit together (R4). Key rows are kept for 30 days. After that, the writer still finds the transaction by its `txn_id` and rebuilds the answer.

### 5.3 The batch

The writer gathers up to 50 items or 5 ms, whichever comes first, and commits them as one transaction:

1. Read the fence and compare the epoch.
2. Read every key and every account at once.
3. Decide each item in memory, in order. A decline writes only its key row.
4. Assign `seq`, `account_seq`, `outbox_seq` and `tenant_seq`, and compute the hash chain. Only items that post get numbers.
5. Write each table with one array insert, then the counters.
6. Commit, and wait for one confirming copy.

Batches commit one after another. That is what makes gap-free numbers and a hash chain cheap: no lock is held across commits, and overdraft checks see the latest balance.

If the database refuses a batch, the writer runs its items again one by one, so one bad item can't fail the others. A refusal by a constraint is stored under the item's key. A timeout or a full disk never is, because it says nothing about the item.

**Measured** ([P-3](../../probes/p3-batch-cost/RESULT.md), one machine, nearly empty tables): 2,430 postings/s at p99, and a posting p99 of 17.5 ms at 235/s, the busiest cell expected. Plan with ~1,000/s until this has run with real history and a real network.

### 5.4 The fence

```sql
-- First statement of every batch. A different epoch means: stop, write nothing.
SELECT epoch, pg_current_xact_id(), pg_backend_pid()
FROM cell_fence WHERE cell_id = $1 FOR SHARE;
```

`FOR SHARE` conflicts with the new owner's `UPDATE`. So an old batch commits before the raise, where the new owner finds it, or it reads the new epoch and stops. In [P-2](../../probes/p2-fence/RESULT.md) no old batch landed after the raise in 3,000 takeovers. Without `FOR SHARE`, 2,078 did.

The fence lives in each copy, so it stops old **writers**, not old **primaries**. §6 deals with those.

### 5.5 When a commit returns an error

The `COMMIT` has a 1 s limit of its own and is never cancelled by a shutdown. If it returns an error, the batch may still be committed (R11). The writer answers `503` for every item in it, stops taking work, and finds out:

1. Read the primary's WAL position, and wait up to 5 s until a confirming copy has flushed past it. If none does, give the lease back.
2. Ask `pg_xact_status` for the batch's transaction. `in progress` can be a commit that is still waiting for its copy, so ask again for up to 1 s.
3. Still `in progress`: the `COMMIT` never arrived, and the session is an orphan that holds locks. End it, checking the transaction ID in the same statement, and ask again.
4. If the answer is `committed`, repeat step 1. A late `COMMIT` can be newer than the first position.
5. Read the counters and the chain head again, and carry on.

In [P-5](../../probes/p5-unknown-commit/RESULT.md) this gave the right answer for all 207 unknown commits, and 116 of them had committed.

**Settings for batch connections only**

| Setting | Value | Why |
|---|---|---|
| `statement_timeout` | 500 ms | A batch never waits long for a lock. It doesn't cut a commit short |
| `idle_in_transaction_session_timeout` | 2 s | Ends most orphans before step 3 has to |
| Second dial | Refused | By default the Go driver sends a cancel request when a `COMMIT` times out. That ends the wait for the copy and shows a row that no other copy has (seen in P-5) |

### 5.6 Money

Amounts are integers in the currency's minor unit, never floats. The number of decimals comes from the currency (JPY 0, USD 2, BHD 3). Adding two currencies is an error. Splitting an amount gives parts that add up exactly (`ledger.Allocate`).

---

## 6. Takeover

This is where a mistake costs the most: two writers for one cell means money spent twice.

### 6.1 Three things that can be stale

| What is stale | What stops it |
|---|---|
| A **writer** that wakes up after a pause | The epoch in `cell_fence` (R5) |
| A **primary** that is still running somewhere | Its copies were told to stop following it, so nobody confirms its commits (R9) |
| A **candidate** that froze in the middle of a takeover | Every command carries its epoch, and each copy refuses an old one (§6.4) |

None of these covers another. The lease only says when a new owner may start.

### 6.2 The lease

One lease per cell: 10 s, renewed every 2 s. With the lease goes a **checkpoint**, saved every second:

| Field | Meaning |
|---|---|
| `last_seq`, `chain_head` | The last posting that was confirmed, and its hash |
| `outbox_hwm` | How far the relay has published |
| `epoch` | The last epoch that may have served |
| `ackers` | The copies whose confirmation that owner may have relied on (R8) |

A checkpoint that returned an error may or may not have been saved, so nothing may depend on it. It can still take effect later, but only until the next write for the same cell. R8 already allows for that.

**Close to the end of the lease.** With less than 2 s left, the writer starts no new batch and answers `503`. That leaves time for a `COMMIT` in flight, which has a 1 s limit. If a renewal arrives before the lease ends, the writer carries on. If none does, it stops for good. This only keeps a dying owner tidy: the fence protects the money (R5). So a late renewal costs a short pause, not a takeover.

**What the lease store has to guarantee.** A confirmed checkpoint is never replaced by an older one. If it were, the next owner could skip a copy that holds the last confirmed postings.

**Client settings,** from worklease's tests and ours:

| Setting | Value | Without it |
|---|---|---|
| `DialKeepAliveTime` | 10 s | When a member's host vanished, all 64 test leases were lost in each of 3 runs |
| `DialKeepAliveTimeout` | 3 s or less | The same |
| Limit for each request, sent again to another member | 500 ms | When a member hung, 36 to 53 of 64 leases were lost in each of 4 runs |

**These settings need worklease v1.1.0.** On earlier versions of its etcd backend, the request limit itself can end healthy leases, and a late checkpoint can replace a newer one.

With them, worklease reports no lost lease in 20 runs with a member killed, hung or cut off.

**The margin.** The writer pauses 8 s after its last successful renewal, so the longest gap between two renewals has to stay below that. Longest gaps with one of three members hung, on one machine. The first row also has members killed and cut off:

| Renewed every | Time per flush | Longest gap | Measured by |
|---|---|---|---|
| 3 s | Fast | 7.7 s | worklease, with its fix |
| 3 s | 0.2 ms | 5.0–7.0 s in 6 runs | Us, before the fix |
| 3 s | 4 ms | 6.4–8.5 s in 6 runs | Us, before the fix |
| **2 s** | 0.2 ms | 4.5–6.1 s in 6 runs | Us, before the fix |
| **2 s** | 4 ms | 5.0–6.5 s in 6 runs | Us, before the fix |

None of our 24 runs lost a lease, but at 3 s the writer would have paused in one of them. Renewing every 2 s leaves at least 1.5 s. It costs 64 cells about 11 more writes a second, on top of 85.

**etcd needs fast storage: under 4 ms per flush.** It flushes every write to disk before it confirms it.

| Time per flush | Leases lost, of 64 |
|---|---|
| 0.1–0.3 ms | None |
| 4 ms | One, in one of worklease's 8 tests at a 3 s renewal. None in 9 of ours at 2 s, with a member hung or killed |
| 10 ms | 18–20 in each of 4 runs with a hung member, at a 2 s renewal. Before the fix, which may account for some |
| ~20 ms | Most, with no member failing (worklease) |

So etcd gets a disk of its own, never one it shares with PostgreSQL, and `etcd_disk_wal_fsync_duration_seconds` watches it. Measure the chosen disk before anything else. A 60 s lease survived slow disks, but it isn't a way out here: losing a location would then stop writes for over a minute, and the target is 30 s.

**More leases than 64.** In step 2 each cell also gets a verifier in three locations and a consumer, so about 320 leases share this etcd. With 320 on a fast disk and a hung member, one lease was lost in one of 4 runs while 320 candidates each polled 10 times a second. With one poll a second, none was lost in 4 runs, and the longest gap was 7.1 s. Everything shared two CPU cores, so this shows a risk, not a limit. Only a cell's own candidates should poll fast, and P-1 has to run with 320 leases.

**Keep etcd's leader in C.** A new leader starts every lease again at its full 10 s. With the leader in C, losing A or B causes no election. etcd doesn't move the leader back by itself, so `etcd_leader_outside_c` warns and an operator moves it.

### 6.3 The epoch

The epoch is the lease's fencing token with a **generation** in front: `generation × 2^48 + token`. Tokens rise only within one lease store. If the store is replaced or restored, its tokens start lower, and without the generation every cell would refuse its next owner.

- The generation is stored in the lease store itself, one higher than the store it replaces.
- A candidate reads its local copy's epoch before touching anything. If that is higher than its own, it stops.
- Replacing the store is a planned stop for all cells. Copy the checkpoints into the new one first.

### 6.4 The agent

One agent runs next to each copy. The split is strict: **the owner decides, the agent changes a PostgreSQL's role, and the writer changes rows.** The agent never decides to promote anything, and PostgreSQL's own failover tools are off, so there is one referee per cell.

**What it remembers,** in a file next to the data directory, because a copy's database is read-only:

- the highest epoch it has obeyed. A command with a lower one is refused, and a new one is saved *before* the command runs (`Gate` in `cellowner`);
- the epochs at which this copy was promoted, and the one it last followed. Only a rewind or a rebuild clears them.

| Command | Effect | Repeating it |
|---|---|---|
| `Admit(epoch)` | Accept the epoch, change nothing | Harmless |
| `Detach` | Stop following anyone | Harmless |
| `CatchUp(from)` | Stream what is missing from another copy | Continues |
| `Follow(primary)` | Follow this primary | Harmless |
| `Promote` | Become the primary. No copy counts yet | Harmless |
| `Demote` | Stop being the primary | Harmless |
| `Count(names)` | Make PostgreSQL wait for one of these copies, and hold decoding back for them | Harmless |
| `Settle` | Run a `CHECKPOINT` while serving | Harmless |
| `Stop` | Shut down cleanly | Harmless |
| `Status` | Timeline, flushed position, newest epoch row it can read | Needs no epoch |

Commands on one copy run one at a time, and every call returns by its deadline even if the disk doesn't.

### 6.5 The order

```mermaid
%%{init: {'theme':'dark'}}%%
sequenceDiagram
    participant L as Lease store
    participant O as New owner (location B)
    participant B as Copy B
    participant C as Copy C
    Note over L: A is gone. Its lease ends.
    L-->>O: lease, token 43, last checkpoint (copies B and C may have confirmed)
    O->>B: read the stored epoch: 42, so 43 may go on
    O->>B: 1. detach at 43
    O->>C: 1. detach at 43
    Note over B,C: Whatever A still does, nobody confirms it.
    O->>B: 2. catch up from C, which is ahead
    O->>B: 3. promote. No confirmation counts yet.
    O->>C: 3. follow B
    O->>B: 4. raise the fence to 43, committed on B alone
    C-->>O: 5. C shows epoch 43, so its confirmations count
    O->>B: 6. verify the log from the checkpoint
    O->>L: 7. checkpoint: epoch 43, copies = C
    O->>O: 8. publish the owner, start the writer
```

**Why catch up first.** One confirmation is enough for a commit, so the last postings may be only in C. Promoting B without them would lose confirmed money with no alarm.

**Why C must show the epoch.** A copy left from a half-finished promotion can have another history and a *longer* log. PostgreSQL then believes that it already has every new commit. On PostgreSQL 17 such a copy confirmed three commits and held none of them. A copy that can show the new epoch's row shares the primary's history.

- Between 3 and 5 the primary waits for a copy name that doesn't exist. An empty list would do the opposite and let every commit through.
- The fence itself commits locally. Nothing has been served yet, so nothing can be lost.

```sql
-- Step 4, one transaction. If the UPDATE matches no row, a higher epoch exists:
-- roll back, because the second row is what makes a copy count.
SET LOCAL synchronous_commit = local;
UPDATE cell_fence SET epoch = $2 WHERE cell_id = $1 AND epoch <= $2;
INSERT INTO cell_owners (epoch, location) VALUES ($2, $3) ON CONFLICT DO NOTHING;
```

**Which copies must answer.** Step 1 has to reach every copy in the last checkpoint's `ackers`. The set changes while a cell serves:

- **A copy leaves** when its flushed position hasn't passed where the log was 10 s ago. PostgreSQL stops counting it, the remaining copy flushes everything so far, and then the checkpoint drops it.
- **A copy joins** in the opposite order: first the checkpoint, then PostgreSQL.

**One exception:** the copy that was the primary at the recorded epoch already holds everything, so its candidate doesn't need the others to answer.

### 6.6 Deadlines and times

Renewal talks to etcd, not to the disk, so a candidate with a stalled disk would keep the lease for as long as the disk hangs. Every step therefore gets 5 s. Verifying the log may rightly take long, so its limit is 5 s *without progress*. While the cell serves, the call that maintains the confirming set gets 1 s. A candidate that runs out of time gives the lease back and lets the other one try.

| What happens | Write pause |
|---|---|
| A location is lost | ~14–20 s: 10 s for the lease, ≤ 0.75 s to notice, 3.5–6.5 s of steps, ≤ 1.5 s for a call to a dead member |
| The same, with etcd's leader in it | ~16–24 s |
| A server fails, its writer survives | ~5–9 s: the writer gives the lease back at once |
| A location is slow, not dead | ~15–23 s, once |
| Planned handoff | ~4–7 s |

All estimates, except that expiry plus acquire took 9.6–10.6 s, or 12.8–14.5 s with the leader lost, on three etcd nodes on one machine.

### 6.7 Planned handoff

For maintenance, a deploy, or moving a cell to another location.

1. The request names the current epoch, so it can trigger only one handoff.
2. The owner runs `Settle` while it still serves. If that takes over a minute, the handoff is postponed and nothing is lost.
3. It stops taking work, finishes its batches, stops its PostgreSQL cleanly and gives the lease back, marked as finished.
4. It stays out of the race for 1 s, or it would win its own lease back.
5. The candidate at the cell's home polls every 100 ms and the other every 750 ms, so the home one nearly always wins. The steps are the same as in §6.5, with nothing to catch up.

To move a cell, change its home in the directory first. If the wrong candidate wins, the cell is still safe, and the move is tried again.

### 6.8 Repairs

A takeover never rewinds or rebuilds a copy. An interrupted `pg_rewind` can ruin it, and on the same timeline number it does nothing and reports success. A candidate whose own copy needs repair gives the lease back.

The repair job does the rest. It looks up the copy's remembered epochs in the primary's `cell_owners`. If all are there, it rewinds. If one is missing, that history never became official, and it rebuilds the copy from a base backup.

**After a move there is no spare.** A cell that moved to B runs on B's only copy, and C is never promoted. Until the repair job has built another, losing that server closes the cell. So each serving location keeps spare servers, the rebuild starts at once, and `cell_promotable_copies` shows which cells are exposed.

---

## 7. Transfers between cells

About 15% of transfers cross customers, and most of those cross cells. No transaction spans two cells. Each cell keeps a **clearing account** for every other cell, and the money passes through it.

```mermaid
%%{init: {'theme':'dark'}}%%
sequenceDiagram
    participant K as Client
    participant S as Cell 1 (payer)
    participant D as Cell 7 (payee)
    K->>S: transfer 50.00 from X to Y
    S->>S: one batch item: debit X, credit clearing-to-7, transfer SENT
    S-->>K: 202 accepted
    S->>D: deliver, again and again until answered
    alt Y can receive
        D->>D: one batch item: debit clearing-from-1, credit Y, store CREDITED
        D-->>S: CREDITED
        S->>S: SENT to CREDITED
    else Y is closed or frozen
        D->>D: one batch item: store REJECTED, no money moves
        D-->>S: REJECTED
        S->>S: SENT to REVERSED: debit clearing-to-7, credit X
    end
```

**Why money can't appear.** The payer is debited first, and the payee's cell stores one answer for good (R12). So a late delivery can't credit a transfer that was already reversed. The worst case is a delay.

```sql
-- Payer's cell. The relay delivers every row still in SENT, oldest first, on each start.
CREATE TABLE transfers (
  txn_id       UUID   PRIMARY KEY REFERENCES transactions,
  payer        BIGINT NOT NULL REFERENCES accounts,
  payee_cell   TEXT   NOT NULL,
  payee        BIGINT NOT NULL,
  amount_minor BIGINT NOT NULL CHECK (amount_minor > 0),
  currency     CHAR(3) NOT NULL,
  state        TEXT   NOT NULL DEFAULT 'SENT' CHECK (state IN ('SENT', 'CREDITED', 'REVERSED'))
);
CREATE INDEX transfers_unanswered ON transfers (txn_id) WHERE state = 'SENT';

-- Payee's cell.
CREATE TABLE inbound_transfers (
  transfer_id  UUID   PRIMARY KEY,
  source_cell  TEXT   NOT NULL,
  payee        BIGINT NOT NULL,
  amount_minor BIGINT NOT NULL,
  currency     CHAR(3) NOT NULL,
  outcome      TEXT   NOT NULL CHECK (outcome IN ('CREDITED', 'REJECTED'))
);

-- Payer's cell. A transfer can be reversed in full once.
CREATE TABLE transfer_reversals (
  original_txn_id UUID PRIMARY KEY REFERENCES transactions,
  reversal_txn_id UUID NOT NULL UNIQUE
);
```

- **Two payers can send the same key.** Their transfers then have the same ID. So the payee's cell also compares the source, payee, amount and currency. If they differ, it answers `REJECTED`, which refunds that payer, and pages.
- **Every state change needs the old state:** `UPDATE transfers SET state = 'REVERSED' WHERE txn_id = $1 AND state = 'SENT'`. The reversal posts only if one row changed.
- **The relay reads the `transfers` table, not the event stream,** so a broken topic can't delay money. A cell that is down delays only its own transfers.
- **Every reversal starts in the payer's cell** and claims a row in `transfer_reversals`, whoever asked for it.

**Busy bank accounts**

- **Many credits** (a large merchant): each cell keeps a child account that takes credits locally and moves them to the parent every few seconds. Debits happen only at the parent.
- **Many debits** (payroll, incoming wires): each cell gets a settlement account that is funded before the batch, so each item stays in the customer's cell. It never goes below zero. If it runs short, the rest of the batch waits for a top-up.

---

## 8. Proving the books

Three checks, because each finds what the others can't.

| Check | Question | How often |
|---|---|---|
| **Hash chains** | Do all copies hold the same history? | A verifier in each location recomputes its copy's chain and publishes the head every 10,000 entries |
| **Control totals** | Does the money add up? | Hourly per cell: debits and credits sum to zero. Daily for the bank: balances equal all entries ever posted |
| **Clearing pairs** | Did every transfer between cells arrive? | Hourly: each pair of clearing accounts nets to what is still in flight |

Each copy also reports the count and a digest of its outbox rows, because the hash chain covers entries only.

Every verifier keeps its place in a lease's checkpoint, so a crash doesn't make it start over. A verifier that stops produces silence, not errors, so its age is a signal of its own.

**The archive.** Every day each cell's entries and its chain head go to storage that can't be rewritten. From step 3 it is in two providers. A daily root over all heads is signed with a key held outside both. The archive is written from the ledger, not from events.

---

## 9. Reading balances

- **Reads that decide money** go to the writer.
- **Reads for display** go to a copy, normally less than 100 ms behind, and carry the time they are from.
- **While a cell is paused,** a surviving copy answers. If its data is more than 5 s old, the app shows "updating" instead of a number.

There is no balance cache at first. 250,000 reads/s is about 3,900 for each cell. Add a cache if a copy can't keep up, and never use it to approve anything.

---

## 10. Events

Every posting writes its event in the same transaction, and the relay publishes it afterwards. The worst case is a late event, never a missing one.

- The relay sends only rows whose commit the writer saw confirmed.
- The log is Kafka-compatible with one partition per cell. From step 3, each serving provider has its own log, and consumers read both.
- `outbox_seq` has no gaps, so a consumer notices a missing event at the next one and asks the cell for it. It doesn't have to know which location failed.
- `event_id` is UUIDv5 of `txn_id` with `cell + ":" + kind`. A cross-cell transfer makes an event in each cell, so `txn_id` alone would make one look like a copy of the other.
- Delivery is at least once. A consumer makes its effect idempotent by `event_id`.

`consumers.md` will hold the full contract. The `consumer` package already does the merging, the gap filling and the checkpoints.

---

## 11. Numbers

| Quantity | Value | Basis |
|---|---|---|
| Per cell | 23 transfers/s average, 78 at peak, 235 at three times the peak | 1,500 and 5,000 ÷ 64 |
| Round trip between locations | < 1 ms between zones, ~1–2 ms between providers in one metro | Distance. Measure the real link: some region pairs aren't in the same metro |
| Batch commit | p99 ≤ 20 ms. Measured 10.2 ms with a 1.5 ms round trip | P-3 |
| WAL | ~3 KB per transfer | Assumed |
| Growth | ~390 GB a day for the bank, ~6 GB for each cell and copy | 130 million transfers a day × 3 KB |
| Rebuilding a copy | ~13 min for a cell of 190 GB | One month of data, 250 MB/s |

**How many cells share a server.** Start with 8 copies per server: 4 primaries and 4 copies of cells homed elsewhere. That is 8 servers in each location for 64 cells, plus a spare one in A and in B. One server failure then pauses 4 cells, not 8, and leaves 4 others with one copy fewer. CPU isn't the limit: 4 cells at their worst need ~940 postings/s.

**Disk is the limit.** At 6 GB a day, a cell grows by about 2.2 TB a year in each copy, so 8 of them add ~18 TB a year to a server. Five years don't fit. History has to leave the cell after some months, with a small table left behind to find old transactions by `txn_id`. That isn't designed yet (§15).

---

## 12. Failures

| Failure | What customers see | What happens | First signal |
|---|---|---|---|
| Writer process crashes | A short pause, `503` | The lease ends or is released, and a candidate takes over | `cell_write_unavailable_seconds` |
| A server fails | 4 cells pause ~5–20 s | §6.5, then the repair job | `cell_write_unavailable_seconds` |
| A location is lost | Its cells pause ~14–24 s | The same for every cell at once | `ledger_epoch_changes_total` |
| A location is slow | Its cells pause ~15–23 s, once | A step runs out of time, and the other location goes next | `takeover_step_seconds` |
| A location is cut off but running | The same as lost | It can't confirm commits or renew leases, so it stops by itself | `commit_wait_seconds` |
| C is lost | Nothing | No spare is left. Freeze planned moves until it is back | `confirming_copies` |
| Two locations are lost | Writes stop | Fail closed. Going on without a second copy needs two approvals and an audit record | `takeover_blocked` |
| etcd loses its majority | Writes stop everywhere within 10 s | Fail closed | `lease_store_healthy` |
| The directory loses its majority | Nothing, until a cell has to move | Gateways use the last map. No cell can change owner | `directory_healthy` |
| A commit times out | `503` for up to 50 requests | §5.5 | `commit_unknown_total` |
| The log ends before the checkpoint | The cell stays closed | Confirmed postings are missing from this copy. The cell is frozen until an operator has compared every copy | `cell_frozen` |
| Copies hold different histories | Nothing | Freeze moves, find the odd one of three, rebuild it | `chain_mismatch_total` |
| A transfer stays unanswered | The payee waits | The relay repeats it. After 5 minutes a person looks | `transfer_pending_age_seconds` |
| A repair is running and the last server fails | The cell stays closed | Wait for the other location, or finish the repair | `cell_promotable_copies` |

---

## 13. Signals

| Signal | Warn | Page | Step |
|---|---|---|---|
| `batch_commit_seconds` | p99 > 20 ms | p99 > 100 ms for 5 min | 0 |
| `posting_seconds` (arrival to commit) | p99 > 50 ms | p99 > 200 ms for 5 min | 0 |
| `commit_unknown_total` | ≥ 1 | > 3 in 10 min | 0 |
| `idempotent_replay_total` | 10x normal | — | 0 |
| `outbox_unpublished_age_seconds` | > 30 s | > 120 s | 0 |
| `commit_wait_seconds` (for a copy) | p99 > 10 ms | p99 > 500 ms for 1 min | 1 |
| `confirming_copies` (streaming and less than 10 s behind) | < 2 | 0 | 1 |
| `cell_promotable_copies` | < 2 for 5 min | < 2 for 2 h | 1 |
| `cell_write_unavailable_seconds` | > 20 s | > 30 s | 1 |
| `ledger_epoch_changes_total` | > 1 per hour, unplanned | Many cells in 1 min | 1 |
| `takeover_step_seconds` (by step) | p99 > 3 s | — | 1 |
| `takeover_blocked` | — | 1 for 30 s | 1 |
| `stale_writes_refused_total` (by place) | ≥ 1 | > 1 per min | 1 |
| `cell_frozen` | — | 1 | 1 |
| `lease_renewal_gap_seconds` | > 5 s | > 7 s | 1 |
| `checkpoint_failures_total` | > 0 for 1 min | — | 1 |
| `lease_store_healthy` | — | 0 | 1 |
| `etcd_disk_wal_fsync_duration_seconds` (etcd's own, each member) | p99 > 2 ms for 5 min | p99 > 4 ms for 5 min | 1 |
| `etcd_leader_outside_c` | 1 for 5 min | — | 1 |
| `candidate_waiting` (a healthy candidate exists) | < 1 for 5 min | — | 1 |
| `directory_healthy` | — | 0 | 2 |
| `transfer_pending_age_seconds` | p99 > 5 s | any > 5 min | 2 |
| `transfer_key_reused_total` (§7) | — | ≥ 1 | 2 |
| `clearing_imbalance_minor` | — | Not what is in flight, 15 min after the cutoff | 2 |
| `control_total_breaks_total` | — | ≥ 1 unexplained | 2 |
| `chain_mismatch_total` | — | ≥ 1 | 2 |
| `job_checkpoint_age_seconds` (verifiers and repairs) | > 30 s | > 120 s | 2 |
| `synthetic_transfer_success` (each pair of cells every 10 min) | — | 0 for 1 min | 2 |
| `location_link_seconds` | p99 > 5 ms | Link down | 3 |

Labels are the cell, the location and a few fixed names, which is a few hundred series for each signal. Accounts, customers and transactions are never labels. They belong in traces. From step 3, metrics and alerts must survive the loss of either provider.

---

## 14. Choices

| Choice | Instead of | Why | What it costs | Think again if |
|---|---|---|---|---|
| One home cell per account | A database that spans providers | ~85% of transfers stay in one cell, so most commits need one short wait | Clearing accounts, and a pause of ~20 s when a home is lost | More than ~30% of transfers cross cells and must confirm on both sides at once |
| One writer with batches | Row locks taken in account order | A gap-free sequence and a hash chain serialize commits anyway | The writer decides in memory, so a refused batch runs again item by item | A cell needs more than ~1,000 postings/s |
| 64 cells from launch | One database, split later | Splitting is the hard migration | Clearing before launch, and 64 PostgreSQL instances to run | The bank is certain to stay small |
| The lease holder promotes | A failover tool with its own election | Two referees can disagree | We write and test the agent ourselves | A tool can be driven by our lease and fetch missing WAL first |
| Two serving locations and one that only holds data | Three that serve | The same shape in every step, and etcd's leader has a quiet home | C's servers mostly wait | A third provider is wanted for traffic |
| Copies within one metro | Copies across regions | 1–2 ms for each commit instead of ~65 ms | Losing the metro loses a few seconds, once a remote copy exists | A regulator demands no loss even then |
| etcd for leases | PostgreSQL for leases | A lease store in one place would be the single point of failure | One more system to run | The bank stays in one provider for good |

---

## 15. Open items

**To design**

| Item | Needed by |
|---|---|
| Moving old history out of a cell, and finding it by `txn_id` | Step 2 |
| Moving copies and etcd members from zones to providers: rehearse §4, step 3 | Step 3 |
| The edge, identity and keys without a single provider | Step 3 |
| The generation and the directory's restore, as written runbooks | Step 2 |

**To measure**

| Item | Now | Probe |
|---|---|---|
| Every confirming copy really has the commit, with a real agent | Tried once without an agent | P-7 |
| A stalled disk at every line of a takeover, and while serving | Fakes only | P-8 |
| Lease expiry with worklease's own etcd backend | A prototype backend | P-1 |
| A whole takeover, 100 times | ~14–24 s, estimated | P-4 |
| A `CHECKPOINT` and a clean stop under load | Under 5 s, assumed | P-9 |
| A transfer delivered twice | The SQL only | P-6 |
| The 1.5 s or more between the longest renewal gap and the writer's pause | One machine, before worklease's fix | P-1 |
| Leases with ~320 holders and the real disks | One machine: 64 holders, and 320 in 8 runs | P-1 |

**Starting values to tune:** 50 items or 5 ms per batch; 10 s lease, 2 s renewal, a pause with 2 s left; 500 ms per etcd request; 5 s per takeover step; 10 s before a lagging copy leaves the set; 100 ms and 750 ms polls.

---

## 16. Where the earlier sections went

Code comments and probe results cite design v1.26.

| v1.26 | Here |
|---|---|
| §3.3 | §7 |
| §4.2 | §6.2, §6.3 |
| §4.3 | §5.4 |
| §4.4 | §5.3, §5.5, §6; the code is in `cellowner` |
| §4.5 | §6.4–§6.8 |
| §5.1, §5.2 | §5.2, §10 |
| §5.3 | §5.6 |
| §5.4, §5.5 | §8 |
| §5.7 | §9; card stand-in goes to `cards.md` |
| §5.8, §5.9, §13.1 | §10; the rest goes to `consumers.md` |
| §6 | `migration.md` |
| §7 | §11 |
| §8, §9 | §12, §13. Some signals have shorter names |
