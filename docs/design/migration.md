# Migration design

**Status:** draft, with known problems (§13). **Date:** 2026-12-27.

How a bank that already runs a ledger moves to the one in [`ledger.md`](ledger.md), a cell at a time, with a way back at every step.

A bank that starts on the new ledger doesn't need this document.

**The idea:** the old ledger stays in charge while the new one proves that it gives the same answers. Then one cell's customers move at a time. The old ledger is kept up to date in reverse, so any cell can go back in under a minute.

---

## 1. What this assumes

**About the old ledger ("legacy")**

- One primary on PostgreSQL or something compatible, such as Aurora PostgreSQL.
- Double-entry rows, and a `transactions` row that holds each request's key and hash. If the keys are kept in another store, they have to be written to that row first.
- Its change log can be read in commit order (CDC).
- Each row also names the bank and the payer's account. The program that applies CDC computes the cell's `txn_id` from the bank, the payer and the key, by the [formula in `ledger.md`](ledger.md#52-one-key-one-result). Legacy keeps its own IDs. Without this, a retry after a move would look new and pay twice.
- Keys are UUIDs. If legacy accepts other text as a key, both sides turn it into a UUIDv5 the same way.
- Its account numbers are translated once, by a table, into numbers that [carry a bucket](ledger.md#31-cells-and-locations).

**About the new ledger**

- It has finished step 2, so cells, takeover, clearing and reconciliation work.
- **Don't combine the migration with steps 3 and 4.** Finish one before starting the other. Either order works.

---

## 2. The rungs

```mermaid
flowchart TB
    R0["Rung 0: prepare. New columns in legacy, empty cells"]:::cp
    R1["Rung 1: shadow. Cells copy every legacy posting"]:::svc
    R2["Rung 2: compare. The new writer decides, legacy answers"]:::svc
    R3["Rung 3: move cell by cell. Legacy is kept current in reverse"]:::svc
    R4["Rung 4: finish. Legacy becomes read-only"]:::store
    R0 -->|"an empty cell survives a takeover"| R1
    R1 -->|"14 days, no unexplained break"| R2
    R2 -->|"10 million requests, no different decision"| R3
    R3 -->|"every cell moved, 2 weeks without a rollback"| R4
    R1 -. "stop copying" .-> R0
    R2 -. "stop comparing" .-> R1
    R3 -. "give a cell back in under 1 min" .-> R2
    classDef svc fill:#1f4e8c,stroke:#90caf9,color:#fff
    classDef store fill:#7b1f2e,stroke:#f48fb1,color:#fff
    classDef cp fill:#b26a00,stroke:#ffe082,color:#fff
```

| Rung | What happens | To go on | To go back |
|---|---|---|---|
| **0. Prepare** | Add the tables and columns of §4 to legacy. Assign customers to cells | An empty cell survives a takeover drill | Drop the additions |
| **1. Shadow** | Copy balances and the last 31 days from a consistent snapshot, then follow CDC from that exact position. Each cell builds its own chain | 14 days with a month-end in them, no unexplained break in the control totals, CDC lag p99 < 5 s | Stop copying |
| **2. Compare** | Send each request to the new writer too, for a decision only. Legacy answers the customer | No different decision in 10 million requests and 2 weeks | Stop comparing |
| **3. Move** | One cell, then 5%, 25%, 50%, 100%. Start with employees | 7 days for each wave: no broken rule, no unexplained break, reverse sync lag p99 < 5 s, one takeover drill. A month-end before 50% | §7, under 1 minute for a cell |
| **4. Finish** | Stop reverse sync. Legacy becomes read-only and is kept | One audit cycle, and 2 weeks without a rollback | Start reverse sync again, while legacy exists |

**"Unexplained" has a strict meaning.** A program sorts every difference into a named class: `version_behind` (the shadow hadn't caught up), a transfer still in flight, or a reversal not mirrored yet. Anything else blocks the gate. A person can add a class only with a written cause and two signatures. For money the gate is zero, not a small percentage.

**Why a snapshot *position* matters.** Record the log position, take the snapshot as of that position, and stream from it. Applying a change twice does nothing, because changes are applied by the cell's `txn_id`. Any other order leaves a gap or counts something twice.

---

## 3. Two ledgers, one authority

During rung 3 both ledgers hold every customer's balance, and data flows both ways. Seven rules keep that correct.

| # | Rule | Without it |
|---|---|---|
| **M1** | Every customer has one authority, legacy or a cell. The other copy is a mirror, and bank totals leave mirrors out | Customers are counted twice |
| **M2** | Each side's own database says whether it may post, in a row that every posting reads | A crash leaves two writers |
| **M3** | One side has durably stopped before the other starts | The same |
| **M4** | Rows written by reverse sync carry `origin = 'reverse_sync'`, and forward CDC drops them | A posting travels in a circle |
| **M5** | Reverse sync copies **entries**, never transfers | A payee is credited twice |
| **M6** | Nothing moves while its transfers are in flight | A side inherits money that it doesn't know about |
| **M7** | Each event comes from exactly one side, and consumers can see where one ends and the other begins | Events are missed or repeated |

**Legacy is "cell 0".** A transfer between a moved customer and one who hasn't moved uses the same clearing protocol as any two cells ([`ledger.md` §7](ledger.md#7-transfers-between-cells)). This needs new code in legacy. Its ordinary transfer code treats a known key as a repeat, so if reverse sync had written that row first, the payee would never be paid. Only `inbound_transfers` may decide whether a delivery is a repeat.

**Shadow cells use a suspense account.** In a shadow, the side of a posting that belongs to another cell is booked to `legacy-suspense`, not to clearing. Otherwise the whole shadow period's net flow would arrive at the move as an unexplained clearing balance. The account is left out of all totals and stops changing at the move.

---

## 4. What the databases need

**In each cell,** the fence row gains a mode. A cell starts as a `shadow`, fed by CDC, and becomes `serving` when it moves.

```sql
ALTER TABLE cell_fence
  ADD COLUMN mode              TEXT   NOT NULL DEFAULT 'shadow' CHECK (mode IN ('shadow', 'serving')),
  ADD COLUMN authority_version BIGINT NOT NULL DEFAULT 0,  -- which move set the mode
  ADD COLUMN fenced_until      TIMESTAMPTZ,                -- until then, no new customer postings
  ADD COLUMN served_seq        BIGINT NOT NULL DEFAULT 0;  -- the last seq posted before the cell closed

-- The suspense account of §3 can be below zero, like a clearing account.
ALTER TABLE accounts
  DROP CONSTRAINT account_class,
  DROP CONSTRAINT balance_floor,
  ADD CONSTRAINT account_class CHECK (class IN ('customer', 'clearing', 'settlement', 'sub_ledger', 'suspense')),
  ADD CONSTRAINT balance_floor CHECK (balance_minor >= floor_minor OR class IN ('clearing', 'suspense'));

-- Every batch reads all of it. The database's clock judges the fence, by
-- clock_timestamp(): now() stands still while a transaction waits for a lock.
SELECT epoch, mode, coalesce(fenced_until > clock_timestamp(), false) AS fenced,
       pg_current_xact_id(), pg_backend_pid()
FROM cell_fence WHERE cell_id = $1 FOR SHARE;
```

**In legacy:**

```sql
-- Odd version = the cell has the authority. Even = legacy has it.
CREATE TABLE cell_authority (
  cell_id      TEXT   PRIMARY KEY,
  authority    TEXT   NOT NULL DEFAULT 'legacy',
  version      BIGINT NOT NULL DEFAULT 0,
  fenced_until TIMESTAMPTZ
);

-- How far each cell's entries have been mirrored. Every cell needs its row at
-- rung 0. Without it the check in §7 compares with NULL, and a first move that
-- fails could never be given back.
CREATE TABLE reverse_sync_position (
  cell_id TEXT   PRIMARY KEY,
  seq     BIGINT NOT NULL DEFAULT 0
);
```

Legacy's posting path takes a shared advisory lock for each cell it touches, in cell order, and then reads `cell_authority` in a new statement. If the authority isn't `legacy`, it answers `503`. A move takes the same lock exclusively. New shared requests queue behind a waiting exclusive one, so a move can't be starved.

Legacy also needs `origin`, the hash-chain columns, an explicit `txn_id` in its events, and the authority's version on each event.

---

## 5. Moving a cell

`cell/17/flip` is a leased job. It works out where it is from the two databases, never from its own checkpoint, because a job can die between acting and saving. `v` is the next odd version above both sides.

| # | Step | Limit | If it fails or is late |
|---|---|---|---|
| 1 | Compare everything while customers keep working: totals, keys that have a transfer, and the chain on all three copies | Hours | Nothing has happened |
| 2 | When CDC lag is under 1 s: raise legacy's fence for 10 s, and wait for transfers in flight | 5 s for 2 and 3 | Use up `v`, lift the fence |
| 3 | In legacy, one transaction: take the lock exclusively and, **only if the fence still stands**, set the authority to the cell at `v` and write the marker `cell.authority_moved` | The rest of the 5 s | The same. If it did commit, give it back |
| 4 | Wait until the cell has applied that marker | 5 s for 4 to 6 | Give it back |
| 5 | Compare again. Both sides are still now | | Give it back |
| 6 | Open: one batch item sets `serving` at `v` and writes the cell's own marker | | Read the cell's row and follow it |
| 7 | Point the directory at the cell, and start reverse sync | Until done | The wrong side answers `503` |

**Why the marker.** The lock waits for every legacy posting that already holds it, and CDC delivers in commit order. So when the cell meets the marker, it has everything. A lag check taken before the marker can't promise that.

**Why the fence expires.** If the job dies, customers are served again after 10 s by the side that had them. Because it can also expire under a slow job, step 3 checks it in the same transaction.

**Keys come along by themselves.** CDC carries the `transactions` row, and the cell writes the key with the transfer. If the cell holds a stored *decline* for that key, the posted transfer replaces it. Otherwise a customer whose payment went through would hear "declined".

**Step 5 counts only keys that have a transfer.** A cell stores its declines and legacy doesn't, so counting all keys would block every second move.

---

## 6. Giving it back

If a step fails after legacy has let go, the order is: **the cell refuses first, then legacy resumes.**

1. The cell records version `v + 1`, but only if it is still a `shadow`. From then on, a late "open" at `v` does nothing. If the cell is already `serving`, the move had succeeded, and the job goes forward.
2. Legacy resumes, with the statement in §7.

**Old commands can't undo new ones.** A frozen job can wake up and finish a step that its successor gave up on. So every change needs a higher version *and* the state it expects.

---

## 7. Rolling a cell back

The same job in the other direction, with `w` the next even version. It starts only if reverse sync has caught up.

| # | Step | Limit |
|---|---|---|
| 1 | Raise the cell's own fence, and wait for its transfers in flight | 5 s, or stop here |
| 2 | Close: one batch item sets `shadow` at `w` and records `served_seq`, only if the fence still stands | One batch |
| 3 | Reverse sync mirrors everything up to `served_seq` | 10 s while the cell has a primary |
| 4 | Legacy resumes, and the cell follows it again as a shadow | One statement |

```sql
-- Legacy resumes, after a give-back and after a rollback alike. $3 is the cell's
-- served_seq. No row changed = not yet, or a newer decision exists.
UPDATE cell_authority SET authority = 'legacy', version = $2, fenced_until = NULL
WHERE cell_id = $1 AND authority <> 'legacy' AND version < $2
  AND (SELECT seq FROM reverse_sync_position WHERE cell_id = $1) >= $3;
```

**Why the check on `seq`.** A move that was given back and a rollback that has just closed the cell look the same in both databases. But after a rollback, legacy doesn't have the cell's last postings yet. Resuming too early would let a customer spend the same money twice.

**If step 3 takes longer than 10 s,** the job opens the cell again. It first records `w + 1` in legacy, only if the authority is still the cell's. If legacy has already resumed, the rollback has succeeded.

An exhaustive model of these rules ([`model/flip.py`](../../model/flip.py): two databases, reverse sync, two jobs, commands that land late or never) visits 89,667 states. It finds none where both sides accept, none where legacy resumes without the cell's postings, and none that a job can't finish from. It doesn't cover the fence, CDC or timing.

---

## 8. How long customers can see `503`

| Case | Limit |
|---|---|
| A move that works | 10 s, usually far less |
| A move that is given back | ~11 s |
| A rollback | ~20 s |
| The job dies before the authority moves | 10 s: the fence expires |
| The job dies later | ~15 s more, for another job to take over |
| The cell loses its primary during a move | ~25–35 s |
| The cell loses its primary during a rollback | ~20–40 s |
| The cell can't open at all | No limit. An operator decides (§11) |

All are estimates. The last three are the price of never having two writers. They are also why a move starts only when all three copies and the directory are healthy, and why moves happen at quiet hours.

---

## 9. Reverse sync

It reads the cell's log through a logical slot and writes each entry to legacy's copy of that account.

- **The parent row decides nothing.** Legacy's `transactions` row can be written by reverse sync or by cell 0, whichever comes first. Both write the whole row, with the key and the hash, if it is absent.
- **Repeats are caught by `(cell, seq)`,** in the same transaction that advances `reverse_sync_position`.
- **It has to survive a takeover.** The slot is created with `failover = true`, copies run `sync_replication_slots`, and `synchronized_standby_slots` lists the confirming copies, so reverse sync never sees a posting that could still vanish. All three need PostgreSQL 17. A synced slot starts as temporary and would disappear in a takeover, so no move starts until every copy shows it as permanent.
- **When a copy is lost,** reverse sync waits for about 10 s, until that copy leaves the confirming set.

A rollback depends on this, so its lag pages.

---

## 10. What event consumers see

- **Shadow cells write no events,** so `outbox_seq` starts at 1 when a cell first serves. Reverse sync writes none into legacy.
- **A cell that moves again goes on counting** where it stopped. A number that goes back pages.
- **Both sides write a marker** at each move, one for each bank in the cell.
- **Consumers check the version, not the time.** An event from legacy with an even version is good, however late it comes. An odd version or none means that a posting skipped the check: hold it and page.
- For up to legacy's relay lag, a customer's events from the two sides can arrive mixed. Consumers that care use `account_seq` and the balance in the event.

---

## 11. Failures

| Failure | What happens | What to do |
|---|---|---|
| The job stops half-way | Customers see `503` from both sides for the times in §8 | Usually nothing: the fence expires, or the next job reads both databases and goes on |
| The cell can't answer after legacy let go | Legacy must stay closed until the cell has recorded a refusal | Get the cell an owner first. Only if no copy can be opened may an operator reopen legacy, with two approvals, after checking that no readable copy ever said `serving` at this version |
| Legacy posted for a customer it no longer owned | An event with an odd or missing version pages, and the wave stops | Look for the `txn_id` **in the cell**. If it is there, the posting is good. If not, post its twin in the cell or reverse it in legacy, with two approvals. Don't decide by `created_at`: it is when the transaction started |
| Reverse sync falls behind | Rollbacks can't start | Fix it before the next move. A slot that stalls also fills the disk |
| CDC falls behind | Moves can't start | The same |
| A shadow differs from legacy | The gate stays shut | Find the cause. Never adjust the shadow by hand |

---

## 12. Signals

| Signal | Warn | Page |
|---|---|---|
| `cdc_apply_lag_seconds` | > 5 s | > 5 min |
| `reverse_sync_lag_seconds` | > 5 s | > 60 s |
| `reverse_sync_slot_ready` (permanent on each copy) | 0 on one copy | 0 on all |
| `shadow_breaks_total` (unexplained) | — | ≥ 1 |
| `decision_mismatch_total` | — | ≥ 1 |
| `cell_flip_seconds` (how long customers have been refused, computed from both databases) | > 10 s | Move > 15 s, rollback > 25 s |
| `authority_conflict_total` (§10) | — | ≥ 1, and the wave stops |

`cell_flip_seconds` comes from an exporter outside the job. A dead job reports nothing.

---

## 13. Open items

| Item | How to close it |
|---|---|
| The job killed and frozen after every step, in both directions | A probe with two databases and a small legacy. This comes first |
| Which dates a copied entry gets. With the day of the copy, 31 days of history look as if they happened at once | Legacy's own business date and effective date. The shadow's open day follows legacy's ([`ledger.md` §5.7](ledger.md#57-dates-and-references)) |
| A shadow refuses a debit that legacy posted without funds, and then the gate never opens | Copy it as a forced debit ([`ledger.md` §5.8](ledger.md#58-what-the-bank-may-post)) |
| **Known problems.** The next seven rows come from an independent review | Fix them before any migration work |
| §5 step 2 raises the fence without the exclusive lock, so a transfer can slip past the check for transfers in flight | Raise it under the lock |
| `inbound_transfers` doesn't move with the customer, so a transfer from a third cell can be credited on both sides | CDC and reverse sync carry it. The relay looks up the payee's cell again |
| "Open" and "close" can share a batch with a payment | They are always alone in their batch, because the batch read the mode at its start |
| The cell doesn't record how far it has applied CDC | Each batch saves the position and the last marker's version |
| Only 31 days of keys are copied | Copy every posted key's ID and request hash |
| Balances without all entries fail the daily total | Book opening balances against `legacy-suspense` |
| Reverse sync has to step over entries it doesn't mirror, transfers in flight have to pass the fence, and slot sync needs `hot_standby_feedback`, `primary_slot_name` and a `dbname` | Say so in §5 and §9 |
| One key through a move, a decline, a rollback, a retry and a second move | The same setup |
| Steps 4 to 6 inside 5 s | Adding up 2 million balances took 0.14 s on one machine. Try it with a real cell |
| The size of the first copy: ~12 TB for the bank, ~5.5 h at 5 Gbps | Rung 1 |
| Advisory locks and CDC on the real legacy database | A test before rung 3, if it isn't plain PostgreSQL |
| Legacy's own schema and code | Every bank's is different. §4 is the least it needs |
