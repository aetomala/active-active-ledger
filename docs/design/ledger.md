# Ledger design

**Status:** §2, §3 and §5 are ready to build step 0 from. The later parts have known problems, listed by step in §15. **Date:** 2027-01-02.

A bank ledger that starts as one small part in one place and grows, step by step, until two cloud providers take writes at the same time. Each account always has exactly one writer. At every step the bank has a ledger that is correct and can be run.

| Document | Covers |
|---|---|
| **This one** | The rules, the parts, the five steps, takeover, transfers between cells, reconciliation |
| [`migration.md`](migration.md) | Joining from a ledger that already exists |
| `consumers.md` | The event contract, fraud, notifications, statements. Written when step 2 needs it |
| `cards.md` | Card approvals while a cell is paused. Written when a bank that issues cards needs it |

Decisions are in [`docs/adr/`](../adr/), measurements in [`probes/`](../../probes/). A number here is an **estimate** unless it links to a probe or says that it was measured.

---

## 1. Scope and targets

**What it does**

- Posts double-entry transfers between accounts of one bank. Many banks (tenants) can share the ledger.
- Rejects a debit that would take an account below its limit, which is zero unless the bank agreed to an overdraft. Two exceptions: a debit that the bank has to record because it has already happened (§5.8), and a clearing account (§7).
- Says for every entry which business day it belongs to, and from which day it counts for the customer (§5.7).
- Gives every request exactly one result, however often the client retries within 30 days (§5.2).
- Keeps an audit trail that can't be changed without anyone noticing.
- Tells other systems about every committed posting, and never misses one.
- Survives the loss of a server, then a zone, then a whole provider, depending on the step.

**What it doesn't do:** foreign exchange, interest, loans as a product, the general ledger, a second metro, and payments to other banks. It gives those systems what they need: the dates, the product of each account, and debits by the bank. **Holds belong to the ledger** and aren't designed yet (§15). An external payment is a transfer to a settlement account here. Its own process then follows it to the outside.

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

A rule holds from the step where its parts exist, and no later step may break it. A change to a rule needs an ADR, and a test should name the rule it checks.

| # | Rule | From step |
|---|---|---|
| **R1** | Every account has one home cell, and every cell has one writer at a time | 0 |
| **R2** | Every write to a cell is an item in its writer's batch. Only two things are written outside one: a new owner's fence (§5.4), and the schema with the cell's first rows (§3.4) | 0 |
| **R3** | Money moves in balanced entries that are never updated or deleted. A correction is a new entry | 0 |
| **R4** | The idempotency row commits in the same transaction as the money | 0 |
| **R5** | The database itself checks the writer's epoch in every batch. Lease timing decides when to start, never what is safe | 0 |
| **R6** | "Done" means that a copy in another location has the posting on disk | 1 |
| **R7** | A copy's confirmation counts only after the copy has shown the current owner's epoch | 1 |
| **R8** | The recorded set of confirming copies always covers the set in use: record more before using more, use fewer before recording fewer | 1 |
| **R9** | A new owner stops the old primary's copies first, catches up second and promotes third | 1 |
| **R10** | A new owner verifies what is in the log. It never runs a posting again | 1 |
| **R11** | An error on commit means "unknown", never "failed" | 0 |
| **R12** | A cross-cell transfer debits first, and the payee's cell stores its answer once, for both outcomes | 2 |
| **R13** | Sequence numbers have no gaps and never go back | 0 |
| **R14** | Nothing leaves a cell before its commit is confirmed: no answer, no event, no delivery | 0 |
| **R15** | Every key, transaction, account and transfer belongs to one bank | 0 |
| **R16** | A copy refuses a command whose epoch is lower than the highest it has obeyed | 1 |
| **R17** | Every entry has a business date, and a day that a bank has closed never gets another entry | 0 |
| **R18** | No debit leaves an account below its limit, except a forced debit by the bank, which always has a reason (§5.8). A clearing account has no limit, and neither has the suspense account of a migration | 0 |

**What "done" means at step 0:** the posting is on one disk. Losing that disk loses it. R6 ends that at step 1.

---

## 3. The parts

### 3.1 Cells and locations

A **cell** is a slice of customers with its own PostgreSQL, its own writer and its own hash chain. Customers are assigned to cells, not accounts, so a transfer between one customer's accounts never leaves the cell. There are 64 cells, numbered 0 to 63, with about 780,000 customers each.

**Why cells exist from launch.** Moving a cell between places is something this design has to do well anyway (§6.7). Splitting customers out of a shared database is a much harder job, and [`migration.md`](migration.md) shows what it takes. A bank that launches with 64 cells never has to do it.

**An account number says where to go.** Every customer belongs to one of 4,096 **buckets**, and the bucket is part of each of their account numbers:

```
account number = bucket × 10^12 + a counter within the bucket
217000000000123 → bucket 217 → cell 17
```

- The directory (§3.2) maps buckets to cells. That is 4,096 rows, where a row for each of 50 million customers would need about 31 GB of memory on every etcd member.
- A cell that gets too big gives some of its buckets to another cell. The account numbers don't change.
- A customer's bucket is chosen once, when the customer is created, and later accounts repeat it. How it is chosen isn't part of the format. Start with a hash of the bank and the customer. A bank that wants cells of its own can get its own range of buckets.
- Buckets from 4,096 up belong to the cells themselves: cell 17's own accounts, such as clearing, are in bucket 4,096 + 17. They never move.
- The largest number is below 2^53, so every JSON reader keeps it exact.
- These are the ledger's internal numbers. A bank with its own account numbers keeps a table that translates them, in an ordinary database.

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
    GW --> DIR["Directory: bucket to cell, cell to owner"]:::cp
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
| **Owner** | Holds the lease, runs a takeover or a handoff, and starts and stops the writer | 1 |
| **Agent** | Changes the role of one PostgreSQL copy when the owner says so (§6.4) | 1 |
| **Lease store** | etcd. Decides who may own a cell. [worklease](https://github.com/aetomala/worklease) is the library on top | 1 |
| **Repair job** | Rebuilds copies that a takeover left unfit (§6.8) | 1 |
| **Directory** | etcd. Maps buckets to cells and cells to owners. Gateways watch it | 2 |
| **Gateway** | Checks identity and limits, finds the cell from the account number, forwards the request | 2 |
| **Verifiers** | Recompute chains and totals on every copy (§8) | 2 |

**The token says who, the account number says where.** A signed token (JWT) names the bank, the customer and the allowed request types. It isn't used for routing: it can't name the payee's cell, files and partner requests don't carry one for each customer, and it would be out of date after a bucket moves. The writer checks that the account belongs to the bank in the token, and to the customer if it names one, so a wrong number can reach a cell but not move money.

Identity, keys and the edge in front of the gateways are named here as interfaces, not products. From step 3 none of them may depend on a single provider, or that provider comes back as a hidden single point of failure.

### 3.3 Data in a cell

One PostgreSQL instance holds one cell. This is the first file of the schema. A merged file never changes (§3.4), so later files stand where they are explained: the index for pruning in §5.3, the dates and references in §5.7, and in §5.8 the overdraft limit, which replaces `overdraft_allowed`, and the status `debits_blocked`. Later steps mostly add tables. What they are known to change is in §15 and in [`migration.md` §4](migration.md#4-what-the-databases-need).

```sql
-- One row. Only a new owner or a schema upgrade (§3.4) raises the epoch.
CREATE TABLE cell_fence (
  cell_id TEXT   PRIMARY KEY,
  epoch   BIGINT NOT NULL
);
CREATE UNIQUE INDEX cell_fence_one_row ON cell_fence ((true));

-- Every epoch that became an owner, and where. A copy that shows the current
-- epoch's row shares the primary's history (R7).
CREATE TABLE cell_owners (
  epoch     BIGINT      PRIMARY KEY,
  location  TEXT        NOT NULL,
  raised_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The last number assigned under each name: 'seq', 'outbox_seq', and
-- 'tenant_seq/<bank>' for each bank in the cell.
CREATE TABLE cell_counters (
  name TEXT   PRIMARY KEY,
  last BIGINT NOT NULL
);

-- The buckets this cell holds, and the counter part of the last account number
-- given out in each. 4,159 is the bucket of cell 63 (§3.1).
CREATE TABLE cell_buckets (
  bucket       INT    PRIMARY KEY CHECK (bucket BETWEEN 0 AND 4159),
  last_account BIGINT NOT NULL DEFAULT 0 CHECK (last_account BETWEEN 0 AND 999999999999)
);

CREATE TABLE accounts (
  id                BIGINT  PRIMARY KEY,
  bucket            INT     NOT NULL GENERATED ALWAYS AS ((id / 1000000000000)::int) STORED REFERENCES cell_buckets,
  tenant            TEXT    NOT NULL,
  customer          TEXT,   -- NULL for the bank's own accounts
  class             TEXT    NOT NULL DEFAULT 'customer',
  currency          CHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
  balance_minor     BIGINT  NOT NULL DEFAULT 0,
  account_seq       BIGINT  NOT NULL DEFAULT 0,
  overdraft_allowed BOOLEAN NOT NULL DEFAULT false,
  status            TEXT    NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'frozen', 'closed')),
  -- -5 would otherwise count as bucket 0.
  CONSTRAINT account_number CHECK (id % 1000000000000 > 0),
  CONSTRAINT account_class CHECK (class IN ('customer', 'clearing', 'settlement', 'sub_ledger')),
  CONSTRAINT account_customer CHECK ((class IN ('customer', 'sub_ledger')) = (customer IS NOT NULL)),
  -- A clearing account is below zero while another cell owes this one (§7).
  CONSTRAINT balance_floor CHECK (balance_minor >= 0 OR overdraft_allowed OR class = 'clearing')
);

-- Append-only. Opening an account and each change to it, with who and why.
CREATE TABLE account_changes (
  account_id        BIGINT      NOT NULL REFERENCES accounts,
  change_no         BIGINT      NOT NULL,
  status            TEXT        NOT NULL CHECK (status IN ('open', 'frozen', 'closed')),
  overdraft_allowed BOOLEAN     NOT NULL,
  epoch             BIGINT      NOT NULL,
  changed_at        TIMESTAMPTZ NOT NULL,
  actor TEXT NOT NULL, channel TEXT NOT NULL, request_id TEXT NOT NULL,
  reason_code TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (account_id, change_no)
);

-- Kept for 30 days. A decline has a row too, with no txn_id.
CREATE TABLE idempotency (
  tenant       TEXT        NOT NULL,
  key          UUID        NOT NULL,
  request_hash BYTEA       NOT NULL CHECK (octet_length(request_hash) = 32),
  txn_id       UUID,
  status_code  SMALLINT    NOT NULL,
  response     JSONB       NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant, key)
);

-- Append-only, and never moved out of the cell. It is the permanent record that
-- a key was posted (§5.2). Its entries have consecutive numbers from first_seq.
CREATE TABLE transactions (
  txn_id       UUID        PRIMARY KEY,
  tenant       TEXT        NOT NULL,
  kind         TEXT        NOT NULL,
  amount_minor BIGINT      NOT NULL CHECK (amount_minor > 0),
  currency     CHAR(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
  request_hash BYTEA       NOT NULL CHECK (octet_length(request_hash) = 32),
  first_seq    BIGINT      NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Append-only. hash covers every field and the previous entry's hash (§5.6).
CREATE TABLE entries (
  seq           BIGINT      PRIMARY KEY,
  txn_id        UUID        NOT NULL REFERENCES transactions,
  account_id    BIGINT      NOT NULL REFERENCES accounts,
  account_seq   BIGINT      NOT NULL,
  amount_minor  BIGINT      NOT NULL CHECK (amount_minor <> 0),  -- debit < 0, credit > 0
  currency      CHAR(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
  balance_after BIGINT      NOT NULL,
  kind          TEXT        NOT NULL,
  reverses      UUID,
  epoch         BIGINT      NOT NULL,
  posted_at     TIMESTAMPTZ NOT NULL,
  actor TEXT NOT NULL, channel TEXT NOT NULL, request_id TEXT NOT NULL,
  reason_code TEXT NOT NULL DEFAULT '', policy_version TEXT NOT NULL DEFAULT '',
  prev_hash     BYTEA       NOT NULL CHECK (octet_length(prev_hash) = 32),
  hash          BYTEA       NOT NULL CHECK (octet_length(hash) = 32),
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

- `cell_counters` is separate from the outbox because the outbox is pruned and the numbers must never go back (R13).
- `accounts.bucket` makes the database refuse an account that belongs to another cell (R1).
- `UNIQUE (account_id, account_seq)` is a second line of defense. If two writers ever got past the fence, their numbers would collide here. Don't drop it for speed.
- Every event has a `txn_id`. An event without a transaction builds one, UUIDv5 of the cell, the bank and its cause.
- `customer` is the party that owns the account. That can be a person, a couple or a company. The identity system decides who may act for it, and `actor` records who did.
- An entry always moves money. A marker, such as the end of a statement period, isn't an entry.

**Two roles.** Neither can log in. A deployment creates its own logins and makes them members of one role.

- `ledger_owner` owns the tables and applies the schema (§3.4).
- `ledger_writer` is the writer. It has the rights below and no others, so it can't change or delete a row in `entries`, `transactions`, `account_changes` or `cell_owners`, and it can't `TRUNCATE` any table. It can delete rows only in `idempotency`, to remove old keys.
- Grants don't stop the owner or a superuser. The hash chain (§5.6) shows a change they make to `entries`.

```sql
GRANT SELECT, UPDATE (epoch) ON cell_fence TO ledger_writer;
GRANT SELECT, INSERT ON cell_owners TO ledger_writer;
GRANT SELECT, INSERT, UPDATE (last) ON cell_counters TO ledger_writer;
GRANT SELECT, UPDATE (last_account) ON cell_buckets TO ledger_writer;
GRANT SELECT, INSERT, UPDATE (balance_minor, account_seq, overdraft_allowed, status) ON accounts TO ledger_writer;
GRANT SELECT, INSERT ON account_changes, transactions, entries TO ledger_writer;
GRANT SELECT, INSERT, DELETE ON idempotency TO ledger_writer;
GRANT SELECT, INSERT ON outbox TO ledger_writer;
```

### 3.4 Applying the schema

A cell runs on PostgreSQL 17, from 17.12 on. Its database belongs to `ledger_owner` and uses the encoding `UTF8` and the built-in locale `C.UTF-8`, so every copy sorts text the same way, whatever its operating system.

Roles belong to the PostgreSQL server, not to one database. An administrator creates the two roles once for each server, with `schema/roles.sql`, and then creates the database. The tables are in PostgreSQL's own schema `public`.

The schema is a list of numbered SQL files, `0001_initial.sql` first. The program that applies them is part of the ledger. It runs as a member of `ledger_owner`, and does everything in one transaction:

1. Take a lock, so that only one runs at a time.
2. Check the PostgreSQL version, the encoding, the locale, the two roles and `session_replication_role`. Both roles must exist, and neither can log in or is a superuser. `ledger_writer` isn't a member of any other role. `session_replication_role` is `origin`, because foreign keys are off with `replica`. If one is wrong, stop.
3. Compare the files with the table below. A file that has changed since it was applied, or a version that the program doesn't know, is an error.
4. If files are missing in the database, raise the epoch in `cell_fence`, then apply them in order and record each one. A new cell has no fence yet, and no writer can start without one.

```sql
-- Every schema file that was applied. sha256 covers the bytes of the file.
CREATE TABLE schema_migrations (
  version    INT         PRIMARY KEY CHECK (version > 0),
  name       TEXT        NOT NULL,
  sha256     BYTEA       NOT NULL CHECK (octet_length(sha256) = 32),
  applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
GRANT SELECT ON schema_migrations TO ledger_writer;
```

**A cell's first rows.** The same program writes them once, as a member of `ledger_owner`: the fence with the cell's number in decimal, without leading zeros, and epoch 0, and the buckets that the cell holds, its own included. If the same rows are there, it does nothing. Other rows are an error.

Raising the epoch stops a writer that is still running: the upgrade waits for its open batch, and its next batch reads the new epoch (§5.4). An upgrade isn't an owner, so it adds no row to `cell_owners`.

A file never changes after it was merged. There is no way back to an older schema: a mistake is corrected by the next file.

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

**Build:** the API, the batch loop, the schema of §3.3, §5.7 and §5.8, the hash chain, outbox rows, and holds. Every writer raises the epoch when it starts (§5.4). No lease, no copies and no relay, so outbox rows wait to be published.

**Done when**

- [x] An old epoch can't write: [P-2](../../probes/p2-fence/RESULT.md).
- [x] A batch is cheap enough, on a test schema: [P-3](../../probes/p3-batch-cost/RESULT.md).
- [ ] The same on the whole schema, starting from empty tables.
- [x] An unknown commit can be resolved: [P-5](../../probes/p5-unknown-commit/RESULT.md).
- [ ] The writer does all of this in its own code, not only in a probe.
- [ ] A returned check posts without funds, and the customer can't spend afterwards. A closed day gets no entry.
- [ ] Under load, with the writer killed, PostgreSQL restarted, or an old writer left running next to a new one: every key has one answer that matches the tables, no number is missing, and no valid payment gets a stored refusal.

### Step 1: takeover

**Build:** the agent, the owner, the repair job, planned handoff.

**Needs:** worklease v1.1.0 and a disk for etcd that flushes in under 4 ms (§6.2).

**Done when** a location that stops, freezes, slows down or loses its network costs one pause within the target and no confirmed posting. That is probes P-7, P-8, P-1, P-4 and P-9.

### Step 2: many cells

**Build:** the directory, gateways, clearing accounts, the relay, the three reconciliation checks, the archive and one consumer.

**Done when**

- A transfer delivered twice never pays twice (P-6).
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
| `400` | The request can't be read or breaks a limit. Nothing is stored, and the key can be used again |
| `422` | Declined, or the key was used before with a different request. Final for this key, for 30 days |
| `421` | This writer doesn't own the account. The gateway refreshes its map and retries |
| `503` | Try again with the **same** key. The outcome may be unknown. With `payer_short` or `day_not_open` it is known: nothing was posted or stored (§5.7, §5.8) |

"The same body" means the same JSON value. The order of its fields can differ. The body of `201` has `transaction_id`, `from_account`, `to_account`, `amount_minor`, `currency`, `posted_at`, a text in UTC with six decimals, and `business_date` and `effective_date`, texts like `2027-01-29`. It has no balance, because it must be possible to build it again after 30 days (§5.2). The body of `422` is `{"error": "<reason>"}`, with the first reason that applies: `payer_not_found`, `key_reused`, `payee_not_found`, `reason_missing`, `reversed_not_found`, `reversal_mismatch`, `already_reversed`, `payer_not_open`, `payee_not_open`, `currency_mismatch`, `insufficient_funds`, `balance_limit`. The list can grow. An account of another bank or customer counts as not found, and so does the bank's own account as the payer of a forced debit. A customer whose debits are blocked gets `payer_not_open`. Two reasons come with `503` and aren't stored: `day_not_open` is checked right after `key_reused`, because everything after it is decided on that day, and `payer_short` takes the place of `insufficient_funds` for the bank's own accounts. Their body has the same form, `{"error": "payer_short"}`. A `503` without a reason says nothing about the outcome.

**Checked before the queue,** with `400` and nothing stored: every text is UTF-8 without a zero byte and has at most 255 bytes. The bank, the actor, the channel, the request ID and a customer aren't empty. The key isn't all zeros. An amount is between 1 and 2^53 − 1, the currency is in the list (§5.6), and payer and payee differ. The fields fit the request type (§5.8), and an effective date is a real date like `2027-01-29`. A balance can't pass 2^53 − 1 in either direction.

`GET /v1/accounts/{id}/balance` returns two balances, `ledger` and `available`, and the time they are from. `ledger` is what has posted. `available` is that without what is held, so they are equal until holds exist.

**Who is asking.** The bank and the customer come from the verified token, never from the body. The writer refuses a transfer if the payer's account isn't theirs, or if either account belongs to another bank (R15). That holds for a repeat too, before it gets the stored answer. A request without a customer comes from the bank. It can debit any account of that bank, and only such a request can debit the bank's own accounts (§5.8).

**Accounts** are batch items too, with a key like any other request. An item opens an account in a given bucket, or changes its status, its product or its overdraft limit. Each writes a row to `account_changes`. A closed account has a balance of zero, and a frozen or closed one takes no postings. One with blocked debits still takes credits (§5.8). Opening a bank in the cell, with its first open day, and closing a day are batch items as well (§5.7).

**Where the first money comes from:** a settlement account of the bank with an overdraft limit. Its balance below zero is what the bank has put in.

### 5.2 One key, one result

**The key** is a UUID that the client makes. The bank and the key together find the stored answer, so two banks can send the same key.

**The transaction's ID** comes from the bank, the payer's account and the key:

```go
// The account in decimal, the key in lower case with hyphens. The last two
// parts have a fixed form, so no two inputs give the same string.
txnID := uuid.NewSHA1(uuid.NameSpaceOID, []byte(tenant+"/"+payer+"/"+key))
```

For a request that moves no money, the account it is about takes the payer's place.

**The request hash** covers the parsed fields, not the bytes that arrived, so fields in another order don't look like another request. It is SHA-256 over the request type, `from_account`, `to_account`, `amount_minor` and `currency`, encoded as in §5.6. The type is the text `transfer`, and an account is a text in decimal. For `bank_transfer` and `forced_debit` (§5.8) the type is that text, and five more texts follow: `effective_date`, `transaction_code`, `external_ref`, `reason_code` and `reverses`, each empty if the request doesn't have it. Every other request type has its own text and its own list of fields.

| What happened before the retry | What the retry gets |
|---|---|
| The request never arrived | It runs once |
| It committed, but the answer was lost | The stored answer |
| It is in a batch right now, or earlier in the same batch | It waits for that result and gets the same answer |
| The writer died with it | Nothing was committed, so it runs once on the new owner |
| The commit's outcome is unknown | `503` until the writer knows (§5.5). Then the stored answer if it committed, or it runs once |
| It was declined | The same decline |
| It got `503` with `payer_short` or `day_not_open` | Nothing was stored, so it is decided again |
| The key came with another request | `422`, and nothing posts |

There is no "in progress" state to get stuck in, because the key and the money commit together (R4).

**A key is good for 30 days,** which is 720 hours by the database's clock. After that a client must not send it again. With another payer it is then a new payment, because the ID contains the payer. With the same payer:

| The first request was | The late retry gets |
|---|---|
| Posted | The original result. The writer finds the `txn_id` in `transactions`, which is never pruned (174 bytes a row, about 130 GB a year for each cell and copy), and compares the request hash. If that differs: `422`. It writes nothing |
| Declined | A new decision. The decline is gone, so the payment can go through |

If the key was used with another payer in the meantime, both get `422` with `key_reused` for as long as that request's row exists.

### 5.3 The batch

The writer gathers up to 50 items or 5 ms, whichever comes first, and commits them as one transaction:

1. Read the fence and compare the epoch.
2. Read every key, every account, and the open day of each bank. For a key without a row, look for its `txn_id` in `transactions`.
3. Decide each item in memory, in order. A decline writes only its key row. An item that gets `503` with a reason writes nothing.
4. Assign `seq`, `account_seq`, `outbox_seq` and `tenant_seq`, and compute the hash chain. Only items that post get numbers. The payer's entry comes before the payee's.
5. Write each table with one array insert, then the counters. Insert a counter that doesn't exist yet. A counter only goes up, and an account changes only if its balance, its floor and its `account_seq` are still those of step 2. Check that every row was written: a missing one stops the writer, like a constraint.
6. Commit, and wait for one confirming copy (from step 1).

Batches commit one after another. That is what makes gap-free numbers and a hash chain cheap: no lock is held across commits, and overdraft checks see the latest balance. The isolation level is `READ COMMITTED`, which is enough because only one writer passes the fence. The writer keeps the counters and the chain head in memory. It reads them once after it has raised the fence, and compares them with the tables during §5.5.

**When the database refuses a batch,** the error says what to do:

| Error | What the writer does |
|---|---|
| `balance_floor` | Runs the items again one by one, and stores the refusal under the key of the item that caused it. If the payer is the bank's own account, that item gets `payer_short` instead, and nothing is stored. This is the **only** error that becomes a customer's answer |
| Any other constraint, such as a number that is already used | Stops. The writer's own state is wrong, so this says nothing about the customer. It answers `503`, stores nothing and exits. The next start raises the epoch and reads the tables again |
| A timeout, a full disk, a lost connection before `COMMIT`, or an unknown commit that turns out not to have happened (§5.5) | Answers `503` and stores nothing. After three in a row the writer exits. A committed batch of requests resets the count |
| Any other error | Stops, like any other constraint. A text that PostgreSQL can't store never gets here, because it is checked before the queue (§5.1) |

**Limits.** A request waits at most 1 s for its batch, and then leaves the queue with `503`. All statements of a batch together have 2 s. With 2,000 waiting, the next one gets `503` at once, so a slow cell doesn't fill its memory.

**Pruning** is a batch item as well (R2), alone in its batch: up to 1,000 old key rows at a time, when the queue is empty. After a full 1,000 it runs again, otherwise once a minute. If it fails, that doesn't count toward the three, and if it succeeds, that doesn't reset the count. It needs an index, or it reads every key:

```sql
CREATE INDEX idempotency_created_at ON idempotency (created_at);
```

**Measured** ([P-3](../../probes/p3-batch-cost/RESULT.md), one machine, a test schema, nearly empty tables): 2,430 postings/s at p99, and a posting p99 of 17.5 ms at 235/s, the busiest cell expected. On an earlier version of the schema in §3.3, a reviewer got only 540/s at p99 while the tables were still filling, and 2,000–3,900/s after that. Plan with ~1,000/s until this has run with real history and a real network.

### 5.4 The fence

```sql
-- First statement of every batch. A different epoch means: stop, write nothing.
SELECT epoch, pg_current_xact_id(), pg_backend_pid(), now()
FROM cell_fence WHERE cell_id = $1 FOR SHARE;
```

`FOR SHARE` conflicts with the new owner's `UPDATE`. So an old batch commits before the raise, where the new owner finds it, or it reads the new epoch and stops. In [P-2](../../probes/p2-fence/RESULT.md) no old batch landed after the raise in 3,000 takeovers. Without `FOR SHARE`, 2,078 did.

**Every start raises the epoch.** At step 0 there is no lease, but a deploy can overlap and a hung process can come back. So a writer raises the fence before it reads anything else, and an older writer stops at its next batch. In the same transaction it checks that the schema is the one it knows and that the last entry has the number of the counter `seq`. If something is wrong it rolls back, so the epoch stays and the running writer goes on. There are two exceptions. A batch that waits 500 ms for the start's lock fails, and it counts toward the three in a row that end a writer (§5.3). A writer that is finding out what became of a commit waits for the same lock, and exits after its 10 s (§5.5). The lock lasts until the start's transaction has ended on the server, which can be up to 12 s after the start itself has given up. If both have ended, the cell has no writer until the next start. This transaction has 10 s, because a dead writer's session can hold the lock for 2 s:

```sql
-- Step 0, one transaction. From step 1 the epoch comes from the lease (§6.3).
UPDATE cell_fence SET epoch = epoch + 1 WHERE cell_id = $1 RETURNING epoch;
INSERT INTO cell_owners (epoch, location) VALUES ($2, $3);  -- $2: the epoch just returned
```

Two old writers can't take turns: a writer that finds a higher epoch exits, and only a start or a schema upgrade (§3.4) raises it. Step 1 begins with generation 1 (§6.3), so its epochs are higher than any that step 0 used.

`now()` is the time of the batch. It is `posted_at` in the entries, the answers and the events, and `created_at` in the other tables. If the server's clock goes back, so does this time. `seq` gives the order.

The fence lives in each copy, so it stops old **writers**, not old **primaries**. §6 deals with those.

### 5.5 When a commit returns an error

The `COMMIT` has a 1 s limit of its own and is never cancelled by a shutdown. If it returns an error, the batch may still be committed (R11). That holds for every error, also for one that says the batch was rolled back. The writer answers `503` for every item in it, runs no other batch, and finds out. It closes the connection, opens a new one, and does this in one transaction:

1. Lock the fence. The lost batch holds `FOR SHARE` on that row until it has ended, so this waits for its end, whether it commits, rolls back or loses its session:

   ```sql
   SELECT epoch FROM cell_fence WHERE cell_id = $1 FOR NO KEY UPDATE;
   ```

2. Compare the epoch. If it is another one, stop, as in §5.4. A newer writer can have stored the same key, so the tables no longer say what became of this batch.
3. **The tables decide.** Look for the first key row that the batch wrote. Every new key gets a row, posted or declined, unless its answer is `503`. If the row is there, the batch committed. If not, it didn't. A batch without a new row, such as one of repeats, and a pruning have nothing to look for.
4. Read the counters and the chain head again. They must be exactly those after the batch if it committed, and otherwise those before it. Anything else stops the writer.
5. Roll back, because nothing was changed.
6. *From step 1:* read the primary's WAL position, and wait up to 5 s until a confirming copy has flushed past it. If none does, give the lease back.

Then it carries on. A batch that committed resets the count of failures (§5.3), and one that didn't adds to it. A pruning and a batch without a new key row do neither.

**Why not `pg_xact_status`.** After PostgreSQL restarts, it can fail with "transaction ID is in the future", or answer for another transaction that got the same ID. And the writer may not end a session that is still open: `ledger_writer` has no right to. PostgreSQL ends it after 2 s without a statement.

**If the connection fails during this, a statement is cancelled or the disk is full,** connect again and start over. The steps change nothing, so repeating them is safe. After 10 s without an answer, counted from the error, the writer exits. A shutdown ends the search at once. The next start raises the epoch, and that waits for the same lock. Requests that arrive meanwhile wait in the queue under its normal limits (§5.3).

**If it fails with any other error,** the writer exits at once. These are the errors that also stop it in a batch (§5.3): a missing right, for example, but also too little memory, an error of the disk or a deadlock. A second try could get past some of them, but one rule for both is easier to rely on, and the next start finds the right answer.

**The log says why.** When the writer exits without an answer, the line names the error of the commit and the error that ended the search. If the 10 s or a shutdown cut the last try short, it also names the error of the try before, because the last one only says that the time was over.

[P-5](../../probes/p5-unknown-commit/RESULT.md) resolved 207 unknown commits with an earlier procedure, which asked `pg_xact_status` and ended the session as an administrator. The one above gave the right answer for 107 in a trial without a copy, 40 of them with a crash of PostgreSQL. It has to run with a real copy before step 1.

**Settings for batch connections only**

| Setting | Value | Why |
|---|---|---|
| `statement_timeout` | 500 ms | A batch never waits long for a lock. It doesn't cut a commit short |
| `idle_in_transaction_session_timeout` | 2 s | Ends a lost session, so that the writer gets its lock |
| Connection settings | One set for each connection, with one address and `sslmode=verify-full` | The refused second dial below counts for one connection. With shared settings the pool could never connect again |
| `enable_seqscan` | `off` | A new cell has no statistics yet, so PostgreSQL reads whole tables. In one test a batch's statements took 17–19 ms, and 3–4 ms with this |
| Second dial | Refused | By default the Go driver sends a cancel request when a `COMMIT` times out. That ends the wait for the copy and shows a row that no other copy has (seen in P-5) |
| `role` | `ledger_writer` | The writer never has more rights than §3.3 gives it |
| `synchronous_commit` | `on` | A login with another value could lose a confirmed posting in a crash |
| `client_encoding`, `search_path`, `TimeZone` | `UTF8`, `public`, `UTC` | With another encoding, other text is stored than was hashed |
| `lock_timeout`, `transaction_timeout`, `idle_session_timeout` | 0 | The limits are the ones in this table |
| `session_replication_role` | Must be `origin`, checked at the start | `replica` turns foreign keys off, and the writer may not set it |

### 5.6 Money

Amounts are integers in the currency's minor unit, never floats. The number of decimals comes from a fixed list in the code: JPY 0, USD 2, BHD 3. An account can't have a currency that isn't in the list. Once a currency has a posting, its decimals never change, because they give every stored amount its meaning. Adding two currencies is an error, and so is a sum that doesn't fit into 64 bits. Splitting an amount gives parts that add up exactly (`ledger.Allocate`): the remainder goes to the first parts, one minor unit each. Fewer than one part is an error.

**The hash chain.** Each entry's `hash` is SHA-256 over these fields, in this order. The format can't change once the first hash is archived.

| # | Fields | Encoding |
|---|---|---|
| 1 | `prev_hash` | 32 bytes. The first entry of a cell uses 32 zero bytes |
| 2 | `cell_id` | Text: the cell's number in decimal, without leading zeros |
| 3 | `seq`, `account_seq` | Integer |
| 4 | `txn_id`, then `account_id` | Text: the UUID in lower case with hyphens, the account in decimal |
| 5 | `amount_minor` | Integer |
| 6 | `currency` | Text |
| 7 | `balance_after` | Integer |
| 8 | `kind`, `reverses` | Text. `reverses` is written like `txn_id`, and `NULL` is an empty text |
| 9 | `posted_at` | Integer: microseconds since 1970, UTC. A finer time is cut, not rounded, before it is hashed and stored |
| 10 | `business_date`, `effective_date` | Text, like `2027-01-29` |
| 11 | `epoch` | Integer |
| 12 | `actor`, `channel`, `request_id`, `reason_code`, `policy_version`, `transaction_code`, `external_ref` | Text |

An **integer** is 8 bytes, big-endian, two's complement. A **text** is its length in bytes as an integer, then its UTF-8 bytes.

At step 0 `kind` is `posting` or `forced_debit` (§5.8), in `entries` and in `transactions`. A later step adds its own kinds.

The hash has no version. If a later step needs another field, the new format starts at a recorded `seq` in each cell, and older entries keep this one.

The chain covers entries only. It doesn't show a change to an account's bank or customer (§15).

### 5.7 Dates and references

**An example.** A bill is paid on Friday at 16:59 and written at 17:01. `posted_at` says when it was written. Two dates say which day it counts for:

| Field | Meaning | Set by |
|---|---|---|
| `business_date` | The day in the bank's books | The writer, from the bank's open day |
| `effective_date` | The day from which it counts for the customer, such as for interest | A request of the bank (§5.8). Otherwise it is the business date |

Both entries of a transaction have the same two dates. They are also in `transactions`, because the answer has to be built again after 30 days (§5.2).

```sql
-- One row for each bank in the cell, with the day that is open in its books.
CREATE TABLE banks (
  tenant    TEXT PRIMARY KEY,
  open_date DATE NOT NULL CHECK (open_date BETWEEN '0001-01-01' AND '9999-12-31')
);
GRANT SELECT, INSERT, UPDATE (open_date) ON banks TO ledger_writer;

-- No account without a bank, so no entry without an open day.
ALTER TABLE accounts ADD CONSTRAINT account_bank FOREIGN KEY (tenant) REFERENCES banks;

-- No defaults: this fails in a cell that already has transactions or entries.
ALTER TABLE transactions
  ADD COLUMN business_date  DATE NOT NULL,
  ADD COLUMN effective_date DATE NOT NULL,
  ADD CONSTRAINT transaction_dates CHECK (effective_date <= business_date);
ALTER TABLE entries
  ADD COLUMN business_date    DATE NOT NULL,
  ADD COLUMN effective_date   DATE NOT NULL,
  ADD COLUMN transaction_code TEXT NOT NULL,
  ADD COLUMN external_ref     TEXT NOT NULL,
  ADD CONSTRAINT entry_dates CHECK (effective_date <= business_date);
```

**Closing a day** is a batch item, alone in its batch, because every other batch reads the open day at its start:

```sql
-- $2 is the day to close, $3 the next one. No changed row: another day is open, and nothing happens.
UPDATE banks SET open_date = $3 WHERE tenant = $1 AND open_date = $2 AND open_date < $3;
```

- A day never opens again (R17). The statement ensures that, not a constraint: the writer may set any date.
- The calendar and the cutoff are the bank's. The ledger only knows which day is open.
- **Close a day some minutes after the cutoff.** A payment that arrived just before it, and was delayed by a takeover, then still counts for that day. So does one that arrives in those minutes.
- How far back an effective date may be is the bank's policy, and the ledger sets no limit. It is never later than the business date. An item for a day that isn't open yet gets `503` with `day_not_open`, and nothing is stored: tomorrow the same item is fine.

**What an entry says about itself.** All of these are in the hash, so none can be corrected later. An empty text means that nobody gave one.

| Field | Example | Rule |
|---|---|---|
| `kind` | `posting` | The ledger's own word for what it did |
| `transaction_code` | `check_return` | What it was, from the bank's own list. The ledger doesn't interpret it |
| `external_ref` | The trace number of an ACH item | Finds the item outside. Never a name or free text, because an entry can't be deleted |
| `reason_code` | `court_order` | Why |
| `reverses` | A transaction's ID | This one takes that one back (§5.8) |

### 5.8 What the bank may post

A bank also has to record what has already happened outside. **An example:** Cara deposits a check for 1,000 and spends 900. Then the check comes back. Her balance has to be −900, although she has only 100.

| Request type | Who | Debits | Checks the funds |
|---|---|---|---|
| `transfer` | A customer | Their own accounts | Yes |
| `bank_transfer` | The bank | Any account of that bank | Yes |
| `forced_debit` | The bank | A customer's account of that bank | **No** |

- The token names the types that it allows (§3.2). A `transfer` always has a customer, and the other two never do. Anything else gets `400`.
- The last two can also have `effective_date`, `transaction_code`, `external_ref`, `reason_code` and `reverses`. In a `transfer` these get `400`.
- A debit of a customer's account by the bank needs a `reason_code`.
- The entries and the transaction of a forced debit have the kind `forced_debit`. The others have `posting`.
- A forced debit on a frozen or closed account is declined. The bank then debits its own account for unposted items, with a new key. The ledger doesn't do that by itself, because the payer is part of the transaction's ID.

**A reversal** names a transaction of the same bank in this cell. It has the same amount and currency, with payer and payee swapped, and happens once. A partial refund is a transfer without `reverses`.

**How far an account may go** (R18). `overdraft_limit_minor` is the agreed limit, so an account may go down to minus that amount. `floor_minor` is the lowest balance that the database accepts right now.

```sql
-- No default for product: this fails in a cell that already has accounts.
ALTER TABLE accounts
  ADD COLUMN product               TEXT   NOT NULL CHECK (product <> ''),
  ADD COLUMN overdraft_limit_minor BIGINT NOT NULL DEFAULT 0 CHECK (overdraft_limit_minor BETWEEN 0 AND 9007199254740991),
  ADD COLUMN floor_minor           BIGINT NOT NULL DEFAULT 0,
  DROP CONSTRAINT balance_floor,
  DROP COLUMN overdraft_allowed,
  ADD CONSTRAINT balance_floor CHECK (balance_minor >= floor_minor OR class = 'clearing'),
  ADD CONSTRAINT floor_covers_limit CHECK (floor_minor <= -overdraft_limit_minor),
  DROP CONSTRAINT accounts_status_check,
  ADD CONSTRAINT account_status CHECK (status IN ('open', 'debits_blocked', 'frozen', 'closed'));
GRANT UPDATE (product, overdraft_limit_minor, floor_minor) ON accounts TO ledger_writer;

ALTER TABLE account_changes
  ADD COLUMN product               TEXT   NOT NULL,
  ADD COLUMN overdraft_limit_minor BIGINT NOT NULL,
  DROP COLUMN overdraft_allowed,
  DROP CONSTRAINT account_changes_status_check,
  ADD CONSTRAINT change_status CHECK (status IN ('open', 'debits_blocked', 'frozen', 'closed'));

-- A transaction is reversed once. The account tells its two entries apart.
CREATE UNIQUE INDEX entries_reverses ON entries (reverses, account_id) WHERE reverses IS NOT NULL;
```

The writer computes the floor for each item, in order:

| Item | The new floor |
|---|---|
| A credit, or a debit with a check of the funds | `max(floor, min(-limit, new balance))`: it rises with the balance and never falls |
| A forced debit | `min(floor, new balance)` |
| A new limit | `min(-new limit, balance)` |

- **The funds are enough** if the new balance isn't below minus the limit. That is the writer's check, and the floor is the database's. After a forced debit took an account to −15, a credit of 10 raises the floor to −5, and a debit back to −15 is refused by both.
- A limit can be cut while the account is below it. What is owed stays, and the customer can't owe more.
- A loan that is paid out once: set the limit, pay out, set the limit to 0. Repayments work, and nobody can draw it again.
- A clearing account has no floor (§7).
- The database sees a batch only as a whole. If a debit without funds and a later credit are in one batch, only the writer's check refuses the debit.

**What a status allows**

| Status | Credits | Debits by the customer | Debits by the bank |
|---|---|---|---|
| `open` | Yes | Yes | Yes |
| `debits_blocked` | Yes | No | Yes |
| `frozen` | No | No | No |
| `closed` | No | No | No |

To block only a part of a balance, the ledger needs holds (§15).

**When the bank's own account is short,** the customer did nothing wrong. So the answer is `503` with `payer_short`, nothing is stored, and the same key works after a top-up. It isn't a failed batch (§5.3).

**`product`** says what an account is, such as `checking` or `loan`, from the bank's own list. The general ledger needs totals for each product (§15), and accounts without one would have to be sorted by hand later.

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

- the highest epoch it has obeyed. A command with a lower one is refused, and a new one is saved *before* the command runs;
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

- **Two payers never share a transfer ID,** because it contains the bank and the payer (§5.2). So an ID that the payee's cell already knows is always a repeat.
- **Every state change needs the old state:** `UPDATE transfers SET state = 'REVERSED' WHERE txn_id = $1 AND state = 'SENT'`. The reversal posts only if one row changed.
- **The relay reads the `transfers` table, not the event stream,** so a broken topic can't delay money. A cell that is down delays only its own transfers.
- **Blocked debits don't stop a transfer** (§5.8): a payee with that status is credited, and so is a payer when the transfer is reversed.
- **Every reversal starts in the payer's cell** and claims a row in `transfer_reversals`, whoever asked for it.

**Busy bank accounts**

- **Many credits** (a large merchant): each cell keeps a child account (class `sub_ledger`, with the merchant as its customer) that takes credits locally and moves them to the parent every few seconds. Debits happen only at the parent.
- **Many debits** (payroll, incoming wires): each cell gets a settlement account that is funded before the batch, so each item stays in the customer's cell. It has no overdraft limit, so it never goes below zero. If it runs short, the rest of the batch gets `503` with `payer_short` and waits for a top-up, under the same keys. Each key comes from the file and the item, so a file that is sent twice pays once.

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
- A posting has the kind `posting.committed`. Its payload is a JSON object with `currency`, `posted_at`, `business_date`, `effective_date`, `entry_kind`, `transaction_code`, `external_ref`, `reverses` and `entries`: for each entry of this cell `seq`, `account_id`, `account_seq`, `amount_minor` and `balance_after`. `reason_code` isn't in it, because a reason such as a court order isn't for every consumer. Fields can be added later, never renamed or removed. It has the balances of both sides, so it never goes to a customer as it is.
- Delivery is at least once. A consumer makes its effect idempotent by `event_id`.

`consumers.md` will hold the full contract.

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
| A commit returns an error | `503` for its batch, and for every request that has waited 1 s before the writer knows the outcome | §5.5, for at most 10 s. Without an answer by then the writer exits, and the cell has none until the next start | `commit_unknown_total` |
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
| `batch_refused_total` (a constraint other than `balance_floor`, or a state that isn't the writer's own) | — | ≥ 1 | 0 |
| `idempotent_replay_total` | 10x normal | — | 0 |
| `outbox_unpublished_age_seconds` | > 30 s | > 120 s | 2 |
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
| `clearing_imbalance_minor` | — | Not what is in flight, 15 min after both cells have closed the bank's day (§5.7) | 2 |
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
| A bucket in the account number | A list of all customers in etcd, or the cell in a token | 4,096 rows to watch, and it also finds the payee | Customers move in whole buckets | A single customer has to move alone |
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
| Holds: an amount that is reserved but not posted, for card approvals, checks that aren't collected yet and court orders. They reduce `available` and the funds of every debit but a forced one | Step 0, before the batch cost is measured |
| Whether `available` may include an overdraft limit. That is a legal question | Step 0, with the API |
| A signal for a bank's day that wasn't closed on time. Until somebody notices, entries count for the wrong day | Step 0, with the API |
| Where a schema upgrade (§3.4) gets its epoch, once the lease supplies it | Step 1 |
| Moving old entries out of a cell. `transactions` stays (§5.2) | Step 2 |
| Moving copies and etcd members from zones to providers: rehearse §4, step 3 | Step 3 |
| The edge, identity and keys without a single provider | Step 3 |
| The generation and the directory's restore, as written runbooks | Step 2 |

**Known problems, to fix before their step**

An independent review found these. Don't build a later step from the text above until its rows here are gone.

| Step | Where | Problem | Direction |
|---|---|---|---|
| 1 | §6.4, §6.5 | `Detach` can return while the copy still confirms the old primary, and a confirmed posting is lost | It returns only when the copy's WAL receiver is gone. PostgreSQL's own terminate function refuses to end it: use a signal from the operating system, or restart the copy |
| 1 | §6.5 | If the new owner is lost just after C follows it, the old primary finds nobody to confirm, and the cell stays closed | The old primary first catches up from a copy that is ahead of it. C follows the new owner only after the fence and the verification |
| 1 | §6.5, §8, §9 | A reader on a copy can hold its promotion back for 30 s | `max_standby_streaming_delay` of 1 s or less on every copy |
| 1 | §6.4, §6.8 | The agent and the repair job aren't specified: rewind, rebuild and start, a lost or empty agent file, a cell without an owner, the PostgreSQL settings they need | Specify them. A rebuilt agent starts from the current epoch, not from 0 |
| 1 | §6.5 | `Admit` isn't used, and a copy that leaves the set keeps its connection, which delays a clean stop | Send `Admit` before a promotion. End the connection too |
| 1 | §6.5 | A change to the list of confirming copies isn't in force when the reload returns | Never leave the list empty, and check what PostgreSQL reports |
| 1 | §6.6 | No limit covers a whole takeover, so 30 s isn't enforced | One deadline from the moment the lease is acquired |
| 1 | §12, §13 | A closed cell is reported by the processes that are down. Nothing watches free disk space | A prober outside the cell. Missing data pages |
| 1 | §11 | A transfer writes 27–42 KB of WAL in quiet hours, not 3 KB, and stores ~1.4 KB | Compression and longer checkpoints: 6 KB with both, measured on one machine |
| 1 | §3.2, §6.3 | The directory is needed at step 1, for the owner, the home and the freeze flag. After a restore, a freeze is forgotten and an old checkpoint is trusted | Bring it in at step 1. After a restore, start frozen and ask every copy |
| 2 | §6.2 | With 320 leases, nearly every lease was lost at 3 ms per flush with nothing broken | The lease store holds only the 64 writer leases. Consumers get their own, verifiers need none. Page at 2 ms |
| 2 | §5.1, §7, §10 | A caller can't learn what became of a `202`, and no events say so | `GET /v1/transfers/{key}`, and an event for each final state |
| 2 | §7 | The relay can deliver a transfer that isn't confirmed yet, against R14 | The writer hands over each transfer after its commit is confirmed |
| 2 | §7, §8 | Transfers and clearing accounts don't carry the bank or the currency, against R15 | One clearing account for each other cell, bank and currency. Totals the same way |
| 2 | §7 | A reversal can meet a payer's account that was frozen or closed meanwhile. The transfer then stays `SENT` | An account with a transfer in `SENT` can't be closed. For a frozen one, book it to the bank's account for unposted items |
| 2 | §5.8, §7 | A request of the bank can debit or credit a clearing account, and then its pair doesn't net | Only the steps of §7 post there |
| 2 | §8 | Nothing compares the ledger with the bank's general ledger | A fourth check: for each bank, business date, currency and product, the sum of balances above zero and the sum below. Which product belongs to which account of the general ledger stays outside |
| 2 | §7 | Reversing a transfer that was already credited isn't defined | A new transfer back, debited at the payee first |
| 2 | §10 | After an outbox row is pruned, its event can't be found again | Keep a small index row for 90 days, then in the archive |
| 2 | §6.7, §6.8, §11 | Cells don't go home after a failover, and one spare server can't rebuild 64 cells | A handoff once the home copy is fit. Size the spares |
| 2 | §3.3, §8, §15 | When old entries leave, daily totals, `UNIQUE (account_id, account_seq)` and the check that a transaction is reversed once no longer cover them | An opening balance for each account. Partitions can be added then: attaching 1 million rows took under 0.1 s |
| 2 | §3.3 | `account_changes` isn't in a hash chain, and it doesn't record an account's bank and customer. No check shows a change to either | A hash chain over it that covers both. Design it with the reconciliation checks |
| 2 | §3.1, §5.2, §7 | Moving a bucket to another cell isn't designed. A file that is sent again afterwards can pay twice: its items then come from the other cell's settlement account, and another payer gives another ID | It isn't needed for launch. The number format is, and it is fixed. Until then, a retry repeats the payer exactly |
| 3 | §4 | The local replica has no rules, so "nothing in the takeover changes" is wrong | Say who promotes it and how it catches up. It never confirms |
| Migration | [`migration.md`](migration.md) | See its §13 | |

**To measure**

| Item | Now | Probe |
|---|---|---|
| Every confirming copy really has the commit, with a real agent | Tried once without an agent | P-7 |
| A stalled disk at every line of a takeover, and while serving | Fakes only | P-8 |
| Lease expiry with worklease's own etcd backend | A trial backend | P-1 |
| A whole takeover, 100 times | ~14–24 s, estimated | P-4 |
| A `CHECKPOINT` and a clean stop under load | Under 5 s, assumed | P-9 |
| A transfer delivered twice | The SQL only | P-6 |
| The 1.5 s or more between the longest renewal gap and the writer's pause | One machine, before worklease's fix | P-1 |
| Leases with ~320 holders and the real disks | One machine: 64 holders, and 320 in 8 runs | P-1 |

**Starting values to tune:** 50 items or 5 ms per batch; 1 s and 2,000 requests in the queue; 1,000 rows per pruning item; 10 s lease, 2 s renewal, a pause with 2 s left; 500 ms per etcd request; 5 s per takeover step; 10 s before a lagging copy leaves the set; 100 ms and 750 ms polls.
