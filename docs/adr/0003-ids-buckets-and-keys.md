# ADR-0003: Transaction IDs, account numbers and keys

**Status:** Accepted. [ADR-0006](0006-dates-and-references.md) adds four fields to the hash
**Date:** 2026-12-27

## Context

An independent review of the design found choices that can't be changed after the first posting:

- A transaction's ID came from the client's key alone, and many banks share a cell. Two banks with the same key collided.
- The directory listed 50 million customers in etcd. That needs about 31 GB of memory on each member, measured with 2 million keys and scaled up. Requests carry account numbers, and nothing led from those to a customer.
- A request was promised one result forever, but its key row is deleted after 30 days.
- At step 0 every writer had the same epoch, so nothing stopped a second one.

## Decision

- **Transaction ID:** UUIDv5 of the bank, the payer's account and the key. A stored answer is found by the bank and the key.
- **Account number:** bucket × 10^12 + a counter, with 4,096 buckets for customers. The directory maps buckets to cells. The token says who is asking and is never used for routing.
- **Keys:** good for 30 days. A posted transaction stays findable for good, because `transactions` is never pruned or moved out. A declined one isn't.
- **Epoch:** every writer raises it when it starts, also at step 0. Step 1 begins with generation 1.
- **Rules:** `ledger.md` §2 gives each rule the step it holds from, and gains three. R14: nothing leaves a cell before its commit is confirmed. R15: every key, transaction, account and transfer belongs to one bank. R16: a copy refuses a command with an old epoch.
- **Hash:** `ledger.md` §5.6 fixes the fields, their order and their encoding, and now includes `balance_after`.

## Alternatives

| Instead of | Considered | Why not |
|---|---|---|
| A bucket in the number | The cell in the number | Customers could never move to another cell |
| | The cell in a claim of the token | It can't name the payee's cell. Files and partner requests don't carry one for each customer. It is wrong after a move until the token is renewed |
| `transactions` as the permanent record | A separate small table | It would repeat the ID and the hash, and add a write to every posting |
| 10^12 numbers in each bucket | Bits | Numbers above 2^53 aren't exact in every JSON reader |

## Consequences

- Customers move between cells in whole buckets. A single customer can't move alone.
- A bank with its own account numbers needs a table that translates them.
- `transactions` grows by about 125 GB a year for each cell and copy (167 bytes a row, measured).
- A payment that was declined more than 30 days ago can go through if its key is sent again.
- A migration has to compute the new IDs from the old ledger's data, because the old formula was different.
