# ADR-0007: What the bank may post

**Status:** Accepted. [ADR-0008](0008-no-debit-below-the-limit.md) makes the limit a rule
**Date:** 2027-01-02

## Context

The ledger refused every debit without funds, and the bank couldn't debit a customer's account at all. Both are needed every day: a deposited check comes back after the money is spent, or a card payment settles for more than was approved. The only way around it was `overdraft_allowed`. That opened the account for every other debit too, without a limit, and couldn't be undone while the balance was below zero.

"Frozen" also refused incoming money. And when the bank's own account was short, the customer's payment got a final refusal.

These are meanings that clients of the API will rely on, so they are hard to change later.

## Decision

- **Two request types for the bank:** `bank_transfer` debits any account of that bank and checks the funds. `forced_debit` debits a customer and doesn't. A debit of a customer needs a reason.
- **An overdraft has a limit,** an amount instead of yes or no.
- **Each account has a floor** that the database checks. Only a forced debit or a new limit lowers it, and every credit raises it again, up to minus the limit.
- **A new status, `debits_blocked`:** credits arrive, the customer can't debit, and the bank can. `frozen` keeps its meaning.
- **A shortage of the bank's own account** gets `503`, and nothing is stored.
- **Each account has a product code,** for the totals that the general ledger needs.

## Alternatives

| Instead of | Considered | Why not |
|---|---|---|
| Request types for the bank | The bank acts with a customer's token | The record would say that the customer asked for it |
| A floor | No check in the database, only in the writer | One mistake in the writer could then take any account below zero |
| | Switching the overdraft on for one posting | Another debit can use it, and it can't be switched off below zero |
| Declining a forced debit on a closed account | Booking it to the account for unposted items | The payer is part of the transaction's ID, so the answer would be about another transaction |
| `503` for a shortage | A final refusal | The payment would need a new key, and a new key no longer protects against paying twice |

## Consequences

- No rule of `ledger.md` §2 changes. §1 no longer promises that every debit without funds is rejected.
- A system that may send forced debits can take any customer below zero. Its token must be given out with care.
- A caller has to try again after `payer_short`, and somebody has to top up the account.
- A court order for a part of a balance still blocks all of it, until the ledger has holds.
