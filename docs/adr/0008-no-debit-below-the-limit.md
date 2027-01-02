# ADR-0008: No debit leaves an account below its limit

**Status:** Accepted
**Date:** 2027-01-02

## Context

ADR-0007 gave every account an overdraft limit and a floor, and gave the bank a debit that doesn't check the funds. It changed no rule of `ledger.md` §2. So the promise that a customer can't spend money that isn't there stood only in §1 and §5.8, where a later step could weaken it without an ADR. It is as basic as balanced entries.

## Decision

**A new rule, R18, from step 0:** no debit leaves an account below its limit, except a forced debit by the bank, which always has a reason. A clearing account has no limit, and neither has the suspense account of a migration.

- **The limit** is minus `overdraft_limit_minor`, which is zero unless the bank agreed to an overdraft.
- **The bank's own accounts** have a limit too. A forced debit is only for a customer's account.
- **"Leaves", not "takes":** after a forced debit or a lower limit, an account can already be below its limit. Then every other debit is refused, however small, until credits have brought the account back far enough.

## Alternatives

| Instead of | Considered | Why not |
|---|---|---|
| A rule in §2 | Leaving it in §1 and §5.8 | A change there needs no ADR, and no test has to name it |
| Naming the accounts without a limit | A rule without exceptions | It would be false. A clearing account is below zero while another cell owes this one (`ledger.md` §7) |
| Two exceptions for accounts | A limit for clearing accounts as well | A transfer between cells would stop when the limit is reached, although the money is there |

## Consequences

- Nothing that §5.8 describes changes. This only makes it a rule.
- Every new kind of debit, such as one from a hold, has to check the funds or needs an ADR.
- Another class of account without a limit needs an ADR too.
- The writer checks each item, and the database checks each account once for a whole batch. So the rule needs a test for a debit without funds that stands before a credit in the same batch, because the database can't see that one.
