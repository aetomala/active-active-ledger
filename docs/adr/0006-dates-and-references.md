# ADR-0006: Business dates and references in every entry

**Status:** Accepted
**Date:** 2027-01-02

## Context

A review from a bank's point of view found that an entry says when it was written, but not which day it counts for. Interest, statements, the end of a month and every daily total need that day. An entry also couldn't name the outside item that it belongs to, such as a check.

Entries are never updated, so an entry without a date never gets one. ADR-0003 fixed the fields of the hash. No hash is archived yet and no cell holds real postings, so the format can still change without a second version.

## Decision

- **Two dates** in every entry and transaction. `business_date` is the day that is open in the bank's books. `effective_date` is the day from which it counts for the customer.
- **One open day for each bank,** in the cell's own database, so a takeover doesn't change it. Closing a day is a batch item.
- **A new rule, R17:** every entry has a business date, and a closed day never gets another entry.
- **Two references:** `external_ref` for the outside item, and `transaction_code` for what it was. A request of the bank can also set `reason_code` and `reverses`.
- **The hash** covers the dates and both references. `ledger.md` §5.6 has the new format, and it replaces the old one.

## Alternatives

| Instead of | Considered | Why not |
|---|---|---|
| An open day for each bank | The date of `posted_at` | It is UTC, and a payment from before the cutoff can be written after it |
| | The time of arrival at the gateway | If the first try is lost with the writer, nothing remembers when it arrived |
| New fields in the hash | The same fields outside it | Somebody could change a date, and no check would show it |
| Replacing the format | A version, from a recorded `seq` | Every verifier would need both for good, to protect entries that don't exist |
| `transaction_code` | More values for `kind` | `kind` is the ledger's own word. The bank's list changes without the ledger |

## Consequences

- The schema file fails in a cell that already has transactions or entries.
- A bank has to close its day, on its own calendar. If it forgets, entries count for the wrong day.
- A payment that arrives between the cutoff and the closing still counts for the old day.
- None of these fields can be corrected after the entry is written, and none may hold personal data.
