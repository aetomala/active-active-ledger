# ADR-0002: Build in steps, with cells from launch

**Status:** Accepted, 2026-12-26
**Date:** 2026-12-26

## Context

The earlier design (v1.26) began with a bank that already had a ledger on one provider. Most of its hardest part was getting customers out of that ledger. It lived outside this repo, in one long document that also held the code.

A ledger that is built new has a choice. It can start as one database and be split later, or it can have cells from the first day.

## Decision

- The design lives in `docs/design/`. A change to code and to the rule behind it goes in one pull request.
- The ledger grows in five steps: one cell, takeover, many cells, more than one provider, active-active. Each step names what has to be true before the next one starts.
- Customers are in 64 cells from launch, which is after step 2.
- Moving from an existing ledger is a separate document.
- `ledger.md` §2 lists the rules that no step may break. A change to one needs an ADR.

## Consequences

- Going active-active moves cells and copies. It never splits customers out of a shared database.
- Transfers between cells have to work before launch, and the bank runs 64 PostgreSQL instances from the start.
- A bank that launches after step 2 doesn't survive the loss of its provider until step 3 is done.
- Code comments and probe results still cite v1.26. `ledger.md` §16 maps those sections.
