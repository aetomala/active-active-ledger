# ADR-0005: PostgreSQL 17, two roles, and our own schema files

**Status:** Accepted
**Date:** 2026-12-28

## Context

The design fixed the tables of a cell, but not the PostgreSQL version, the database roles, or how the tables get there. Rule R2 allowed only one write outside a batch, the fence. Applying a schema is a second one.

## Decision

- **Version:** PostgreSQL 17, from 17.12 on. The probes ran on 17.12.
- **Roles:** `ledger_owner` owns the tables. `ledger_writer` has only the rights that a batch needs.
- **Schema:** numbered SQL files, applied by the ledger's own program in one transaction. A merged file never changes, and there is no way back.
- **R2** names the schema and a cell's first rows as a second exception. An upgrade raises the epoch, so a writer that is still running stops.
- **Constraints:** the database also refuses a second fence row, an impossible account number or bucket, a currency that isn't three capital letters, a hash that isn't 32 bytes, and a customer on a bank's own account.

## Alternatives

| Instead of | Considered | Why not |
|---|---|---|
| Our own program | A migration tool | It would be one more dependency, and it doesn't know the fence |
| PostgreSQL 17 | A newer major version | The probes haven't run on one |
| Raising the epoch | Asking the operator to stop the writer | Nothing would notice a writer that was forgotten |
| Grants for the owner too | Taking `UPDATE` away from it | Foreign keys are checked with the owner's rights, so inserting an entry fails |

## Consequences

- We write and test the program that applies the schema.
- Every upgrade ends the running writer. It has to start again.
- A new major version needs the probes to run again first.
- From step 1 the epoch comes from the lease, so the upgrade has to get it there.
