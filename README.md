# active-active-ledger

A bank ledger that grows from one database into one that takes writes in two cloud providers, while each account still has exactly one writer.

**Status:** the design is ready for step 0. No product code exists yet.

The design is in [`docs/design/`](docs/design/ledger.md). Section references such as §4.4 in the probe results point to an earlier version, v1.26. [`ledger.md` §16](docs/design/ledger.md#16-where-the-earlier-sections-went) maps them.

## What's here

| Path | What it is |
|---|---|
| `ledger/` | Money in minor units, entries and the hash chain ([`ledger.md` §5.6](docs/design/ledger.md#56-money)) |
| `model/` | An exhaustive check of the flip and rollback version rules (§6.1 rule 7, §13.4). `python3 model/flip.py 9` |
| `probes/` | One folder per question, with how it was measured and the result |
| `docs/design/` | The design: the ledger, and the migration from an existing one |
| `docs/adr/` | Decisions |

An earlier prototype of the writer and a consumer was removed. [ADR-0004](docs/adr/0004-build-in-this-repo.md) says why, and where to find it.

## Build and test

```bash
make ci
```

Tests run one package at a time (`-p 1`), because tests that measure time give false failures in parallel. The probes need a PostgreSQL 17 `bin` directory: see [`probes/README.md`](probes/README.md).

## Branches

Work happens on branches from `dev` and merges into `dev`. `main` holds only what has been promoted from `dev` as stable.

## Build order

The five steps are in [`ledger.md` §4](docs/design/ledger.md#4-the-steps). Step 0, one cell on one PostgreSQL, is next.

Out of scope for now: fraud, card stand-in, statements and the migration.
