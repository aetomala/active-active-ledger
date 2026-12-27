# active-active-ledger

A prototype of a ledger that takes writes in more than one cloud provider, while each account still has exactly one writer. It exists to answer questions the design can't answer on paper. It isn't production code.

The design is in [`docs/design/`](docs/design/ledger.md). Section references such as §4.4 in the code point to an earlier version, v1.26. [`ledger.md` §16](docs/design/ledger.md#16-where-the-earlier-sections-went) maps them.

## What's here

| Path | What it is |
|---|---|
| `cellowner/` | The single writer for one ledger cell: lease, fencing, promotion order, handoff (§4.4) |
| `consumer/` | One downstream consumer for one cell: resume, gap fill, hand-back (§13.1) |
| `ledger/` | Money in minor units, entries and the hash chain (§5.3, §5.4) |
| `model/` | An exhaustive check of the flip and rollback version rules (§6.1 rule 7, §13.4). `python3 model/flip.py 9` |
| `probes/` | One folder per question, with how it was measured and the result |
| `docs/design/` | The design: the ledger, and the migration from an existing one |
| `docs/adr/` | Decisions made while prototyping |

`cellowner` and `consumer` run against interfaces. Their tests use fakes and [worklease](https://github.com/aetomala/worklease)'s in-memory backend, so nothing here has touched PostgreSQL, etcd or Kafka yet.

## Build and test

```bash
make ci
```

The tests run one package at a time (`-p 1`). The hand-back and rehome tests depend on timing and give false failures when packages run in parallel. A full run takes a little over two minutes.

## Branches

Work happens on branches from `dev` and merges into `dev`. `main` holds only what has been promoted from `dev` as stable.

## Build order

The five steps are in [`ledger.md` §4](docs/design/ledger.md#4-the-steps). Step 0, one cell on one PostgreSQL, is next.

Out of scope for now: fraud, card stand-in, statements and the migration.
