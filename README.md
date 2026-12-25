# active-active-ledger

A prototype of a ledger that takes writes in more than one cloud provider, while each account still has exactly one writer. It exists to answer questions the design can't answer on paper. It isn't production code.

The design is kept separately. Section references such as §4.4 in the code point to **design v1.25**.

## What's here

| Path | What it is |
|---|---|
| `cellowner/` | The single writer for one ledger cell: lease, fencing, promotion order, handoff (§4.4) |
| `consumer/` | One downstream consumer for one cell: resume, gap fill, hand-back (§13.1) |
| `ledger/` | Money in minor units, entries and the hash chain (§5.3, §5.4) |
| `model/` | An exhaustive check of the flip and rollback version rules (§6.1 rule 7, §13.4). `python3 model/flip.py 9` |
| `probes/` | One folder per question, with how it was measured and the result |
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

1. One cell: a writer that commits fenced batches to one PostgreSQL.
2. Takeover: three PostgreSQL and three etcd nodes, with one provider removed.
3. Cross-cell transfers through clearing accounts.
4. The outbox and one consumer.

Out of scope: fraud, card stand-in, statements and the migration from a single primary.
