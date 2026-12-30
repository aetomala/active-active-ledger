# active-active-ledger

A bank ledger that grows from one database into one that takes writes in two cloud providers, while each account still has exactly one writer.

**Status:** step 0 is being built. The schema of a cell exists, and the code that applies it and writes a new cell's first rows. So do amounts, entries and their hashes, and the writer. When a commit returns an error, the writer stops. It doesn't yet find out what became of it. The API doesn't exist yet.

The design is in [`docs/design/`](docs/design/ledger.md).

## What's here

| Path | What it is |
|---|---|
| `ledger/` | Money in minor units, entries and their hash chain ([`ledger.md` §5.6](docs/design/ledger.md#56-money)), transaction IDs and request hashes ([§5.2](docs/design/ledger.md#52-one-key-one-result)) |
| `schema/` | The SQL files of a cell's database, and the code that applies them and writes a new cell's first rows ([`ledger.md` §3.4](docs/design/ledger.md#34-applying-the-schema)) |
| `writer/` | The one writer of a cell: it gathers transfers into batches and commits the answers together with the money ([`ledger.md` §5](docs/design/ledger.md#5-posting-money)) |
| `internal/observability/` | The interfaces for logs, metrics and traces, types that do nothing, and a logger on top of `log/slog` |
| `internal/testutil/` | What the tests with a PostgreSQL share |
| `model/` | An exhaustive check of the flip and rollback version rules in [`migration.md` §7](docs/design/migration.md#7-rolling-a-cell-back). `python3 model/flip.py 9` |
| `probes/` | One folder per question, with how it was measured and the result |
| `docs/design/` | The design: the ledger, and the migration from an existing one |
| `docs/adr/` | Decisions |

An earlier prototype of the writer and a consumer was removed. [ADR-0004](docs/adr/0004-build-in-this-repo.md) says why, and where to find it.

## Build and test

```bash
make ci
```

Most tests of `schema/` and `writer/` need a PostgreSQL 17, from 17.12 on, and an administrator's connection to it. They create databases named `ledger_test_…` and drop them, and they create four roles that stay: `ledger_owner`, `ledger_writer`, `ledger_test_owner` and `ledger_test_writer`. The last two can log in with a known password, so don't use a server that others can reach.

```bash
export LEDGER_REQUIRE_POSTGRES=1
export LEDGER_TEST_POSTGRES_DSN='postgres://postgres:<password>@localhost:5432/postgres?sslmode=disable'
make ci
```

Without `LEDGER_TEST_POSTGRES_DSN` those tests are skipped. With `LEDGER_REQUIRE_POSTGRES=1` they fail instead.

Tests run one package at a time (`-p 1`), because tests that measure time give false failures in parallel. The probes need a PostgreSQL 17 `bin` directory: see [`probes/README.md`](probes/README.md).

## Contributing

See [`CONTRIBUTING.md`](CONTRIBUTING.md) for branches, commits and what a change to the design needs.

## Build order

The five steps are in [`ledger.md` §4](docs/design/ledger.md#4-the-steps). Step 0, one cell on one PostgreSQL, is being built.

Out of scope for now: fraud, card stand-in, statements and the migration.
