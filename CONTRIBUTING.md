# Contributing

## Before you start

The design in [`docs/design/`](docs/design/ledger.md) says what to build. If it is wrong or unclear, change it first. Problems that are already known are listed by step in [`ledger.md` §15](docs/design/ledger.md#15-open-items). Fix the rows of a step before you build it.

## Branches and pull requests

- Branch from `dev` and open the pull request into `dev`. `main` only receives what is stable.
- Branch names: `feat/`, `fix/`, `chore/`, `docs/`, `probe/`.
- Commit messages have an imperative subject and an optional bulleted body.
- One pull request does one thing. It says what changed and why.

## Checks

`make ci` runs the checks of the root module. The tests that need PostgreSQL are skipped without one, so set the two variables in the [README](README.md#build-and-test) before you open a pull request. Tests run one package at a time (`-p 1`), because tests that measure time fail falsely in parallel.

CI also looks for known vulnerabilities that the code reaches, with `govulncheck ./...` in the root module and in `probes/`. Most of them are in Go's own library, so an older Go on your machine can find some that CI doesn't.

## Changes to the design

- A change that breaks or adds a rule changes the design in the same pull request.
- A change to a rule in `ledger.md` §2, or to a decision, also needs an ADR in [`docs/adr/`](docs/adr/).

## Results

- Report a probe's result as measured, also when it contradicts the design. Say what it doesn't show.
- An estimate stays marked as an estimate until something has measured it.
- `probes/` and `model/` are evidence. Product code never imports them.

## Code

- Wrap errors with enough context to identify the operation.
- Define interfaces where they are used. The exception is `internal/observability/`: its interfaces are for every component that logs, counts or traces.
