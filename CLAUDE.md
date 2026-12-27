# Working in this repo

A bank ledger, built in steps (`docs/design/ledger.md` §4). Step 0 is next. Fix the rows for a step in `ledger.md` §15 before you build that step. The design is the source of truth: if it is wrong, stop and change it first.

## Commands

- `make ci`: everything CI runs.
- `go test -race -p 1 ./...`: always `-p 1`, because the timing tests fail falsely in parallel.

## Rules

- Branch from `dev` and open a pull request into `dev`. `main` only receives promotions from `dev`. Never push to `dev` or `main`, force-push or merge.
- Branch names: `feat/`, `fix/`, `chore/`, `docs/`, `probe/`.
- Commit messages: an imperative subject and an optional bulleted body. No co-author lines, attribution or mention of AI tools, in commits or pull requests.
- `probes/` and `model/` are evidence. Product code never imports them. `ADR-0004` says what happened to the earlier prototype.
- When a change breaks or adds a rule in `docs/design/`, change the design in the same pull request. A change to a rule in `ledger.md` §2 or to a decision also needs an ADR in `docs/adr/`.
- Report probe results as measured, including the ones that contradict the design. Never turn an estimate into a result.
- Keep employer, interview and customer names out of the repo.

## Conventions

- Wrap errors with enough context to identify the operation.
- Define interfaces where they are used.
- Comments explain why, not what.
