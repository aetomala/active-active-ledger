# Working in this repo

A prototype. Its job is to answer open questions in the ledger design (`docs/design/`), not to become the product. Prefer the smallest code that answers the question.

## Commands

- `make ci`: everything CI runs.
- `go test -race -p 1 ./...`: always `-p 1`, because the timing tests fail falsely in parallel.

## Rules

- Branch from `dev` and open a pull request into `dev`. `main` only receives promotions from `dev`. Never push to `dev` or `main`, force-push or merge.
- Branch names: `feat/`, `fix/`, `chore/`, `docs/`, `probe/`.
- Commit messages: an imperative subject and an optional bulleted body. No co-author lines, attribution or mention of AI tools, in commits or pull requests.
- `cellowner/`, `consumer/` and `ledger/` started as exact copies of the design's code. When you change behavior there, say in the pull request which design section it affects. Their comments cite design v1.26, and `ledger.md` §16 maps its sections.
- When a change breaks or adds a rule in `docs/design/`, change the design in the same pull request. A change to a rule in `ledger.md` §2 or to a decision also needs an ADR in `docs/adr/`.
- Report probe results as measured, including the ones that contradict the design. Never turn an estimate into a result.
- Keep employer, interview and customer names out of the repo.

## Conventions

- Wrap errors with enough context to identify the operation.
- Define interfaces where they are used.
- Comments explain why, not what.
