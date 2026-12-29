# ADR-0004: Build the ledger in this repo and remove the prototype

**Status:** Accepted
**Date:** 2026-12-27

## Context

ADR-0001 said that this repo is a throwaway prototype and that the real ledger starts in a new one. Since then the design, its decisions and the probe results have moved here, and ADR-0002 wants a rule and its code to change together. A new repo would split them again.

ADR-0001 also warned that prototype code tends to survive into production. That still holds. `cellowner/` and `consumer/` came from the old design's text. They ran only against fakes, and a review found faults in the takeover steps that `cellowner/` follows.

## Decision

- The ledger is built here, step by step, as `ledger.md` §4 describes.
- `cellowner/` and `consumer/` are deleted. New code is written from the design, not adapted from them.
- `ledger/` stays, because probe P-3 uses it. It doesn't match the hash format of `ledger.md` §5.6 yet, so step 0 corrects it first.
- `probes/` and `model/` stay. They are evidence, and nothing in the product may import them.

## Consequences

- The deleted code and its 37 tests are in the history: the last commit that has them is `22fa74e`. The test names there are a useful list of cases for step 1 and step 2.
- The root module gets the PostgreSQL driver at step 0, and worklease at step 1, at v1.1.0 or later.
- Until the schema of step 0 is written, CI checks little more than that the code compiles.
