# ADR-0001: The prototype answers questions and is disposable

**Status:** Superseded by [ADR-0004](0004-build-in-this-repo.md)
**Date:** 2026-12-24

## Context

The design has open items that only running code can close, such as real takeover times and the cost of a fenced batch. A later, separate project will build the full implementation with a spec-driven workflow. Code written quickly to answer a question tends to survive into production unless something says it shouldn't.

## Decision

- This repo holds probes and the least code they need.
- Every piece of work names the design question it answers.
- The full implementation starts in its own repo. It takes the design, these ADRs, the probe results and the tests. It doesn't take the prototype's code by default.

## Consequences

- Shortcuts are fine here if they don't affect the answer, and the result says what they were.
- The tests have to be good enough to carry over, because they are what the implementation inherits.
- The prototype ends when the remaining open items need production code to answer.
