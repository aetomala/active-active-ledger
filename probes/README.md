# Probes

Each probe answers one open question from the design. It gets a folder `p<N>-<slug>/` with the code and a `RESULT.md`: the question, the setup, the numbers, and what the design should change.

"Tried once" means that the design's Appendix A.4 or a review reports a run made outside this repo. It isn't a result here until the probe's code and numbers are in its folder.

## Running them

The probes are their own Go module, so the PostgreSQL driver isn't a dependency of the ledger's code. They start throwaway servers from a PostgreSQL 17 `bin` directory:

```bash
cd probes
PROBE_PG_BIN=/path/to/pg17/bin go test -count=1 -v -timeout 15m ./p2-fence
```

Without `PROBE_PG_BIN` they skip, and CI only compiles them. Run one at a time: P-3 measures time.

## Next, in this order

| Probe | Question | What the design expects (v1.26) | Status |
|---|---|---|---|
| P-2 | Does the `cell_fence` check stop an old writer on real PostgreSQL? | An old-epoch batch commits before the raise or aborts, never after (§4.3) | [Done](p2-fence/RESULT.md): 0 broken in 3,000 takeovers |
| P-3 | What does a batch cost, with the counter row and the hash chain? | Batch commit p99 ≤ 20 ms, posting p99 ≤ ~50 ms, ~1,000 postings/s at p99 (§7) | [Done](p3-batch-cost/RESULT.md) on one machine: 10.2 ms, 17.5 ms and 2,430/s |
| P-5 | Can the writer resolve a commit whose outcome is unknown? | Yes, through the flush position and `pg_xact_status` (§4.4) | [Done](p5-unknown-commit/RESULT.md): 207 of 207 right |
| P-7 | Does every copy whose acknowledgement counts really hold the commit? | A copy counts only after it shows the new epoch's row. Stop a promotion after each sub-step, then take over again (§4.5) | Tried once on four servers, without an agent |
| P-8 | What does a stalled disk cost, at every line of a takeover and while serving? | One bounded retry, ~15–23 s, once (§4.5) | Fakes only |
| P-1 | How long until a lease expires when the lost node was also etcd's leader? | 9.6–10.6 s with the leader elsewhere, 12.8–14.5 s with it lost (§4.5) | Tried once, with a prototype backend. Repeat with worklease's own |
| P-4 | How long does a whole takeover take, 100 times? | ~14–20 s, or ~16–24 s if the lease store's leader is lost too (§4.5) | Not started |
| P-9 | How long do a `CHECKPOINT` and a clean shutdown take on a loaded primary? | Under 5 s once the `CHECKPOINT` has run first (§4.5) | Not started |
| P-6 | Does a redelivered cross-cell transfer ever pay twice? | Never, for either stored answer, or for two payers with one key (§3.3) | Tried once: the SQL only |

## Later

These wait until the takeover works: the flip job killed after every step (§6.1 rule 7), one key through a whole round trip (§5.1), a quiet bank's stream through a provider loss (§5.8), and the card matrix (§5.7).
