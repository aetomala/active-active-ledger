# Probes

Each probe answers one open question from the design. It gets a folder `p<N>-<slug>/` with the code and a `RESULT.md`: the question, the setup, the numbers, and what the design should change.

| Probe | Question | What the design expects | Status |
|---|---|---|---|
| P-1 | How long until a lease expires when the lost node was also etcd's leader? | ≤ 10 s after the last renewal (§4.5). etcd restarts every lease at its full TTL when a new leader is elected, so the estimate is 12–13 s | Not started |
| P-2 | Does the `cell_fence` check stop an old writer on real PostgreSQL? | An old-epoch batch commits before the raise or aborts, never after (§4.3) | Not started |
| P-3 | What does a batch cost, with the counter row and the hash chain? | Batch commit p99 ≤ 20 ms, posting p99 ≤ ~50 ms (§7) | Not started |
| P-4 | How long do detach, catch-up and promote take? | ~0.5 s, ~1–2 s and ~1–2 s (§4.5) | Not started |
| P-5 | Can the writer resolve a commit whose outcome is unknown? | Yes, through the flush position and `pg_xact_status` (§4.4) | Not started |
| P-6 | Does a redelivered cross-cell transfer ever pay twice? | Never, for either stored answer (§3.3) | Not started |

P-1 comes first: it decides whether the design's failover time holds.
