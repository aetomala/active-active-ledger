# P-5: can the writer resolve a commit whose outcome is unknown?

**Yes.** In all 207 unknown commits, the answer matched what both copies held in the end.

**Setup:** PostgreSQL 17.12, a primary and one synchronous standby on one machine, pgx 5.11.0. The steps are those that [`ledger.md` §5.5](../../docs/design/ledger.md#55-when-a-commit-returns-an-error) had at the time. It has others now, because the writer's role may not end a session. This probe ran as an administrator. The client gives up on `COMMIT` after 1 s. A proxy between the client and the primary loses or delays data. "Idle" is `idle_in_transaction_session_timeout`: the design uses 2 s.

| What went wrong | Idle | Unknown | Committed | Aborted | Terminated by the writer | Time to resolve, p50 / max |
|---|---|---|---|---|---|---|
| The standby stalls, then returns | 2 s | 35 | 35 | 0 | 0 | 1.47 s / 2.87 s |
| The answer is lost | 2 s | 35 | 35 | 0 | 0 | 1 ms / 3 ms |
| The `COMMIT` is lost | 2 s | 35 | 0 | 35 | 0 | 1.00 s / 1.01 s |
| The `COMMIT` arrives late | 2 s | 34 | 22 | 12 | 0 | 0.72 s / 1.01 s |
| The `COMMIT` is lost | 20 s | 35 | 0 | 35 | 35 | 1.01 s / 1.01 s |
| The `COMMIT` arrives late | 20 s | 33 | 24 | 9 | 9 | 0.51 s / 1.01 s |

116 of the 207 had committed. A writer that told those customers "failed" would have been wrong each time.

**Also checked**

- A standby that stays away: the writer steps down after 5 s and doesn't guess.
- pgx's default sends a cancel request when a `COMMIT` times out. The row then showed on the primary while the standby didn't have it. With a `DialFunc` that refuses the second dial, it didn't show.

**What the design should change:** say that the 2 s idle timeout normally ends an orphan before the writer has to. It fires 2 s after the last statement, which is when the writer finishes its 1 s of waiting and 1 s of polling. Terminating the session is the backstop, not the usual path.

**What this doesn't show:** a primary that fails while the outcome is unknown, or a batch of 50.
