# P-2: does the `cell_fence` check stop an old writer?

**Yes.** In 3,000 takeovers under load, no old batch landed after the raise.

**Setup:** PostgreSQL 17.12, one primary, one machine. The fence is the one in [`ledger.md` §5.4](../../docs/design/ledger.md#54-the-fence). An old writer at epoch 42 commits batches in a loop. At a random moment the new owner raises the fence to 43, reads the tail, and writes three batches. A takeover is broken if an old row appears that wasn't in that tail.

| Variant | Takeovers | Old batches committed | Broken |
|---|---|---|---|
| `FOR SHARE`, as designed | 3,000 | 6,024 | **0** |
| The same without the lock | 3,000 | 7,835 | 2,078 |

The second row is there to show that the test can fail.

**Also checked**

- A raise waits for a batch that already read the fence. A batch that comes second waits for the raise, then sees it.
- A raise to a lower epoch changes nothing. Its transaction must roll back: the design's SQL inserts the `cell_owners` row even when the update matched nothing, and that row is what lets a copy's acknowledgement count.
- A flip's fence ends by `clock_timestamp()`. `now()` still says "fenced" after it has ended, if the transaction began earlier.

**What the design should change:** say that the raise rolls back when it updates no row.

**What this doesn't show:** anything about a second copy of the database. That is P-7.
