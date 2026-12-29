# P-3: what does a batch cost?

**Less than the design expects.** A cell keeps up with the skewed peak with about ten times the room, on this machine and this schema.

**Setup:** PostgreSQL 17.12, one primary and two standbys (`ANY 1 (b, c)`), all on one machine with 2 cores and one disk. Each standby is behind a proxy that adds a 1.5 ms round trip. 2 million accounts. A batch reads the fence, the keys and the accounts, decides in memory, computes the hash chain, and writes seven sets of rows: 12 round trips with `BEGIN` and `COMMIT`. One run.

| | Estimated before | Measured |
|---|---|---|
| Statements, batch of 50 | 15–16 ms, p99 26–27 ms | 4.8 ms, p99 9.7 ms |
| Batch commit p99 | ≤ 20 ms | 10.2 ms |
| Capacity at p50 | ~2,200/s | 5,359/s |
| Capacity at p99 | ~1,000/s | 2,430/s |
| One posting per transaction | ~120/s | 238/s at p50, 134/s at p99 |

Arrivals at random moments, gathered for 5 ms or 50 postings, one minute each:

| Rate | What it is | Arrival to commit p50 | p99 | Worst |
|---|---|---|---|---|
| 78/s | A cell's peak | 11.3 ms | 17.3 ms | 21.1 ms |
| 235/s | The skewed peak | 11.1 ms | 17.5 ms | 48.4 ms |
| 1,000/s | About 4x that | 13.8 ms | 24.4 ms | 72.5 ms |

The design allows a posting p99 of ~50 ms. In the first 300 batches, with a cold cache, the commit p99 was 27.1 ms. Afterwards 790,586 entries were gap-free, with the chain intact and a sum of 0.

**What makes these numbers too good**

- The writer and the primary share a machine. A real network adds a round trip 12 times: about 2 ms at 0.15 ms each.
- The tables start empty, apart from the accounts. Months of history make the indexes larger than memory.
- There is no reverse-sync slot, no relay reading the outbox and no display reads.
- It is a test schema. The design didn't fix one when this ran.
- The hash is an older one: `entry.go` and `money.go` in this folder are the code that ran. The ledger's own hash also covers `balance_after`, and that wasn't measured.

**What makes them too bad:** three servers share one disk and two cores.

**What the design should change:** nothing yet. Its figures are the safer ones to quote until this runs with real history, a real network and separate machines.
