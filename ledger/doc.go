// Package ledger holds the values that a cell stores for good: amounts of
// money, entries with their hash chain, transaction IDs and request hashes —
// docs/design/ledger.md §5.2 and §5.6. It only computes. It never reads a clock,
// a database or the network.
package ledger
