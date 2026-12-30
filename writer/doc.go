// Package writer posts transfers in one cell: it gathers requests into batches,
// decides each one, and commits the answers together with the money —
// docs/design/ledger.md §5.1 to §5.6. Only one writer of a cell can commit at a
// time, because each one raises the cell's epoch when it starts.
package writer
