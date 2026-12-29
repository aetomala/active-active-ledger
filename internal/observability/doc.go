// Package observability holds the interfaces through which the ledger logs,
// counts and traces, a type that does nothing for each of them, and a logger on
// top of log/slog. It knows no metrics system and no tracing system: the program
// that exports to one brings its own implementation.
package observability
