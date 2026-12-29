package observability

import (
	"context"
	"time"
)

// ===== Logging =====

// Logger writes structured log lines. It is suitable for every component of the
// ledger. The context comes first, so that an implementation can take the trace
// from it. In keysAndValues, each name is followed by its value. All methods of
// an implementation must be safe for concurrent use.
type Logger interface {
	// Debug logs internal state that only matters while looking for a fault.
	Debug(ctx context.Context, msg string, keysAndValues ...any)

	// Info logs a start, a stop or another important change.
	Info(ctx context.Context, msg string, keysAndValues ...any)

	// Warn logs a failure that the component recovers from.
	Warn(ctx context.Context, msg string, keysAndValues ...any)

	// Error logs a failure that is returned to the caller or ends the component.
	Error(ctx context.Context, msg string, keysAndValues ...any)

	// With returns a Logger that adds keysAndValues to every line. The one it is
	// called on doesn't change.
	With(keysAndValues ...any) Logger
}

// ===== Metrics =====

// Metrics records numbers under a name — the signals of docs/design/ledger.md
// §13. It is suitable for every component of the ledger. The labels are the cell,
// the location and a few fixed names, never an account, a customer or a
// transaction. An implementation must not change the map of labels, because
// callers use one map for many calls. All methods of an implementation must be
// safe for concurrent use.
type Metrics interface {
	// IncrementCounter adds 1 to a counter.
	IncrementCounter(name string, labels map[string]string)

	// AddCounter adds value to a counter. The value is never below zero.
	AddCounter(name string, value float64, labels map[string]string)

	// SetGauge sets a gauge to value.
	SetGauge(name string, value float64, labels map[string]string)

	// RecordHistogram adds value to a histogram.
	RecordHistogram(name string, value float64, labels map[string]string)

	// RecordDuration adds d to a histogram, in seconds.
	RecordDuration(name string, d time.Duration, labels map[string]string)
}

// ===== Tracing =====

// Tracer starts spans. It is suitable for every component of the ledger. All
// methods of an implementation must be safe for concurrent use.
type Tracer interface {
	// Start starts a span as a child of the one in ctx, if there is one. It
	// returns a context that carries the new span. The caller ends the span.
	Start(ctx context.Context, name string) (context.Context, Span)
}

// Span is one timed operation in a trace. It is suitable for one operation, from
// its start to its end. All methods of an implementation must be safe for
// concurrent use.
type Span interface {
	// SetStatus says how the operation ended. The description is for errors.
	SetStatus(code StatusCode, description string)

	// SetAttributes adds attrs to the span.
	SetAttributes(attrs map[string]string)

	// RecordError adds err to the span. It doesn't set the status.
	RecordError(err error)

	// End ends the span. Nothing may be added afterwards.
	End()
}

// StatusCode says how the operation of a span ended. It is suitable for
// Span.SetStatus. It is a plain value without shared state, so copies are safe
// for concurrent use.
type StatusCode int

const (
	StatusOK    StatusCode = iota // The operation succeeded
	StatusError                   // The operation failed
)
