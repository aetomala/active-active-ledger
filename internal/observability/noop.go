package observability

import (
	"context"
	"time"
)

// ===== Logging =====

// NoOpLogger is a Logger that writes nothing. It is suitable as the default of a
// component that was given no logger, and for tests. All methods are safe for
// concurrent use.
type NoOpLogger struct{}

// Debug does nothing.
func (NoOpLogger) Debug(context.Context, string, ...any) {}

// Info does nothing.
func (NoOpLogger) Info(context.Context, string, ...any) {}

// Warn does nothing.
func (NoOpLogger) Warn(context.Context, string, ...any) {}

// Error does nothing.
func (NoOpLogger) Error(context.Context, string, ...any) {}

// With returns the same NoOpLogger.
func (l NoOpLogger) With(...any) Logger { return l }

// ===== Metrics =====

// NoOpMetrics is a Metrics that records nothing. It is suitable as the default
// of a component that was given no metrics, and for tests. All methods are safe
// for concurrent use.
type NoOpMetrics struct{}

// IncrementCounter does nothing.
func (NoOpMetrics) IncrementCounter(string, map[string]string) {}

// AddCounter does nothing.
func (NoOpMetrics) AddCounter(string, float64, map[string]string) {}

// SetGauge does nothing.
func (NoOpMetrics) SetGauge(string, float64, map[string]string) {}

// RecordHistogram does nothing.
func (NoOpMetrics) RecordHistogram(string, float64, map[string]string) {}

// RecordDuration does nothing.
func (NoOpMetrics) RecordDuration(string, time.Duration, map[string]string) {}

// ===== Tracing =====

// NoOpTracer is a Tracer whose spans record nothing. It is suitable as the
// default of a component that was given no tracer, and for tests. All methods
// are safe for concurrent use.
type NoOpTracer struct{}

// Start returns ctx as it is, and a NoOpSpan.
func (NoOpTracer) Start(ctx context.Context, _ string) (context.Context, Span) {
	return ctx, NoOpSpan{}
}

// NoOpSpan is a Span that records nothing. It is suitable for NoOpTracer and for
// tests. All methods are safe for concurrent use.
type NoOpSpan struct{}

// SetStatus does nothing.
func (NoOpSpan) SetStatus(StatusCode, string) {}

// SetAttributes does nothing.
func (NoOpSpan) SetAttributes(map[string]string) {}

// RecordError does nothing.
func (NoOpSpan) RecordError(error) {}

// End does nothing.
func (NoOpSpan) End() {}
