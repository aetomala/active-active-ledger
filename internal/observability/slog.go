package observability

import (
	"context"
	"log/slog"
)

// SlogLogger is a Logger on top of log/slog. It is suitable for a program that
// writes its log lines to a file or to its standard output, in the format of the
// handler it was given. If the handler adds the source of a line, it is this
// file and not the caller. All methods are safe for concurrent use.
type SlogLogger struct {
	logger *slog.Logger // Where the lines go. Never nil.
}

// NewSlogLogger returns a Logger that writes to logger. Returns ErrNoLogger if
// logger is nil.
func NewSlogLogger(logger *slog.Logger) (*SlogLogger, error) {
	// ===== STEP 1: Validate Required Fields =====
	if logger == nil {
		return nil, ErrNoLogger
	}

	// ===== STEP 2: Initialize and Return =====
	return &SlogLogger{logger: logger}, nil
}

// Debug logs msg at slog's level Debug. If the handler doesn't take that level,
// nothing is written.
func (l *SlogLogger) Debug(ctx context.Context, msg string, keysAndValues ...any) {
	l.logger.DebugContext(ctx, msg, keysAndValues...)
}

// Info logs msg at slog's level Info. If the handler doesn't take that level,
// nothing is written.
func (l *SlogLogger) Info(ctx context.Context, msg string, keysAndValues ...any) {
	l.logger.InfoContext(ctx, msg, keysAndValues...)
}

// Warn logs msg at slog's level Warn. If the handler doesn't take that level,
// nothing is written.
func (l *SlogLogger) Warn(ctx context.Context, msg string, keysAndValues ...any) {
	l.logger.WarnContext(ctx, msg, keysAndValues...)
}

// Error logs msg at slog's level Error. If the handler doesn't take that level,
// nothing is written.
func (l *SlogLogger) Error(ctx context.Context, msg string, keysAndValues ...any) {
	l.logger.ErrorContext(ctx, msg, keysAndValues...)
}

// With returns a new SlogLogger that adds keysAndValues to every line. The one
// it is called on doesn't change.
func (l *SlogLogger) With(keysAndValues ...any) Logger {
	return &SlogLogger{logger: l.logger.With(keysAndValues...)}
}
