package observability

import "errors"

// Sentinel errors for the constructors.
var (
	// ErrNoLogger is returned when the logger to write to is nil.
	ErrNoLogger = errors.New("logger is required")
)
