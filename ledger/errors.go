package ledger

import "errors"

// Sentinel errors for amounts of money.
var (
	// ErrCurrencyMismatch is returned when two amounts have different currencies.
	ErrCurrencyMismatch = errors.New("currency mismatch")

	// ErrOverflow is returned when a sum doesn't fit into 64 bits.
	ErrOverflow = errors.New("amount overflow")

	// ErrParts is returned when an amount should be split into fewer than one part.
	ErrParts = errors.New("fewer than one part")

	// ErrUnknownCurrency is returned for a currency that isn't in the ledger's list.
	ErrUnknownCurrency = errors.New("unknown currency")
)
