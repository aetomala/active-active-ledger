package ledger

import (
	"fmt"
	"math"
)

// ===== Currencies =====

// Decimals returns how many decimals the minor unit of currency has: 2 for USD,
// because a dollar has 100 cents. Returns ErrUnknownCurrency if currency isn't
// in the list, also if it is written in lowercase. A new currency is one more
// case. A case never changes once the currency has a posting, because it gives
// every stored amount its meaning.
func Decimals(currency string) (int, error) {
	switch currency {
	case "JPY":
		return 0, nil
	case "USD":
		return 2, nil
	case "BHD":
		return 3, nil
	}
	return 0, fmt.Errorf("%w: %q", ErrUnknownCurrency, currency)
}

// ===== Amounts =====

// Money is an amount in one currency, counted in the currency's minor unit —
// cents for USD, yen for JPY, fils for BHD. It is suitable for balances and for
// both sides of a posting. It is never a float, because 0.1 + 0.2 isn't 0.3 in
// binary. It doesn't check its own currency — Decimals does. It is a plain value
// without shared state, so copies are safe for concurrent use.
type Money struct {
	Minor    int64  // Below zero for a debit or an overdrawn balance
	Currency string // ISO 4217, three capital letters
}

// Add returns the sum of m and other. Returns ErrCurrencyMismatch if their
// currencies differ, and ErrOverflow if the sum doesn't fit into 64 bits. The
// amount is empty with every error. Neither m nor other changes.
func (m Money) Add(other Money) (Money, error) {
	// ===== STEP 1: Compare the Currencies =====
	if m.Currency != other.Currency {
		return Money{}, fmt.Errorf("%w: %q and %q", ErrCurrencyMismatch, m.Currency, other.Currency)
	}

	// ===== STEP 2: Check the Limits =====
	if other.Minor > 0 && m.Minor > math.MaxInt64-other.Minor {
		return Money{}, fmt.Errorf("%w: %d + %d", ErrOverflow, m.Minor, other.Minor)
	}
	if other.Minor < 0 && m.Minor < math.MinInt64-other.Minor {
		return Money{}, fmt.Errorf("%w: %d + %d", ErrOverflow, m.Minor, other.Minor)
	}

	// ===== STEP 3: Add =====
	return Money{Minor: m.Minor + other.Minor, Currency: m.Currency}, nil
}

// Allocate splits total into n parts that add up to total exactly. The remainder
// goes to the first parts, one minor unit each: 10.00 into 3 is 3.34, 3.33 and
// 3.33. An amount below zero is split the same way, into -3.34, -3.33 and -3.33.
// Returns ErrParts if n is below 1. The result has n elements, so n must never
// come from a request unchecked.
func Allocate(total Money, n int) ([]Money, error) {
	// ===== STEP 1: Validate the Number of Parts =====
	if n < 1 {
		return nil, fmt.Errorf("%w: %d", ErrParts, n)
	}

	// ===== STEP 2: Divide =====
	each, rest := total.Minor/int64(n), total.Minor%int64(n)
	unit := int64(1)
	if rest < 0 { // Go's remainder has the sign of the total
		unit, rest = -1, -rest
	}

	// ===== STEP 3: Give the Remainder to the First Parts =====
	parts := make([]Money, n)
	for i := range parts {
		parts[i] = Money{Minor: each, Currency: total.Currency}
		if int64(i) < rest {
			parts[i].Minor += unit
		}
	}
	return parts, nil
}
