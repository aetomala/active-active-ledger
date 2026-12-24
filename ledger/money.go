package ledger

import (
	"errors"
	"fmt"
	"math"
)

// Money is an integer count of the currency's minor unit (cents for USD,
// yen for JPY, fils for BHD). Never float64: 0.1 + 0.2 != 0.3 in binary.
type Money struct {
	Minor    int64
	Currency string // ISO 4217 alphabetic code
}

var (
	ErrCurrencyMismatch = errors.New("currency mismatch")
	ErrOverflow         = errors.New("amount overflow")
)

// Add refuses to mix currencies and refuses to wrap around.
func (a Money) Add(b Money) (Money, error) {
	if a.Currency != b.Currency {
		return Money{}, fmt.Errorf("%w: %s + %s", ErrCurrencyMismatch, a.Currency, b.Currency)
	}
	if (b.Minor > 0 && a.Minor > math.MaxInt64-b.Minor) || (b.Minor < 0 && a.Minor < math.MinInt64-b.Minor) {
		return Money{}, ErrOverflow
	}
	return Money{Minor: a.Minor + b.Minor, Currency: a.Currency}, nil
}

// Allocate splits total into n parts that sum exactly to total. The remainder
// goes one minor unit at a time to the first parts: $10.00 / 3 = 3.34, 3.33, 3.33.
// Rounding happens once, at a documented step, never as a side effect.
func Allocate(total int64, n int) []int64 {
	if n <= 0 {
		return nil
	}
	parts := make([]int64, n)
	q, r := total/int64(n), total%int64(n)
	for i := range parts {
		parts[i] = q
		if int64(i) < r {
			parts[i]++
		} else if r < 0 && int64(i) < -r {
			parts[i]--
		}
	}
	return parts
}
