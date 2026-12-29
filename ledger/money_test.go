package ledger_test

import (
	"math"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/aetomala/active-active-ledger/ledger"
)

// ===== Helpers =====

// usd returns an amount in cents.
func usd(minor int64) ledger.Money {
	return ledger.Money{Minor: minor, Currency: "USD"}
}

// ===== Tests =====

var _ = Describe("Money", func() {
	// ===== PHASE 1: Core Operations =====
	Describe("Phase 1: Core Operations", func() {
		DescribeTable("knows the decimals of",
			func(currency string, want int) {
				Expect(ledger.Decimals(currency)).To(Equal(want))
			},
			Entry("the yen", "JPY", 0),
			Entry("the dollar", "USD", 2),
			Entry("the dinar of Bahrain", "BHD", 3),
		)

		DescribeTable("adds",
			func(a, b, want int64) {
				Expect(usd(a).Add(usd(b))).To(Equal(usd(want)))
			},
			Entry("two credits", int64(5000), int64(250), int64(5250)),
			Entry("a debit", int64(5000), int64(-5250), int64(-250)),
		)

		DescribeTable("splits an amount, the first parts first",
			func(total int64, n int, want ...int64) {
				parts, err := ledger.Allocate(usd(total), n)
				Expect(err).NotTo(HaveOccurred())
				Expect(parts).To(HaveLen(len(want)))
				for i, minor := range want {
					Expect(parts[i]).To(Equal(usd(minor)), "part %d", i)
				}
			},
			Entry("into parts that differ", int64(1000), 3, int64(334), int64(333), int64(333)),
			Entry("with two units left over", int64(1001), 3, int64(334), int64(334), int64(333)),
			Entry("below zero", int64(-1000), 3, int64(-334), int64(-333), int64(-333)),
			Entry("into equal parts", int64(900), 3, int64(300), int64(300), int64(300)),
			Entry("into one part", int64(1000), 1, int64(1000)),
			Entry("smaller than the number of parts", int64(2), 3, int64(1), int64(1), int64(0)),
			Entry("of nothing", int64(0), 2, int64(0), int64(0)),
		)

		It("keeps the currency of the amounts", func() {
			yen := func(minor int64) ledger.Money { return ledger.Money{Minor: minor, Currency: "JPY"} }
			Expect(yen(1).Add(yen(2))).To(Equal(yen(3)))
			Expect(ledger.Allocate(yen(3), 2)).To(Equal([]ledger.Money{yen(2), yen(1)}))
		})
	})

	// ===== PHASE 2: Error Cases =====
	Describe("Phase 2: Error Cases", func() {
		DescribeTable("refuses a currency",
			func(currency string) {
				_, err := ledger.Decimals(currency)
				Expect(err).To(MatchError(ledger.ErrUnknownCurrency))
			},
			Entry("that isn't in the list", "XYZ"),
			Entry("in lowercase", "usd"),
			Entry("in lowercase, without decimals", "jpy"),
			Entry("in lowercase, with three decimals", "bhd"),
			Entry("that is empty", ""),
			Entry("with a space after it", "USD "), // CHAR(3) would drop the space, and the hash would keep it
			Entry("with a space before it", " USD"),
			Entry("with a fourth letter", "USDX"),
		)

		It("knows no other code of three capitals", func() {
			var known []string
			for a := 'A'; a <= 'Z'; a++ {
				for b := 'A'; b <= 'Z'; b++ {
					for c := 'A'; c <= 'Z'; c++ {
						code := string([]rune{a, b, c})
						if _, err := ledger.Decimals(code); err == nil {
							known = append(known, code)
						}
					}
				}
			}
			Expect(known).To(Equal([]string{"BHD", "JPY", "USD"}))
		})

		DescribeTable("refuses to add two currencies",
			func(a, b string) {
				sum, err := ledger.Money{Minor: 1, Currency: a}.Add(ledger.Money{Minor: 1, Currency: b})
				Expect(err).To(MatchError(ledger.ErrCurrencyMismatch))
				Expect(sum).To(BeZero())
			},
			Entry("dollars and yen", "USD", "JPY"),
			Entry("yen and dollars", "JPY", "USD"),
			Entry("dollars and dinars", "USD", "BHD"),
			Entry("dollars and no currency", "USD", ""),
			Entry("no currency and dollars", "", "USD"),
		)

		DescribeTable("refuses a sum that is",
			func(a, b int64) {
				sum, err := usd(a).Add(usd(b))
				Expect(err).To(MatchError(ledger.ErrOverflow))
				Expect(sum).To(BeZero())
			},
			Entry("one too high", int64(math.MaxInt64), int64(1)),
			Entry("one too low", int64(math.MinInt64), int64(-1)),
			Entry("twice the highest", int64(math.MaxInt64), int64(math.MaxInt64)),
			Entry("twice the lowest", int64(math.MinInt64), int64(math.MinInt64)),
		)

		DescribeTable("refuses to split an amount into",
			func(n int) {
				parts, err := ledger.Allocate(usd(1000), n)
				Expect(err).To(MatchError(ledger.ErrParts))
				Expect(parts).To(BeNil())
			},
			Entry("no parts", 0),
			Entry("fewer than no parts", -1),
		)
	})

	// ===== PHASE 3: Edge Cases =====
	Describe("Phase 3: Edge Cases", func() {
		DescribeTable("adds up to",
			func(a, b, want int64) {
				Expect(usd(a).Add(usd(b))).To(Equal(usd(want)))
			},
			Entry("exactly the highest amount", int64(math.MaxInt64-1), int64(1), int64(math.MaxInt64)),
			Entry("exactly the lowest amount", int64(math.MinInt64+1), int64(-1), int64(math.MinInt64)),
			Entry("the highest amount with nothing", int64(math.MaxInt64), int64(0), int64(math.MaxInt64)),
			Entry("the lowest amount with nothing", int64(math.MinInt64), int64(0), int64(math.MinInt64)),
		)

		DescribeTable("loses nothing when it splits",
			func(total int64) {
				counts := []int{1_000, 100_000} // At the limits, the remainders need more than 8 and 16 bits
				for n := 1; n <= 100; n++ {
					counts = append(counts, n)
				}
				for _, n := range counts {
					parts, err := ledger.Allocate(usd(total), n)
					Expect(err).NotTo(HaveOccurred())
					Expect(parts).To(HaveLen(n))
					sum, low, high := int64(0), parts[0].Minor, parts[0].Minor
					for _, p := range parts {
						sum, low, high = sum+p.Minor, min(low, p.Minor), max(high, p.Minor)
					}
					Expect(sum).To(Equal(total), "%d parts", n)
					Expect(high-low).To(BeNumerically("<=", 1), "%d parts", n)
				}
			},
			Entry("the highest amount", int64(math.MaxInt64)),
			Entry("the lowest amount", int64(math.MinInt64)),
			Entry("a small amount", int64(97)),
		)
	})
})
