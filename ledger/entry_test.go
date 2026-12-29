package ledger_test

import (
	"encoding/hex"
	"strings"
	"time"

	"github.com/google/uuid"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/aetomala/active-active-ledger/ledger"
)

// ===== Written-out Values =====

// These hashes were computed outside this package, by a Python program and by
// PostgreSQL. A change here means that every stored hash becomes wrong.
const (
	payerHash  = "b13bf790cfc67906437d26b866e0dfe4d08bdb8e558af5f85a4b90dab3429278"
	payeeHash  = "a9f2a1bded64afbd3318e9c01710e8f463c5a1e7a4717274bbb1733b32b654cc"
	fullHash   = "75063b725c888837ef799dd6d87944c5cabad009c40b162f72741e95fc646abc"
	wideHash   = "dd52226af2e624f8162d27d73c1c19214102a75941de0c099e6637a6864d8d94"
	everyHash  = "c4d970912965ef1708d901bda090cb7706e50f7e62fb418e09182145aa565770"
	year2300   = "5777847e5a56d25f4de03bfec3b84ce36fbfeeea728438ed527b28f19794e488"
	cell5Hash  = "77f008e7e611ffe6d8b496826b812b5181da76c9ccd7a20b36b2cd1435968a38"
	postingID  = "34b41d2e-e7e2-5bd7-8714-afb64f67e02a"
	reversalID = "f43489d1-1d16-59b3-88e5-2b777eaf42da"
)

// ===== Helpers =====

// text returns a hash as it is written above.
func text(hash [32]byte) string {
	return hex.EncodeToString(hash[:])
}

// every returns each ASCII character except zero, 600 times, and then a letter
// with a separate accent. That is 76,203 bytes, so a length cut to 16 bits shows.
// PostgreSQL stores all of it.
func every() string {
	ascii := make([]byte, 0, 127)
	for c := byte(1); c < 128; c++ {
		ascii = append(ascii, c)
	}
	return strings.Repeat(string(ascii), 600) + "e\u0308"
}

// ===== Tests =====

var _ = Describe("Entry", func() {
	var (
		payer ledger.Entry // The first entry of a cell
		payee ledger.Entry // The second one
		full  ledger.Entry // The third one. Each field has its own value, so a swap shows.
	)

	BeforeEach(func() {
		posted := time.Date(2026, time.December, 29, 2, 36, 51, 123456000, time.UTC)
		payer = ledger.Entry{
			Cell: 17, Seq: 1, AccountSeq: 1, TxnID: uuid.MustParse(postingID), AccountID: 217000000000123,
			Amount: ledger.Money{Minor: -5000, Currency: "USD"}, BalanceAfter: 95000,
			Kind: "posting", PostedAt: posted, Epoch: 1,
			Actor: "customer", Channel: "mobile", RequestID: "req-1",
		}

		payee = payer
		payee.PrevHash = payer.Hash()
		payee.Seq, payee.AccountID = 2, 217000000000456
		payee.Amount.Minor, payee.BalanceAfter = 5000, 5000

		full = ledger.Entry{
			PrevHash: payee.Hash(),
			Cell:     17, Seq: 3, AccountSeq: 2, TxnID: uuid.MustParse(reversalID), AccountID: 217000000000456,
			Amount: ledger.Money{Minor: -9223372036854775807, Currency: "JPY"}, BalanceAfter: -9223372036854770807,
			Kind: "reversal", Reverses: uuid.NullUUID{UUID: uuid.MustParse(postingID), Valid: true},
			PostedAt: posted.Add(876543 * time.Microsecond), Epoch: 9,
			Actor: "Zoë Müller 😀", Channel: "branch", RequestID: "req-2", ReasonCode: "duplicate", PolicyVersion: "v7",
		}
	})

	// ===== PHASE 1: Core Operations =====
	Describe("Phase 1: Core Operations", func() {
		It("gives the first entry of a cell its written-out hash", func() {
			Expect(text(payer.Hash())).To(Equal(payerHash))
		})

		It("gives the next entry its written-out hash", func() {
			Expect(text(payee.Hash())).To(Equal(payeeHash))
		})

		It("gives an entry with every field set its written-out hash", func() {
			Expect(text(full.Hash())).To(Equal(fullHash))
		})

		It("gives high numbers, and texts with capitals and spaces, their written-out hash", func() {
			payer.Seq, payer.AccountSeq, payer.Epoch = 1<<40+1, 1<<41+2, 1<<42+3
			payer.Actor, payer.Channel, payer.RequestID = " Ann  Lee ", " Mobile ", " Req-1 "
			payer.ReasonCode, payer.PolicyVersion = " Fee ", " V7 "
			Expect(text(payer.Hash())).To(Equal(wideHash))
		})

		It("gives long texts of all ASCII characters their written-out hash", func() {
			long := every()
			payer.Actor, payer.Channel, payer.RequestID = long, long, long
			payer.ReasonCode, payer.PolicyVersion = long, long
			Expect(text(payer.Hash())).To(Equal(everyHash))
		})

		It("writes a cell below 10 without a leading zero", func() {
			payer.Cell = 5
			Expect(text(payer.Hash())).To(Equal(cell5Hash))
		})

		It("names the kind of a transfer's entries", func() {
			Expect(ledger.KindPosting).To(Equal("posting"))
		})

		DescribeTable("gives another hash after a change of",
			func(change func(*ledger.Entry)) {
				changed := full
				change(&changed)
				Expect(changed.Hash()).NotTo(Equal(full.Hash()))
			},
			Entry("the previous hash", func(e *ledger.Entry) { e.PrevHash[31] ^= 1 }),
			Entry("the cell", func(e *ledger.Entry) { e.Cell++ }),
			Entry("the number in the cell", func(e *ledger.Entry) { e.Seq++ }),
			Entry("the number in the account", func(e *ledger.Entry) { e.AccountSeq++ }),
			Entry("the transaction", func(e *ledger.Entry) { e.TxnID[15] ^= 1 }),
			Entry("the account", func(e *ledger.Entry) { e.AccountID++ }),
			Entry("the amount", func(e *ledger.Entry) { e.Amount.Minor++ }),
			Entry("the currency", func(e *ledger.Entry) { e.Amount.Currency = "USD" }),
			Entry("the balance", func(e *ledger.Entry) { e.BalanceAfter++ }),
			Entry("the kind", func(e *ledger.Entry) { e.Kind = "posting" }),
			Entry("the reversed transaction", func(e *ledger.Entry) { e.Reverses.UUID[15] ^= 1 }),
			Entry("the time, by a microsecond", func(e *ledger.Entry) { e.PostedAt = e.PostedAt.Add(time.Microsecond) }),
			Entry("the epoch", func(e *ledger.Entry) { e.Epoch++ }),
			Entry("the actor", func(e *ledger.Entry) { e.Actor = "x" }),
			Entry("the channel", func(e *ledger.Entry) { e.Channel = "x" }),
			Entry("the request", func(e *ledger.Entry) { e.RequestID = "x" }),
			Entry("the reason", func(e *ledger.Entry) { e.ReasonCode = "x" }),
			Entry("the policy", func(e *ledger.Entry) { e.PolicyVersion = "x" }),
		)
	})

	// ===== PHASE 2: Edge Cases =====
	Describe("Phase 2: Edge Cases", func() {
		It("cuts a finer time to microseconds, and doesn't round it", func() {
			full.PostedAt = full.PostedAt.Add(999 * time.Nanosecond)
			Expect(text(full.Hash())).To(Equal(fullHash))
		})

		It("gives a time that nanoseconds can't count its written-out hash", func() {
			payer.PostedAt = time.Date(2300, time.January, 1, 0, 0, 0, 0, time.UTC) // 64 bits of nanoseconds end in 2262
			Expect(text(payer.Hash())).To(Equal(year2300))
		})

		It("gives the same hash in another time zone", func() {
			full.PostedAt = full.PostedAt.In(time.FixedZone("east", 5*60*60+30*60))
			Expect(text(full.Hash())).To(Equal(fullHash))
		})

		It("keeps neighboring texts apart", func() {
			moved := full
			moved.Channel, moved.RequestID = "branc", "hreq-2"
			Expect(moved.Hash()).NotTo(Equal(full.Hash()))
		})

		It("tells a missing reversal from one of the zero ID", func() {
			none, zero := full, full
			none.Reverses = uuid.NullUUID{}
			zero.Reverses = uuid.NullUUID{Valid: true}
			Expect(none.Hash()).NotTo(Equal(zero.Hash()))
		})

		It("ignores an ID that isn't valid as a reversal", func() {
			none, unused := full, full
			none.Reverses = uuid.NullUUID{}
			unused.Reverses.Valid = false
			Expect(unused.Hash()).To(Equal(none.Hash()))
		})

		It("keeps two ways to write the same letter apart", func() {
			one, two := full, full
			one.Actor, two.Actor = "Zo\u00eb", "Zoe\u0308"
			Expect(one.Hash()).NotTo(Equal(two.Hash()))
		})
	})
})
