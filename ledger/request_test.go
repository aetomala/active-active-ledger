package ledger_test

import (
	"github.com/google/uuid"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/aetomala/active-active-ledger/ledger"
)

// ===== Written-out Values =====

// requestKey is the client's key in the specs. The other values were computed
// outside this package, by a Python program. A change to one of them means that
// a late retry no longer finds its transaction, or gets a refusal.
const (
	requestKey   = "7d9f1c52-3b0e-4c7a-9a51-0e6f2b8c4d11"
	bankYID      = "f5b80eff-d4b4-5e5b-beb7-e7a1254287c7"
	spacedID     = "824038e1-618a-55f1-be23-3b371f2e140b"
	slashedID    = "df01b0a6-d64c-5989-8071-5c660536b1f0"
	everyID      = "0c7751ec-654c-5514-8057-e304af936a07"
	highHash     = "7f8090460ba327db5a93fec24ba000b8bc9ed6cca4bfa1c2407387cbba6b4455"
	transferHash = "94e28028f773d48270aafc5ac8d8dc24cbe541e89ee31b8599027701082fc0f6"
)

// ===== Tests =====

var _ = Describe("Request", func() {
	var (
		key      uuid.UUID       // The client's key
		transfer ledger.Transfer // 50.00 dollars
	)

	BeforeEach(func() {
		key = uuid.MustParse(requestKey)
		transfer = ledger.Transfer{From: 217000000000123, To: 217000000000456, Amount: ledger.Money{Minor: 5000, Currency: "USD"}}
	})

	// ===== PHASE 1: Core Operations =====
	Describe("Phase 1: Core Operations", func() {
		It("gives a transaction its written-out ID", func() {
			Expect(ledger.TxnID("bank-x", 217000000000123, key).String()).To(Equal(postingID))
		})

		It("gives the same payer and key of another bank another ID", func() {
			Expect(ledger.TxnID("bank-y", 217000000000123, key).String()).To(Equal(bankYID))
		})

		It("takes a bank's name as it is, with capitals, spaces and a slash", func() {
			Expect(ledger.TxnID(" Bank/X ", 217000000000123, key).String()).To(Equal(spacedID))
		})

		It("keeps a slash at both ends of a bank's name", func() {
			Expect(ledger.TxnID("/bank-x/", 217000000000123, key).String()).To(Equal(slashedID))
		})

		It("takes a long bank's name of all ASCII characters as it is", func() {
			Expect(ledger.TxnID(every(), 217000000000123, key).String()).To(Equal(everyID))
		})

		It("gives another payer or another key another ID", func() {
			first := ledger.TxnID("bank-x", 217000000000123, key)
			Expect(ledger.TxnID("bank-x", 217000000000124, key)).NotTo(Equal(first))
			key[15] ^= 1
			Expect(ledger.TxnID("bank-x", 217000000000123, key)).NotTo(Equal(first))
		})

		It("gives a transfer its written-out hash", func() {
			Expect(text(transfer.Hash())).To(Equal(transferHash))
		})

		It("gives a transfer of a high amount its written-out hash", func() {
			transfer.Amount = ledger.Money{Minor: 1<<40 + 1, Currency: "BHD"}
			Expect(text(transfer.Hash())).To(Equal(highHash))
		})

		It("names the request type of a transfer", func() {
			Expect(ledger.TypeTransfer).To(Equal("transfer"))
		})

		DescribeTable("gives another hash after a change of",
			func(change func(*ledger.Transfer)) {
				changed := transfer
				change(&changed)
				Expect(changed.Hash()).NotTo(Equal(transfer.Hash()))
			},
			Entry("the payer", func(t *ledger.Transfer) { t.From++ }),
			Entry("the payee", func(t *ledger.Transfer) { t.To++ }),
			Entry("the direction", func(t *ledger.Transfer) { t.From, t.To = t.To, t.From }),
			Entry("the amount", func(t *ledger.Transfer) { t.Amount.Minor++ }),
			Entry("the currency", func(t *ledger.Transfer) { t.Amount.Currency = "BHD" }),
		)
	})
})
