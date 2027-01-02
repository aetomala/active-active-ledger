package writer

import (
	"encoding/json"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/aetomala/active-active-ledger/ledger"
)

// ===== Accounts =====

// account is a row of the table accounts and the open day of its bank, as a batch
// sees them while it decides. It is suitable for one batch. It isn't safe for
// concurrent use.
type account struct {
	// ===== Fixed =====
	id        int64   // Its number
	tenant    string  // Its bank
	customer  *string // Nil for the bank's own accounts
	class     string  // Only clearing matters here: it may go below zero
	currency  string  // Of every entry
	overdraft bool    // It may go below zero
	status    string  // Only open can pay or be paid

	// ===== Bank =====
	openDay time.Time // The day that is open in the books of its bank

	// ===== Changing =====
	balance    int64 // In minor units
	seq        int64 // The number of its last entry
	oldBalance int64 // As it was read
	oldSeq     int64 // As it was read
}

// belongsTo says if r may debit a: the bank and the customer are the same, or
// neither has a customer. A missing account belongs to nobody.
func (a *account) belongsTo(r Request) bool {
	if a == nil || a.tenant != r.Tenant {
		return false
	}
	if a.customer == nil || r.Customer == nil {
		return a.customer == nil && r.Customer == nil
	}
	return *a.customer == *r.Customer
}

// ===== Decisions =====

// The reasons of a decline, in the order in which they are checked. They are
// stored, so their texts never change.
const (
	payerNotFound     = "payer_not_found"
	keyReused         = "key_reused"
	payeeNotFound     = "payee_not_found"
	payerNotOpen      = "payer_not_open"
	payeeNotOpen      = "payee_not_open"
	currencyMismatch  = "currency_mismatch"
	insufficientFunds = "insufficient_funds"
	balanceLimit      = "balance_limit"
)

// refusal returns the first reason against r, or an empty text if it can post. The
// payer has passed belongsTo, and payee can be nil. An account of another bank
// counts as missing, so nobody learns that it exists.
func refusal(r Request, payer, payee *account) string {
	amount := r.Transfer.Amount
	switch {
	case payee == nil || payee.tenant != r.Tenant:
		return payeeNotFound
	case payer.status != "open":
		return payerNotOpen
	case payee.status != "open":
		return payeeNotOpen
	case payer.currency != amount.Currency || payee.currency != amount.Currency:
		return currencyMismatch
	case payer.balance < amount.Minor && !payer.overdraft && payer.class != "clearing": // As balance_floor
		return insufficientFunds
	case payer.balance-amount.Minor < -maxExact || payee.balance+amount.Minor > maxExact:
		return balanceLimit
	}
	return ""
}

// ===== Stored Texts =====

// timeForm is the form of a time in an answer and in an event, in UTC.
const timeForm = "2006-01-02T15:04:05.000000Z"

// kindCommitted is the kind of the event of a posting. It is stored, and it is part
// of the event's ID, so it never changes.
const kindCommitted = "posting.committed"

// times says when a transaction posted, and for which days it counts. It is suitable
// for its answer and its event. It is a plain value, so copies are safe for
// concurrent use.
type times struct {
	posted    time.Time // By the database's clock
	business  time.Time // The day in the bank's books
	effective time.Time // The day from which it counts for the customer
}

// postedBody returns the body of the answer to a transfer that posted at the times
// at. It only has what the table transactions and a repeated request hold, so it
// can be built again when the stored answer is gone.
func postedBody(txnID uuid.UUID, t ledger.Transfer, at times) string {
	return text(struct {
		TransactionID uuid.UUID `json:"transaction_id"`
		From          int64     `json:"from_account"`
		To            int64     `json:"to_account"`
		Amount        int64     `json:"amount_minor"`
		Currency      string    `json:"currency"`
		PostedAt      string    `json:"posted_at"`
		BusinessDate  string    `json:"business_date"`
		EffectiveDate string    `json:"effective_date"`
	}{txnID, t.From, t.To, t.Amount.Minor, t.Amount.Currency, at.posted.UTC().Format(timeForm),
		at.business.Format(time.DateOnly), at.effective.Format(time.DateOnly)})
}

// declinedBody returns the body of the answer to a declined request.
func declinedBody(reason string) string { return `{"error": "` + reason + `"}` }

// eventEntry is an entry in the payload of an event. It is suitable for json. It is
// a plain value, so copies are safe for concurrent use.
type eventEntry struct {
	Seq          int64 `json:"seq"`           // The number of the entry in the cell
	AccountID    int64 `json:"account_id"`    // The account's number
	AccountSeq   int64 `json:"account_seq"`   // The number of the entry in the account
	Amount       int64 `json:"amount_minor"`  // Below zero for the payer
	BalanceAfter int64 `json:"balance_after"` // The account's balance with this entry
}

// eventPayload returns the payload of the event of a transfer. A transfer has no
// code, no reference and nothing that it reverses, so those three are empty texts.
func eventPayload(currency string, at times, entries []eventEntry) string {
	return text(struct {
		Currency        string       `json:"currency"`
		PostedAt        string       `json:"posted_at"`
		BusinessDate    string       `json:"business_date"`
		EffectiveDate   string       `json:"effective_date"`
		EntryKind       string       `json:"entry_kind"`
		TransactionCode string       `json:"transaction_code"`
		ExternalRef     string       `json:"external_ref"`
		Reverses        string       `json:"reverses"`
		Entries         []eventEntry `json:"entries"`
	}{Currency: currency, PostedAt: at.posted.UTC().Format(timeForm), BusinessDate: at.business.Format(time.DateOnly),
		EffectiveDate: at.effective.Format(time.DateOnly), EntryKind: ledger.KindPosting, Entries: entries})
}

// eventID returns the ID of the event of a posting in cell. The other cell of a
// transfer between two cells gives another ID.
func eventID(cell int, txnID uuid.UUID) uuid.UUID {
	return uuid.NewSHA1(txnID, []byte(strconv.Itoa(cell)+":"+kindCommitted))
}

// text returns v as JSON. It is only for values that can't fail: numbers, texts
// and lists of them.
func text(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}
