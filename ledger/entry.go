package ledger

import (
	"crypto/sha256"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// KindPosting is the kind of every entry and every transaction that a transfer
// makes. It is stored and hashed, so its text never changes.
const KindPosting = "posting"

// Entry is one side of a posting: a row of the table entries, with the number of
// the cell that it belongs to. It is suitable for computing the hash of a new
// row, and for checking the hash of a stored one. An entry is never changed or
// deleted once it is stored — a correction is a new entry. It is a plain value
// without shared state, so copies are safe for concurrent use.
type Entry struct {
	// ===== Chain =====
	PrevHash [sha256.Size]byte // The hash of the entry before it. Zeros for the first entry of a cell.

	// ===== Identity =====
	Cell       int       // The cell's number, 0 to 63
	Seq        int64     // Its number in the cell, without gaps
	AccountSeq int64     // Its number in the account
	TxnID      uuid.UUID // The transaction, as TxnID returns it
	AccountID  int64     // The account that the money leaves or reaches

	// ===== Money =====
	Amount       Money // Below zero for a debit, above zero for a credit
	BalanceAfter int64 // The account's balance after this entry, in the same currency

	// ===== Meaning =====
	Kind     string        // KindPosting
	Reverses uuid.NullUUID // The transaction that this one reverses. Not valid: none.

	// ===== Origin =====
	PostedAt time.Time // When the writer posted it. Hash cuts it to microseconds.
	Epoch    int64     // The epoch of the writer that posted it

	// ===== Days =====
	// Hash takes the day that each value shows, in the value's own time zone. A
	// time of day doesn't matter.
	BusinessDate  time.Time // The day in the bank's books
	EffectiveDate time.Time // The day from which it counts for the customer

	// ===== Audit =====
	Actor         string // Who asked for it
	Channel       string // Where the request came in
	RequestID     string // The request, for finding it in logs
	ReasonCode    string // Why. Empty if nobody gave a reason.
	PolicyVersion string // The rules that allowed it. Empty if none applied.

	// ===== References =====
	TransactionCode string // What it was, from the bank's own list. Empty if nobody gave one.
	ExternalRef     string // Finds the item outside the bank. Empty if nobody gave one.
}

// Hash returns the SHA-256 of all fields of e, PrevHash included, in the order
// and encoding of docs/design/ledger.md §5.6. The format never changes, because
// stored hashes must stay valid. PostedAt is cut to microseconds, not rounded,
// and its time zone doesn't matter. The row has to be stored with the same cut
// time, or its hash can't be computed again. Hash doesn't check the values: it
// also hashes an entry that the database would refuse.
func (e Entry) Hash() [sha256.Size]byte {
	// ===== STEP 1: Write the Missing Reversal as an Empty Text =====
	reverses := ""
	if e.Reverses.Valid {
		reverses = e.Reverses.UUID.String()
	}

	// ===== STEP 2: Encode the Fields in Their Fixed Order =====
	b := encoder(e.PrevHash[:])
	b.text(strconv.Itoa(e.Cell))
	b.integer(e.Seq)
	b.integer(e.AccountSeq)
	b.text(e.TxnID.String())
	b.text(strconv.FormatInt(e.AccountID, 10))
	b.integer(e.Amount.Minor)
	b.text(e.Amount.Currency)
	b.integer(e.BalanceAfter)
	b.text(e.Kind)
	b.text(reverses)
	b.integer(e.PostedAt.UnixMicro())
	b.text(e.BusinessDate.Format(time.DateOnly))
	b.text(e.EffectiveDate.Format(time.DateOnly))
	b.integer(e.Epoch)
	b.text(e.Actor)
	b.text(e.Channel)
	b.text(e.RequestID)
	b.text(e.ReasonCode)
	b.text(e.PolicyVersion)
	b.text(e.TransactionCode)
	b.text(e.ExternalRef)

	// ===== STEP 3: Hash =====
	return sha256.Sum256(b)
}
