package ledger

import (
	"crypto/sha256"
	"encoding/binary"
	"time"
)

// Entry is one side of a double-entry posting. Corrections are new reversing
// entries; nothing is ever updated or deleted.
type Entry struct {
	CellID     string
	Seq        uint64 // per-cell, gap-free, assigned by the single writer
	AccountSeq uint64 // per-account order (§5.2)
	TxnID      string // deterministic from the idempotency key (#15)
	AccountID  string
	Amount     Money  // signed: debit < 0, credit > 0
	Kind       string // posting, reversal, sweep, migration, cutoff (a zero-amount statement marker, with no parent transaction)
	Reverses   string // TxnID of the original for a reversal, else empty
	PostedAt   time.Time
	Epoch      uint64 // fencing token of the owner that wrote it

	// Who and why (§5.5). Hashed too, so the audit fields can't change
	// without breaking the chain.
	Actor, Channel, RequestID, ReasonCode, PolicyVersion string

	PrevHash [32]byte
}

// Hash chains an entry to its predecessor and covers every field of the row.
// Fields are length-prefixed so no two different entries encode to the same
// bytes. Each provider's replica recomputes this independently; equal heads at
// a checkpoint prove equal history.
func (e Entry) Hash() [32]byte {
	h := sha256.New()
	h.Write(e.PrevHash[:])
	var n [8]byte
	put := func(s string) {
		binary.BigEndian.PutUint64(n[:], uint64(len(s)))
		h.Write(n[:])
		h.Write([]byte(s))
	}
	putU := func(v uint64) {
		binary.BigEndian.PutUint64(n[:], v)
		h.Write(n[:])
	}
	put(e.CellID)
	putU(e.Seq)
	putU(e.AccountSeq)
	put(e.TxnID)
	put(e.AccountID)
	putU(uint64(e.Amount.Minor))
	put(e.Amount.Currency)
	put(e.Kind)
	put(e.Reverses)
	putU(uint64(e.PostedAt.UTC().UnixMicro()))
	putU(e.Epoch)
	for _, f := range []string{e.Actor, e.Channel, e.RequestID, e.ReasonCode, e.PolicyVersion} {
		put(f)
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}
