package ledger

import (
	"crypto/sha256"
	"strconv"

	"github.com/google/uuid"
)

// TypeTransfer is the request type of a transfer. It is the first text in the
// request hash, so it never changes.
const TypeTransfer = "transfer"

// TxnID returns the ID of the transaction that a request makes: a UUIDv5 of the
// bank, the payer's account and the client's key, as docs/design/ledger.md §5.2
// defines it. The same three values always give the same ID, so a retry finds
// the first transaction. For a request that moves no money, payer is the account
// that it is about. The formula never changes. A bank's name must not change
// either, because another tenant gives another ID.
func TxnID(tenant string, payer int64, key uuid.UUID) uuid.UUID {
	account := strconv.FormatInt(payer, 10)
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(tenant+"/"+account+"/"+key.String()))
}

// Transfer is a parsed request to move money from one account to another. It is
// suitable for noticing that a key came back with another request, by its hash.
// It is a plain value without shared state, so copies are safe for concurrent
// use.
type Transfer struct {
	From   int64 // The payer's account
	To     int64 // The payee's account
	Amount Money // What the payee gets, above zero
}

// Hash returns the request hash: the SHA-256 of TypeTransfer and the fields of
// t, as docs/design/ledger.md §5.2 defines it. The format never changes, because
// a late retry is compared with a stored hash. Hash doesn't check the values.
func (t Transfer) Hash() [sha256.Size]byte {
	var b encoder
	b.text(TypeTransfer)
	b.text(strconv.FormatInt(t.From, 10))
	b.text(strconv.FormatInt(t.To, 10))
	b.integer(t.Amount.Minor)
	b.text(t.Amount.Currency)
	return sha256.Sum256(b)
}
