package writer

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/aetomala/active-active-ledger/ledger"
)

// ===== Requests =====

// Request asks for one transfer. It is suitable for Submit, once the caller has
// verified who is asking. It is a plain value, and Submit copies the text behind
// Customer, so a request can be used again for another call. Copies are safe for
// concurrent use as long as nobody changes that text during a call.
type Request struct {
	// ===== Who =====
	Tenant   string  // The bank, from the verified token
	Customer *string // The customer, from the verified token. Nil: the bank itself is asking, and can debit only its own accounts.

	// ===== What =====
	Key      uuid.UUID       // The client's idempotency key
	Transfer ledger.Transfer // The accounts and the amount

	// ===== Audit =====
	Actor     string // Who asked for it
	Channel   string // Where the request came in
	RequestID string // The request, for finding it in logs
}

// check returns ErrRequest if a field of r breaks a limit of docs/design/ledger.md
// §5.1. The error names the field and never its value.
func (r Request) check() error {
	// ===== STEP 1: Check the Texts =====
	texts := []struct{ name, value string }{
		{"bank", r.Tenant}, {"actor", r.Actor}, {"channel", r.Channel}, {"request ID", r.RequestID},
	}
	if r.Customer != nil {
		texts = append(texts, struct{ name, value string }{"customer", *r.Customer})
	}
	for _, t := range texts {
		if err := checkText(t.name, t.value); err != nil {
			return fmt.Errorf("%w: %w", ErrRequest, err)
		}
	}

	// ===== STEP 2: Check the Transfer =====
	if r.Key == uuid.Nil {
		return fmt.Errorf("%w: the key is all zeros", ErrRequest)
	}
	if r.Transfer.From == r.Transfer.To {
		return fmt.Errorf("%w: payer and payee are the same", ErrRequest)
	}
	if r.Transfer.Amount.Minor < 1 || r.Transfer.Amount.Minor > maxExact {
		return fmt.Errorf("%w: the amount isn't between 1 and 2^53 - 1", ErrRequest)
	}
	if _, err := ledger.Decimals(r.Transfer.Amount.Currency); err != nil {
		return fmt.Errorf("%w: %w", ErrRequest, ledger.ErrUnknownCurrency)
	}
	return nil
}

// checkText returns an error if value is empty, longer than 255 bytes, not UTF-8,
// or has a zero byte, which PostgreSQL can't store.
func checkText(name, value string) error {
	switch {
	case value == "":
		return errors.New(name + " is empty")
	case len(value) > maxText:
		return errors.New(name + " is longer than 255 bytes")
	case !utf8.ValidString(value):
		return errors.New(name + " isn't UTF-8")
	case strings.ContainsRune(value, 0):
		return errors.New(name + " has a zero byte")
	}
	return nil
}

// ===== Answers =====

const (
	statusPosted   = 201
	statusDeclined = 422
)

// Answer is the final answer to a request. It is suitable for sending to the
// client as it is, except that a posted transfer that is a repeat has the status
// 200 in the API. It is a plain value without shared state, so copies are safe for
// concurrent use.
type Answer struct {
	Status int    // 201: posted. 422: declined, or the key was used with another request.
	Body   string // A JSON object, as docs/design/ledger.md §5.1 defines it
	Repeat bool   // The answer is from an earlier request with the same key
}
