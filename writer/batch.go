package writer

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/aetomala/active-active-ledger/ledger"
)

// ===== Names =====

// The names in cell_counters. A bank's own numbers are under tenantSeq and its
// name.
const (
	counterSeq    = "seq"
	counterOutbox = "outbox_seq"
	tenantSeq     = "tenant_seq/"
)

// ===== Batch =====

// batch is one transaction of the writer, from its first statement to what it will
// leave in memory. It is suitable for one try: after an error a new one starts from
// the writer's state again, which a batch never changes. It isn't safe for
// concurrent use.
type batch struct {
	// ===== Cell =====
	cell  int       // Its number
	epoch int64     // The epoch of the fence, and so the writer's own
	xid   uint64    // The transaction, for the log
	pid   uint32    // The session, for the log
	now   time.Time // The time of the transaction, by the database's clock

	// ===== What Was Read =====
	keys     map[clientKey]stored  // The answers that exist, also those of this batch
	posted   map[uuid.UUID]earlier // Transactions whose key row is gone
	accounts map[int64]*account    // By number. A missing account isn't in it.
	before   map[string]int64      // The writer's counters. Never changed here.

	// ===== What It Decided =====
	answers []Answer          // One for each item, in their order
	fresh   []bool            // The item posted in this batch
	head    [sha256.Size]byte // The hash of the last entry
	names   []string          // The counters that it raised, in the order of their first use
	after   map[string]int64  // Their new values
	changed []*account        // The accounts that it changed, in the order of their first use

	// ===== Rows =====
	keyRows    keyRows    // For idempotency
	txnRows    txnRows    // For transactions
	entryRows  entryRows  // For entries
	outboxRows outboxRows // For outbox
}

// clientKey finds a stored answer. It is suitable as the key of a map: two banks
// can send the same key. It is a plain value, so copies are safe for concurrent
// use.
type clientKey struct {
	tenant string    // The bank
	key    uuid.UUID // The client's idempotency key
}

// stored is an answer that exists for a key. It is suitable for answering a repeat.
// It is a plain value, so copies are safe for concurrent use.
type stored struct {
	hash   [sha256.Size]byte // Of the request that got the answer
	answer Answer            // As a repeat gets it
}

// earlier is a transaction that a late retry finds. It is suitable for building
// its answer again. It is a plain value, so copies are safe for concurrent use.
type earlier struct {
	hash [sha256.Size]byte // Of the request that posted
	at   times             // When it posted, and its days
}

// keyRows are the new rows of idempotency, one list for each column. It is suitable
// for one insert with unnest. It isn't safe for concurrent use.
type keyRows struct {
	tenants  []string     // tenant
	keys     []uuid.UUID  // key
	hashes   [][]byte     // request_hash
	txnIDs   []*uuid.UUID // txn_id. Nil for a decline.
	statuses []int16      // status_code
	bodies   []string     // response
}

// txnRows are the new rows of transactions, one list for each column. It is
// suitable for one insert with unnest. It isn't safe for concurrent use.
type txnRows struct {
	ids        []uuid.UUID // txn_id
	tenants    []string    // tenant
	amounts    []int64     // amount_minor
	currencies []string    // currency
	hashes     [][]byte    // request_hash
	firstSeqs  []int64     // first_seq
	businesses []time.Time // business_date
	effectives []time.Time // effective_date
}

// entryRows are the new rows of entries, one list for each column. It is suitable
// for one insert with unnest. It isn't safe for concurrent use.
type entryRows struct {
	seqs        []int64     // seq
	txnIDs      []uuid.UUID // txn_id
	accounts    []int64     // account_id
	accountSeqs []int64     // account_seq
	amounts     []int64     // amount_minor
	currencies  []string    // currency
	balances    []int64     // balance_after
	actors      []string    // actor
	channels    []string    // channel
	requestIDs  []string    // request_id
	prevHashes  [][]byte    // prev_hash
	hashes      [][]byte    // hash
	businesses  []time.Time // business_date
	effectives  []time.Time // effective_date
}

// outboxRows are the new rows of outbox, one list for each column. It is suitable
// for one insert with unnest. It isn't safe for concurrent use.
type outboxRows struct {
	seqs       []int64     // outbox_seq
	eventIDs   []uuid.UUID // event_id
	tenants    []string    // tenant
	tenantSeqs []int64     // tenant_seq
	txnIDs     []uuid.UUID // txn_id
	payloads   []string    // payload
}

// ===== Read =====

// newBatch reads the fence in tx, as the first statement. Returns ErrFenced if the
// epoch isn't the writer's own or the fence is gone, and the wrapped error if the
// query fails.
func newBatch(ctx context.Context, tx pgx.Tx, cell int, state raised) (*batch, error) {
	b := &batch{cell: cell, before: state.counters, head: state.head, after: map[string]int64{},
		keys: map[clientKey]stored{}, posted: map[uuid.UUID]earlier{}, accounts: map[int64]*account{}}
	err := tx.QueryRow(ctx, `SELECT epoch, pg_current_xact_id(), pg_backend_pid(), now()
FROM cell_fence WHERE cell_id = $1 FOR SHARE`, strconv.Itoa(cell)).Scan(&b.epoch, &b.xid, &b.pid, &b.now)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%w: the fence is gone", ErrFenced)
	}
	if err != nil {
		return nil, fmt.Errorf("read the fence: %w", err)
	}
	if b.epoch != state.epoch {
		return nil, fmt.Errorf("%w: %d, and this writer has %d", ErrFenced, b.epoch, state.epoch)
	}
	return b, nil
}

// read reads everything that the decisions about items need. Returns the wrapped
// error if a query fails.
func (b *batch) read(ctx context.Context, tx pgx.Tx, items []*item) error {
	// ===== STEP 1: Read the Keys =====
	var tenants []string
	var keys []uuid.UUID
	var numbers []int64
	for _, it := range items {
		tenants, keys = append(tenants, it.Tenant), append(keys, it.Key)
		numbers = append(numbers, it.Transfer.From, it.Transfer.To)
	}
	var k clientKey
	var hash []byte
	var status int
	var body string
	rows, _ := tx.Query(ctx, `SELECT i.tenant, i.key, i.request_hash, i.status_code, i.response::text
FROM idempotency i JOIN (SELECT DISTINCT * FROM unnest($1::text[], $2::uuid[]) AS q (tenant, key)) q USING (tenant, key)`,
		tenants, keys) // An error comes out of ForEachRow
	if _, err := pgx.ForEachRow(rows, []any{&k.tenant, &k.key, &hash, &status, &body}, func() error {
		b.keys[k] = stored{[sha256.Size]byte(hash), Answer{Status: status, Body: body, Repeat: true}}
		return nil
	}); err != nil {
		return fmt.Errorf("read the keys: %w", err)
	}

	// ===== STEP 2: Look for Transactions Without a Key =====
	var ids []uuid.UUID
	for _, it := range items {
		if _, ok := b.keys[clientKey{it.Tenant, it.Key}]; !ok {
			ids = append(ids, it.txnID)
		}
	}
	var id uuid.UUID
	var at times
	rows, _ = tx.Query(ctx, `SELECT txn_id, request_hash, created_at, business_date, effective_date
FROM transactions WHERE txn_id = ANY($1)`, ids)
	if _, err := pgx.ForEachRow(rows, []any{&id, &hash, &at.posted, &at.business, &at.effective}, func() error {
		b.posted[id] = earlier{[sha256.Size]byte(hash), at}
		return nil
	}); err != nil {
		return fmt.Errorf("read the transactions: %w", err)
	}

	// ===== STEP 3: Read the Accounts, and the Open Day of Each Bank =====
	// No account is lost in the join: each one has a bank (account_bank).
	rows, _ = tx.Query(ctx, `SELECT id, tenant, customer, class, currency, overdraft_allowed, status, balance_minor, account_seq, open_date
FROM accounts JOIN banks USING (tenant) WHERE id = ANY($1)`, numbers)
	accounts, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*account, error) {
		var a account
		err := row.Scan(&a.id, &a.tenant, &a.customer, &a.class, &a.currency, &a.overdraft, &a.status, &a.balance, &a.seq, &a.openDay)
		a.oldBalance, a.oldSeq = a.balance, a.seq
		return &a, err
	})
	if err != nil {
		return fmt.Errorf("read the accounts: %w", err)
	}
	for _, a := range accounts {
		b.accounts[a.id] = a
	}
	return nil
}

// ===== Decide =====

// decide decides each item in order, and collects the rows. With floor, an item
// that would post is declined with insufficient_funds, because the database has
// refused it with balance_floor.
func (b *batch) decide(items []*item, floor bool) {
	for _, it := range items {
		// ===== STEP 1: Check Who Is Asking =====
		// Before a stored answer is given out, because the key says nothing about
		// the customer.
		key := clientKey{it.Tenant, it.Key}
		known, hasRow := b.keys[key]
		late, hasPosted := b.posted[it.txnID]
		payer := b.accounts[it.Transfer.From]
		if !payer.belongsTo(it.Request) {
			if hasRow || hasPosted { // The first request keeps its answer
				body := declinedBody(payerNotFound)
				b.answer(Answer{Status: statusDeclined, Body: body, Repeat: hasRow && known.hash == it.hash && known.answer.Body == body})
			} else {
				b.decline(it, payerNotFound)
			}
			continue
		}

		// ===== STEP 2: Answer a Repeat =====
		if hasRow || hasPosted {
			answer := known.answer
			if !hasRow {
				known.hash = late.hash
				answer = Answer{Status: statusPosted, Body: postedBody(it.txnID, it.Transfer, late.at), Repeat: true}
			}
			if known.hash != it.hash {
				answer = Answer{Status: statusDeclined, Body: declinedBody(keyReused)}
			}
			b.answer(answer)
			continue
		}

		// ===== STEP 3: Decide =====
		payee := b.accounts[it.Transfer.To]
		reason := refusal(it.Request, payer, payee)
		if reason == "" && floor {
			reason = insufficientFunds
		}
		if reason != "" {
			b.decline(it, reason)
			continue
		}
		b.post(it, payer, payee)
	}
}

// answer adds the answer to the next item. Nothing is stored for it.
func (b *batch) answer(a Answer) {
	b.answers = append(b.answers, a)
	b.fresh = append(b.fresh, false)
}

// decline adds the answer to it, and the row that stores it.
func (b *batch) decline(it *item, reason string) {
	a := Answer{Status: statusDeclined, Body: declinedBody(reason)}
	b.store(it, nil, a)
	b.answer(a)
}

// store adds the key row of it, so that a repeat later in the batch finds it too.
func (b *batch) store(it *item, txnID *uuid.UUID, a Answer) {
	r := &b.keyRows
	r.tenants, r.keys, r.hashes = append(r.tenants, it.Tenant), append(r.keys, it.Key), append(r.hashes, it.hash[:])
	r.txnIDs, r.statuses, r.bodies = append(r.txnIDs, txnID), append(r.statuses, int16(a.Status)), append(r.bodies, a.Body)
	b.keys[clientKey{it.Tenant, it.Key}] = stored{it.hash, Answer{Status: a.Status, Body: a.Body, Repeat: true}}
}

// post moves the money of it in memory, and adds its rows: the payer's entry, then
// the payee's.
func (b *batch) post(it *item, payer, payee *account) {
	// ===== STEP 1: Add the Entries =====
	// A customer's transfer counts from the day on which it is booked.
	at := times{posted: b.now, business: payer.openDay, effective: payer.openDay}
	amount := it.Transfer.Amount.Minor
	entries := []eventEntry{b.entry(it, payer, -amount, at), b.entry(it, payee, amount, at)}

	// ===== STEP 2: Add the Transaction =====
	t := &b.txnRows
	t.ids, t.tenants, t.amounts = append(t.ids, it.txnID), append(t.tenants, it.Tenant), append(t.amounts, amount)
	t.currencies, t.hashes, t.firstSeqs = append(t.currencies, payer.currency), append(t.hashes, it.hash[:]), append(t.firstSeqs, entries[0].Seq)
	t.businesses, t.effectives = append(t.businesses, at.business), append(t.effectives, at.effective)

	// ===== STEP 3: Add the Event =====
	o := &b.outboxRows
	o.seqs, o.eventIDs = append(o.seqs, b.next(counterOutbox)), append(o.eventIDs, eventID(b.cell, it.txnID))
	o.tenants, o.tenantSeqs = append(o.tenants, it.Tenant), append(o.tenantSeqs, b.next(tenantSeq+it.Tenant))
	o.txnIDs, o.payloads = append(o.txnIDs, it.txnID), append(o.payloads, eventPayload(payer.currency, at, entries))

	// ===== STEP 4: Add the Answer =====
	a := Answer{Status: statusPosted, Body: postedBody(it.txnID, it.Transfer, at)}
	b.store(it, &it.txnID, a)
	b.answer(a)
	b.fresh[len(b.fresh)-1] = true
}

// entry changes the balance of a by minor, and adds the entry for it, with the times
// at, to the chain.
func (b *batch) entry(it *item, a *account, minor int64, at times) eventEntry {
	// ===== STEP 1: Change the Account =====
	if a.seq == a.oldSeq {
		b.changed = append(b.changed, a)
	}
	a.balance += minor
	a.seq++

	// ===== STEP 2: Compute the Hash =====
	e := ledger.Entry{
		PrevHash: b.head, Cell: b.cell, Seq: b.next(counterSeq), AccountSeq: a.seq, TxnID: it.txnID, AccountID: a.id,
		Amount: ledger.Money{Minor: minor, Currency: a.currency}, BalanceAfter: a.balance, Kind: ledger.KindPosting,
		PostedAt: at.posted, Epoch: b.epoch, BusinessDate: at.business, EffectiveDate: at.effective,
		Actor: it.Actor, Channel: it.Channel, RequestID: it.RequestID,
	}
	b.head = e.Hash()

	// ===== STEP 3: Add the Row =====
	prev, hash := e.PrevHash, b.head // Copies, because the row keeps a slice of each
	r := &b.entryRows
	r.seqs, r.txnIDs, r.accounts = append(r.seqs, e.Seq), append(r.txnIDs, e.TxnID), append(r.accounts, a.id)
	r.accountSeqs, r.amounts, r.currencies = append(r.accountSeqs, a.seq), append(r.amounts, minor), append(r.currencies, a.currency)
	r.balances, r.actors, r.channels = append(r.balances, a.balance), append(r.actors, it.Actor), append(r.channels, it.Channel)
	r.requestIDs, r.prevHashes, r.hashes = append(r.requestIDs, it.RequestID), append(r.prevHashes, prev[:]), append(r.hashes, hash[:])
	r.businesses, r.effectives = append(r.businesses, at.business), append(r.effectives, at.effective)
	return eventEntry{Seq: e.Seq, AccountID: a.id, AccountSeq: a.seq, Amount: minor, BalanceAfter: a.balance}
}

// next raises the counter name and returns its new value. A counter that doesn't
// exist yet starts at 1.
func (b *batch) next(name string) int64 {
	if _, ok := b.after[name]; !ok {
		b.names, b.after[name] = append(b.names, name), b.before[name]
	}
	b.after[name]++
	return b.after[name]
}

// ===== Write =====

// write inserts the rows, one statement for each table, and changes the accounts
// and the counters if they are as they were read. Returns ErrRefused if a statement
// wrote another number of rows than it should, and the wrapped error if one fails.
func (b *batch) write(ctx context.Context, tx pgx.Tx) error {
	// ===== STEP 1: Collect the Changes =====
	var ids, balances, seqs, oldBalances, oldSeqs, counters, oldCounters []int64
	for _, a := range b.changed {
		ids, balances, seqs = append(ids, a.id), append(balances, a.balance), append(seqs, a.seq)
		oldBalances, oldSeqs = append(oldBalances, a.oldBalance), append(oldSeqs, a.oldSeq)
	}
	for _, n := range b.names {
		counters, oldCounters = append(counters, b.after[n]), append(oldCounters, b.before[n])
	}

	// ===== STEP 2: Write Each Table =====
	k, t, e, o := b.keyRows, b.txnRows, b.entryRows, b.outboxRows
	for _, s := range []struct {
		table string
		rows  int
		sql   string
		args  []any
	}{
		{"idempotency", len(k.keys), `INSERT INTO idempotency (tenant, key, request_hash, txn_id, status_code, response)
SELECT * FROM unnest($1::text[], $2::uuid[], $3::bytea[], $4::uuid[], $5::smallint[], $6::jsonb[])`,
			[]any{k.tenants, k.keys, k.hashes, k.txnIDs, k.statuses, k.bodies}},
		{"transactions", len(t.ids), `INSERT INTO transactions (txn_id, tenant, amount_minor, currency, request_hash, first_seq,
  business_date, effective_date, kind)
SELECT *, $9::text FROM unnest($1::uuid[], $2::text[], $3::bigint[], $4::text[], $5::bytea[], $6::bigint[], $7::date[], $8::date[])`,
			[]any{t.ids, t.tenants, t.amounts, t.currencies, t.hashes, t.firstSeqs, t.businesses, t.effectives, ledger.KindPosting}},
		{"entries", len(e.seqs), `INSERT INTO entries (seq, txn_id, account_id, account_seq, amount_minor, currency, balance_after,
  actor, channel, request_id, prev_hash, hash, business_date, effective_date,
  kind, epoch, posted_at, transaction_code, external_ref)
SELECT *, $15::text, $16::bigint, $17::timestamptz, '', '' FROM unnest($1::bigint[], $2::uuid[], $3::bigint[], $4::bigint[],
  $5::bigint[], $6::text[], $7::bigint[], $8::text[], $9::text[], $10::text[], $11::bytea[], $12::bytea[],
  $13::date[], $14::date[])`,
			[]any{e.seqs, e.txnIDs, e.accounts, e.accountSeqs, e.amounts, e.currencies, e.balances,
				e.actors, e.channels, e.requestIDs, e.prevHashes, e.hashes, e.businesses, e.effectives, ledger.KindPosting, b.epoch, b.now}},
		{"accounts", len(ids), `UPDATE accounts a SET balance_minor = x.balance, account_seq = x.seq
FROM unnest($1::bigint[], $2::bigint[], $3::bigint[], $4::bigint[], $5::bigint[]) AS x (id, balance, seq, old_balance, old_seq)
WHERE a.id = x.id AND a.balance_minor = x.old_balance AND a.account_seq = x.old_seq`,
			[]any{ids, balances, seqs, oldBalances, oldSeqs}},
		{"outbox", len(o.seqs), `INSERT INTO outbox (outbox_seq, event_id, tenant, tenant_seq, txn_id, payload, kind, epoch)
SELECT *, $7::text, $8::bigint FROM unnest($1::bigint[], $2::uuid[], $3::text[], $4::bigint[], $5::uuid[], $6::jsonb[])`,
			[]any{o.seqs, o.eventIDs, o.tenants, o.tenantSeqs, o.txnIDs, o.payloads, kindCommitted, b.epoch}},
		{"cell_counters", len(b.names), `INSERT INTO cell_counters AS c (name, last)
SELECT name, last FROM unnest($1::text[], $2::bigint[]) AS x (name, last)
ON CONFLICT (name) DO UPDATE SET last = EXCLUDED.last
WHERE c.last = (SELECT old FROM unnest($1::text[], $3::bigint[]) AS y (name, old) WHERE y.name = c.name)`,
			[]any{b.names, counters, oldCounters}},
	} {
		if s.rows == 0 {
			continue
		}
		tag, err := tx.Exec(ctx, s.sql, s.args...)
		if err != nil {
			return fmt.Errorf("write %s: %w", s.table, err)
		}
		if tag.RowsAffected() != int64(s.rows) {
			return fmt.Errorf("%w: %d of %d rows in %s", ErrRefused, tag.RowsAffected(), s.rows, s.table)
		}
	}
	return nil
}
