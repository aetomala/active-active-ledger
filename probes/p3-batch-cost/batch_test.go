// Package p3 asks: what does a writer batch cost, with the fence, the counter
// rows and the hash chain, when a commit waits for a standby? The design
// expects a batch commit p99 of at most 20 ms, a posting p99 of about 50 ms at
// the skewed peak, and ~1,000 postings/s at p99 (ledger.md §5.3).
package p3

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/aetomala/active-active-ledger/ledger"
	"github.com/aetomala/active-active-ledger/probes/pgtest"
)

const accounts = 2_000_000 // 780K customers with 2 or 3 accounts each

// A test schema: the design doesn't fix one yet. It has every table a batch
// touches and the indexes that the design's rules need.
const schema = `
CREATE TABLE cell_fence (cell_id TEXT PRIMARY KEY, epoch BIGINT NOT NULL, mode TEXT NOT NULL, fenced_until TIMESTAMPTZ);
INSERT INTO cell_fence VALUES ('17', 42, 'serving');
CREATE TABLE cell_counters (cell_id TEXT, tenant TEXT, last_seq BIGINT NOT NULL, outbox_seq BIGINT NOT NULL, PRIMARY KEY (cell_id, tenant));
INSERT INTO cell_counters VALUES ('17', '', 0, 0), ('17', 'bank-x', 0, 0);
CREATE TABLE accounts (
  id BIGINT PRIMARY KEY, balance_minor BIGINT NOT NULL, account_seq BIGINT NOT NULL DEFAULT 0,
  overdraft_allowed BOOLEAN NOT NULL DEFAULT false, forced_below_minor BIGINT NOT NULL DEFAULT 0,
  CHECK (balance_minor >= -forced_below_minor OR overdraft_allowed)) WITH (fillfactor = 80);
CREATE TABLE idempotency (key UUID PRIMARY KEY, request_hash BYTEA NOT NULL, txn_id UUID, response JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE transfers (txn_id UUID PRIMARY KEY, payer BIGINT NOT NULL, payee BIGINT NOT NULL, amount_minor BIGINT NOT NULL, state TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE entries (
  seq BIGINT PRIMARY KEY, txn_id UUID NOT NULL, account_id BIGINT NOT NULL, account_seq BIGINT NOT NULL,
  amount_minor BIGINT NOT NULL, balance_after BIGINT NOT NULL, kind TEXT NOT NULL, epoch BIGINT NOT NULL,
  posted_at TIMESTAMPTZ NOT NULL, actor TEXT NOT NULL, channel TEXT NOT NULL, request_id TEXT NOT NULL,
  prev_hash BYTEA NOT NULL, hash BYTEA NOT NULL);
CREATE UNIQUE INDEX ON entries (account_id, account_seq);
CREATE TABLE outbox (outbox_seq BIGINT PRIMARY KEY, event_id UUID NOT NULL, tenant TEXT NOT NULL, tenant_seq BIGINT NOT NULL, kind TEXT NOT NULL, payload JSONB NOT NULL, published_at TIMESTAMPTZ);
CREATE TABLE outbox_index (outbox_seq BIGINT PRIMARY KEY, tenant TEXT NOT NULL, tenant_seq BIGINT NOT NULL, kind TEXT NOT NULL, txn_id UUID NOT NULL, account_id BIGINT NOT NULL);
CREATE UNIQUE INDEX ON outbox_index (tenant, tenant_seq);`

// writer keeps in memory what the design's writer keeps: the last numbers it
// assigned and the head of the chain.
type writer struct {
	c           *pgx.Conn
	seq, outbox int64
	head        [32]byte
}

type posting struct {
	key, payer, payee, amount int64
	arrived                   time.Time
}

func uid(n int64) (u [16]byte) { // spread like a hash, so index inserts land everywhere
	r := rand.New(rand.NewPCG(uint64(n), 7))
	binary.BigEndian.PutUint64(u[:8], r.Uint64())
	binary.BigEndian.PutUint64(u[8:], uint64(n))
	return u
}

type cost struct{ statements, commit time.Duration }

// post commits one batch the way ledger.md §5.3 describes: read everything at once,
// decide in memory, write everything with array inserts.
func (w *writer) post(ctx context.Context, items []posting) (cost, error) {
	start := time.Now()
	tx, err := w.c.Begin(ctx)
	if err != nil {
		return cost{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var epoch int64
	var mode, xid string
	var fenced bool
	var pid int32
	if err := tx.QueryRow(ctx, `SELECT epoch, mode, coalesce(fenced_until > clock_timestamp(), false), pg_current_xact_id()::text, pg_backend_pid()
		FROM cell_fence WHERE cell_id = '17' FOR SHARE`).Scan(&epoch, &mode, &fenced, &xid, &pid); err != nil {
		return cost{}, err
	}
	if epoch != 42 || mode != "serving" || fenced {
		return cost{}, fmt.Errorf("fenced at epoch %d", epoch)
	}
	n := len(items)
	keys, ids := make([][16]byte, n), make([]int64, 0, 2*n)
	for i, p := range items {
		keys[i] = uid(p.key)
		ids = append(ids, p.payer, p.payee)
	}
	rows, err := tx.Query(ctx, "SELECT key FROM idempotency WHERE key = ANY($1)", keys)
	if err != nil {
		return cost{}, err
	}
	known, err := pgx.CollectRows(rows, pgx.RowTo[[16]byte])
	if err != nil || len(known) > 0 {
		return cost{}, fmt.Errorf("%d known keys: %w", len(known), err)
	}
	type account struct{ balance, seq int64 }
	state := make(map[int64]*account, 2*n)
	rows, err = tx.Query(ctx, "SELECT id, balance_minor, account_seq FROM accounts WHERE id = ANY($1)", ids)
	if err != nil {
		return cost{}, err
	}
	var id, bal, aseq int64
	if _, err := pgx.ForEachRow(rows, []any{&id, &bal, &aseq}, func() error {
		state[id] = &account{bal, aseq}
		return nil
	}); err != nil {
		return cost{}, err
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	seq, outbox, head := w.seq, w.outbox, w.head
	m := 2 * n
	var (
		payers, payees, amounts      = make([]int64, n), make([]int64, n), make([]int64, n)
		oseqs                        = make([]int64, n)
		hashes, prevs                = make([][]byte, m), make([][]byte, m)
		eseq, eacc, easeq, eamt, eba = make([]int64, m), make([]int64, m), make([]int64, m), make([]int64, m), make([]int64, m)
		etxn                         = make([][16]byte, m)
	)
	for i, p := range items {
		payers[i], payees[i], amounts[i] = p.payer, p.payee, p.amount
		outbox++
		oseqs[i] = outbox
		for j, leg := range [2]struct{ acc, amt int64 }{{p.payer, -p.amount}, {p.payee, p.amount}} {
			a, k := state[leg.acc], 2*i+j
			a.balance += leg.amt
			a.seq++
			seq++
			e := ledger.Entry{CellID: "17", Seq: uint64(seq), AccountSeq: uint64(a.seq), TxnID: fmt.Sprintf("%x", keys[i]),
				AccountID: fmt.Sprint(leg.acc), Amount: ledger.Money{Minor: leg.amt, Currency: "USD"}, Kind: "posting",
				PostedAt: now, Epoch: 42, Actor: "customer", Channel: "mobile", RequestID: fmt.Sprintf("%x", keys[i]), PrevHash: head}
			prev := head
			head = e.Hash()
			h := head
			eseq[k], eacc[k], easeq[k], eamt[k], eba[k] = seq, leg.acc, a.seq, leg.amt, a.balance
			etxn[k], prevs[k], hashes[k] = keys[i], prev[:], h[:]
		}
	}
	uids := make([]int64, 0, len(state))
	ubal, useq := make([]int64, 0, len(state)), make([]int64, 0, len(state))
	for id, a := range state {
		uids, ubal, useq = append(uids, id), append(ubal, a.balance), append(useq, a.seq)
	}
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO idempotency (key, request_hash, txn_id, response)
		  SELECT k, decode(md5(k::text), 'hex'), k, '{"status":"completed"}' FROM unnest($1::uuid[]) k`, []any{keys}},
		{`INSERT INTO transfers (txn_id, payer, payee, amount_minor, state)
		  SELECT *, 'POSTED' FROM unnest($1::uuid[], $2::bigint[], $3::bigint[], $4::bigint[])`, []any{keys, payers, payees, amounts}},
		{`INSERT INTO entries SELECT s, t, a, q, m, b, 'posting', 42, $9, 'customer', 'mobile', t::text, p, h
		  FROM unnest($1::bigint[], $2::uuid[], $3::bigint[], $4::bigint[], $5::bigint[], $6::bigint[], $7::bytea[], $8::bytea[])
		  AS x(s, t, a, q, m, b, p, h)`, []any{eseq, etxn, eacc, easeq, eamt, eba, prevs, hashes, now}},
		{`UPDATE accounts SET balance_minor = b, account_seq = s FROM unnest($1::bigint[], $2::bigint[], $3::bigint[]) x(i, b, s)
		  WHERE accounts.id = x.i`, []any{uids, ubal, useq}},
		{`INSERT INTO outbox SELECT s, k, 'bank-x', s, 'posting.committed', jsonb_build_object('txn_id', k, 'payer', p, 'payee', q, 'amount_minor', m), NULL
		  FROM unnest($1::bigint[], $2::uuid[], $3::bigint[], $4::bigint[], $5::bigint[]) x(s, k, p, q, m)`, []any{oseqs, keys, payers, payees, amounts}},
		{`INSERT INTO outbox_index SELECT s, 'bank-x', s, 'posting.committed', k, p
		  FROM unnest($1::bigint[], $2::uuid[], $3::bigint[]) x(s, k, p)`, []any{oseqs, keys, payers}},
		{`UPDATE cell_counters SET last_seq = $1, outbox_seq = $2 WHERE cell_id = '17'`, []any{seq, outbox}},
	} {
		if _, err := tx.Exec(ctx, q.sql, q.args...); err != nil {
			return cost{}, fmt.Errorf("%.30s: %w", q.sql, err)
		}
	}
	done := time.Now()
	if err := tx.Commit(ctx); err != nil {
		return cost{}, err
	}
	w.seq, w.outbox, w.head = seq, outbox, head
	return cost{done.Sub(start), time.Since(done)}, nil
}

func pct(d []time.Duration, p float64) time.Duration {
	s := slices.Clone(d)
	slices.Sort(s)
	return s[min(len(s)-1, int(float64(len(s))*p))].Round(10 * time.Microsecond)
}

func random(key int64) posting {
	payer := rand.Int64N(accounts)
	return posting{key: key, payer: payer, payee: (payer + 1 + rand.Int64N(accounts-1)) % accounts, amount: 1 + rand.Int64N(5000), arrived: time.Now()}
}

func TestBatchCost(t *testing.T) {
	ctx := context.Background()
	s := pgtest.Primary(t, "shared_buffers = 1GB", "max_wal_size = 8GB", "checkpoint_timeout = 5min")
	admin := s.Conn(t)
	if _, err := admin.Exec(ctx, schema); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "INSERT INTO accounts SELECT i, 1000000000 FROM generate_series(0, $1) i", accounts-1); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "VACUUM ANALYZE"); err != nil {
		t.Fatal(err)
	}
	// Two standbys, each behind a link with a 1.5 ms round trip.
	const oneWay = 750 * time.Microsecond
	for _, name := range []string{"b", "c"} {
		s.Standby(t, name, pgtest.NewProxy(t, s.Port, oneWay).Port)
	}
	s.Quorum(t, "b", "c")

	w := &writer{c: s.Conn(t)}
	var key int64
	run := func(name string, size, count int) {
		var st, co, all []time.Duration
		start := time.Now()
		for range count {
			items := make([]posting, size)
			for i := range items {
				key++
				items[i] = random(key)
			}
			c, err := w.post(ctx, items)
			if err != nil {
				t.Fatal(err)
			}
			st, co, all = append(st, c.statements), append(co, c.commit), append(all, c.statements+c.commit)
		}
		sustained := float64(size*count) / time.Since(start).Seconds()
		t.Logf("RESULT %-22s %d batches | statements p50 %v p99 %v | commit p50 %v p99 %v | whole p50 %v p99 %v | %.0f/s at p50, %.0f/s at p99, %.0f/s sustained",
			name, count, pct(st, .5), pct(st, .99), pct(co, .5), pct(co, .99), pct(all, .5), pct(all, .99),
			float64(size)/pct(all, .5).Seconds(), float64(size)/pct(all, .99).Seconds(), sustained)
	}
	run("warm-up", 50, 300)
	run("batches of 50", 50, 6000)
	run("one posting each", 1, 2000)

	// Arrivals at random moments, gathered for 5 ms or 50 items.
	arrivals := func(rate float64, length time.Duration) {
		in := make(chan posting, 100_000)
		go func() {
			defer close(in)
			for next, end := time.Now(), time.Now().Add(length); next.Before(end); {
				next = next.Add(time.Duration(rand.ExpFloat64() / rate * float64(time.Second)))
				time.Sleep(time.Until(next))
				key++
				p := random(key)
				p.arrived = next // a late sleep mustn't hide waiting
				in <- p
			}
		}()
		var lat []time.Duration
		batches := 0
		for p, ok := <-in; ok; p, ok = <-in {
			items, timer := []posting{p}, time.After(5*time.Millisecond)
		gather:
			for len(items) < 50 {
				select {
				case q, ok := <-in:
					if !ok {
						break gather
					}
					items = append(items, q)
				case <-timer:
					break gather
				}
			}
			if _, err := w.post(ctx, items); err != nil {
				t.Fatal(err)
			}
			batches++
			for _, q := range items {
				lat = append(lat, time.Since(q.arrived))
			}
		}
		t.Logf("RESULT arrivals at %.0f/s     %d postings in %d batches | arrival to commit p50 %v p99 %v max %v",
			rate, len(lat), batches, pct(lat, .5), pct(lat, .99), pct(lat, 1))
	}
	arrivals(78, time.Minute)
	arrivals(235, time.Minute)
	arrivals(1000, time.Minute)

	// The rows agree with the writer's memory, and the chain has no gap.
	var n, last, sum, wrong int64
	if err := admin.QueryRow(ctx, `SELECT count(*), max(seq), sum(amount_minor)::bigint,
		(SELECT count(*) FROM (SELECT prev_hash, lag(hash) OVER (ORDER BY seq) p FROM entries) x WHERE p IS NOT NULL AND p <> prev_hash)
		FROM entries`).Scan(&n, &last, &sum, &wrong); err != nil {
		t.Fatal(err)
	}
	if n != last || last != w.seq || sum != 0 || wrong != 0 {
		t.Fatalf("%d entries, last seq %d (writer %d), sum %d, %d broken links", n, last, w.seq, sum, wrong)
	}
	t.Logf("%d entries, gap-free, chain intact, sum 0", n)
}
