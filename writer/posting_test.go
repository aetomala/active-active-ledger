package writer

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/aetomala/active-active-ledger/internal/testutil"
	"github.com/aetomala/active-active-ledger/ledger"
)

// ===== Statements =====

const (
	balances = "SELECT id || ' ' || balance_minor || ' ' || account_seq FROM accounts ORDER BY id"
	keyCount = "SELECT count(*)::int FROM idempotency"
)

// everything returns the rows of all tables that a posting can change, as text.
func everything(ctx context.Context, c *pgx.Conn) []string {
	GinkgoHelper()
	return testutil.List(ctx, c, `SELECT x::text FROM accounts x UNION ALL SELECT x::text FROM entries x UNION ALL SELECT x::text FROM transactions x
UNION ALL SELECT x::text FROM idempotency x UNION ALL SELECT x::text FROM outbox x UNION ALL SELECT x::text FROM cell_counters x ORDER BY 1`)
}

// ===== Tests =====

var _ = Describe("Submit", func() {
	var (
		ctx    context.Context
		cancel context.CancelFunc
		name   string
		db     *pgx.Conn // As the administrator
	)

	BeforeEach(func() {
		ctx, cancel = context.WithTimeout(context.Background(), waitLimit)
		DeferCleanup(func() { cancel() })
		name = newCell(ctx)
		db = testutil.Connect(ctx, "", name)
	})

	// ===== PHASE 1: Core Operations =====
	Describe("Phase 1: Core Operations", func() {
		It("writes exactly these rows", func() {
			// ===== STEP 1: Post and Decline =====
			w := started(ctx, configOf(name), gathering())
			r, no := transfer(alice, bob, 5000), transfer(alice, bob, 5001)
			r.Key = uuid.MustParse("00000000-0000-4000-8000-000000000001")
			no.Key = uuid.MustParse("00000000-0000-4000-8000-000000000002")
			got := together(ctx, w, r, no)
			Expect(said(got...)).To(Equal([]string{"201", "422 insufficient_funds"}))
			at := testutil.Read[string](ctx, db, `SELECT to_char(posted_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') FROM entries WHERE seq = 1`)
			Expect(testutil.Read[bool](ctx, db, "SELECT bool_and(posted_at BETWEEN now() - interval '10 s' AND now()) FROM entries")).To(BeTrue())

			// ===== STEP 2: Compare With Literals =====
			const txn = "014b62e0-ea89-5bd8-826c-5065922d4305"
			const hash = "20f5a5d6ef2d8958924bc6acae96ec5062682b16271736380d85e042470e9381"
			body := `{"transaction_id":"` + txn + `","from_account":217000000000001,"to_account":217000000000002,"amount_minor":5000,"currency":"USD","posted_at":"` + at + `","business_date":"2026-11-27","effective_date":"2026-11-27"}`
			Expect(got[0].answer.Body).To(Equal(body))
			Expect(got[1].answer.Body).To(Equal(`{"error": "insufficient_funds"}`))
			Expect(testutil.List(ctx, db, `SELECT concat_ws('|', tenant, key, encode(request_hash, 'hex'), coalesce(txn_id::text, 'NULL'), status_code,
				response = '`+body+`', response::text = '{"error": "insufficient_funds"}', created_at = (SELECT posted_at FROM entries WHERE seq = 1)) FROM idempotency ORDER BY key`)).To(HaveExactElements(
				"bank-a|00000000-0000-4000-8000-000000000001|"+hash+"|"+txn+"|201|t|f|t",
				MatchRegexp(`^bank-a\|00000000-0000-4000-8000-000000000002\|[0-9a-f]{64}\|NULL\|422\|f\|t\|t$`)))
			Expect(testutil.List(ctx, db, "SELECT concat_ws('|', txn_id, tenant, kind, amount_minor, currency, encode(request_hash, 'hex'), first_seq, business_date, effective_date) FROM transactions")).To(
				Equal([]string{txn + "|bank-a|posting|5000|USD|" + hash + "|1|2026-11-27|2026-11-27"}))
			Expect(testutil.List(ctx, db, `SELECT concat_ws('|', seq, txn_id, account_id, account_seq, amount_minor, currency, balance_after, kind, coalesce(reverses::text, 'NULL'),
				epoch, actor, channel, request_id, reason_code, policy_version, business_date, effective_date, transaction_code, external_ref) FROM entries ORDER BY seq`)).To(Equal([]string{
				"1|" + txn + "|217000000000001|1|-5000|USD|5000|posting|NULL|1|actor-1|app|request-1|||2026-11-27|2026-11-27||",
				"2|" + txn + "|217000000000002|1|5000|USD|5000|posting|NULL|1|actor-1|app|request-1|||2026-11-27|2026-11-27||",
			}))
			Expect(testutil.List(ctx, db, `SELECT concat_ws('|', outbox_seq, event_id, tenant, tenant_seq, kind, txn_id, epoch, coalesce(published_at::text, 'NULL')) FROM outbox`)).To(
				Equal([]string{"1|f1b19e1a-6faa-5e1d-931c-0b30d1f5aace|bank-a|1|posting.committed|" + txn + "|1|NULL"}))
			Expect(testutil.Read[string](ctx, db, "SELECT payload::text FROM outbox")).To(MatchJSON(`{"currency": "USD", "posted_at": "` + at + `", "business_date": "2026-11-27", "effective_date": "2026-11-27",
				"entry_kind": "posting", "transaction_code": "", "external_ref": "", "reverses": "", "entries": [
				{"seq": 1, "account_id": 217000000000001, "account_seq": 1, "amount_minor": -5000, "balance_after": 5000},
				{"seq": 2, "account_id": 217000000000002, "account_seq": 1, "amount_minor": 5000, "balance_after": 5000}]}`))
			Expect(testutil.List(ctx, db, "SELECT name || ' ' || last FROM cell_counters ORDER BY name")).To(Equal([]string{"outbox_seq 1", "seq 2", "tenant_seq/bank-a 1"}))
			Expect(testutil.List(ctx, db, balances)).To(Equal([]string{"17000000000001 10000 0", "17000000000002 0 0",
				"217000000000001 5000 1", "217000000000002 5000 1", "217000000000003 0 0"}))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		It("counts a transfer for the day that is open in its bank", func() {
			const days = `SELECT concat_ws(' ', e.seq, t.tenant, e.business_date, e.effective_date, t.business_date, t.effective_date,
				o.payload->>'business_date', o.payload->>'effective_date', i.response->>'business_date', i.response->>'effective_date')
				FROM entries e JOIN transactions t USING (txn_id) JOIN outbox o USING (txn_id) JOIN idempotency i USING (txn_id) ORDER BY e.seq`
			in := func(seq int, tenant, day string) string {
				return fmt.Sprint(seq, " ", tenant, strings.Repeat(" "+day, 8))
			}
			w := started(ctx, configOf(name), gathering())
			Expect(said(together(ctx, w, transfer(alice, bob, 5), transfer(carol, dave, 7), transfer(bob, alice, 1))...)).To(Equal([]string{"201", "201", "201"}))
			testutil.Run(ctx, db, "UPDATE banks SET open_date = '2026-11-30' WHERE tenant = 'bank-a'")
			Expect(said(together(ctx, w, transfer(carol, dave, 7), transfer(alice, bob, 5))...)).To(Equal([]string{"201", "201"}))
			Expect(testutil.List(ctx, db, days)).To(Equal([]string{in(1, "bank-a", "2026-11-27"), in(2, "bank-a", "2026-11-27"), in(3, "bank-b", "2026-12-31"),
				in(4, "bank-b", "2026-12-31"), in(5, "bank-a", "2026-11-27"), in(6, "bank-a", "2026-11-27"), in(7, "bank-b", "2026-12-31"),
				in(8, "bank-b", "2026-12-31"), in(9, "bank-a", "2026-11-30"), in(10, "bank-a", "2026-11-30")}))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		It("gives a repeat the same answer and writes nothing", func() {
			// ===== STEP 1: Send Each Request Twice in One Batch =====
			w := started(ctx, configOf(name), gathering())
			yes, no := transfer(alice, bob, 5), transfer(bob, alice, 5000)
			first := together(ctx, w, yes, yes, no, no)
			Expect(said(first...)).To(Equal([]string{"201", "201 again", "422 insufficient_funds", "422 again insufficient_funds"}))
			Expect(first[1].answer.Body).To(MatchJSON(first[0].answer.Body))

			// ===== STEP 2: Send Them Later, When They Would Get Another Answer =====
			testutil.Run(ctx, db, "UPDATE accounts SET status = 'frozen' WHERE id = 217000000000001")
			testutil.Run(ctx, db, "UPDATE accounts SET overdraft_allowed = true WHERE id = 217000000000002")
			before := everything(ctx, db)
			second := together(ctx, w, no, yes)
			Expect(said(second...)).To(Equal([]string{"422 again insufficient_funds", "201 again"}))
			Expect(second[1].answer.Body).To(MatchJSON(first[0].answer.Body))
			Expect(everything(ctx, db)).To(Equal(before))
		})

		It("keeps two banks with the same key apart", func() {
			w := started(ctx, configOf(name), gathering())
			a, b := transfer(alice, bob, 5), transfer(carol, dave, 7)
			b.Key = a.Key
			Expect(said(together(ctx, w, a, b, a, b)...)).To(Equal([]string{"201", "201", "201 again", "201 again"}))
			later := transfer(carol, dave, 9)
			other := transfer(alice, bob, 9)
			other.Key = later.Key
			Expect(said(together(ctx, w, later)...)).To(Equal([]string{"201"}))
			Expect(said(together(ctx, w, other)...)).To(Equal([]string{"201"}))
			Expect(testutil.List(ctx, db, "SELECT tenant || ' ' || amount_minor FROM transactions ORDER BY 1")).To(Equal([]string{"bank-a 5", "bank-a 9", "bank-b 7", "bank-b 9"}))
			Expect(testutil.List(ctx, db, "SELECT outbox_seq || ' ' || tenant || ' ' || tenant_seq FROM outbox ORDER BY 1")).To(Equal([]string{"1 bank-a 1", "2 bank-b 1", "3 bank-b 2", "4 bank-a 2"}))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		It("keeps two banks apart whose names differ only in capitals", func() {
			testutil.Run(ctx, db, "INSERT INTO banks VALUES ('Bank-A', '2026-11-26')")
			testutil.Run(ctx, db, `INSERT INTO accounts (id, tenant, customer, currency, balance_minor) VALUES
				(217000000000031, 'Bank-A', 'alice', 'USD', 100), (217000000000032, 'Bank-A', 'bob', 'USD', 0)`)
			w := started(ctx, configOf(name), gathering())
			in := func(tenant string, from, to int64) Request {
				r := transfer(alice, to, 1)
				r.Tenant, r.Transfer.From = tenant, from
				return r
			}
			small, large := in("bank-a", alice, bob), in("Bank-A", 217000000000031, 217000000000032)
			large.Key = small.Key
			Expect(said(together(ctx, w, small, large, in("Bank-A", alice, bob), in("bank-a", alice, 217000000000032))...)).To(
				Equal([]string{"201", "201", "422 payer_not_found", "422 payee_not_found"}))
			Expect(testutil.List(ctx, db, `SELECT concat_ws(' ', tenant, tenant_seq, payload->>'business_date') FROM outbox ORDER BY outbox_seq`)).To(Equal([]string{"bank-a 1 2026-11-27", "Bank-A 1 2026-11-26"}))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		It("lets an account spend in the same batch what it got, and not more", func() {
			w := started(ctx, configOf(name), gathering())
			Expect(said(together(ctx, w, transfer(bob, alice, 1), transfer(alice, bob, 100), transfer(bob, alice, 60),
				transfer(bob, alice, 41), transfer(bob, alice, 40))...)).To(Equal([]string{"422 insufficient_funds", "201", "201", "422 insufficient_funds", "201"}))
			Expect(testutil.List(ctx, db, balances)[2:4]).To(Equal([]string{"217000000000001 10000 3", "217000000000002 0 3"}))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		It("posts values that no shortcut survives", func() {
			w := started(ctx, configOf(name), gathering())
			ascii := " /"
			for c := range 126 {
				ascii += string(rune(c + 1))
			}
			long := strings.Repeat("é", 63) + "日本e\u0301 / "
			r := transfer(vault, bob, 1<<52+1)
			r.Actor, r.Channel, r.RequestID = ascii+"\x7f ", long, "Ünï'\"\\ \t\n"
			other := transfer(vault, bob, 3)
			Expect(said(together(ctx, w, r, other)...)).To(Equal([]string{"201", "201"}))
			Expect(testutil.List(ctx, db, "SELECT DISTINCT actor FROM entries WHERE seq < 3")).To(Equal([]string{r.Actor}))
			Expect(testutil.List(ctx, db, "SELECT DISTINCT channel || request_id FROM entries WHERE seq < 3")).To(Equal([]string{r.Channel + r.RequestID}))
			Expect(testutil.List(ctx, db, "SELECT payload->'entries'->0->>'balance_after' FROM outbox ORDER BY outbox_seq")).To(
				Equal([]string{"-4503599627370497", "-4503599627370500"}))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		It("goes on after numbers above 2^32", func() {
			// ===== STEP 1: Make the Cell Old =====
			testutil.Run(ctx, db, `UPDATE cell_fence SET epoch = 1::bigint << 40`)
			testutil.Run(ctx, db, `UPDATE accounts SET account_seq = 1::bigint << 41 WHERE id IN (217000000000001, 217000000000002)`)
			testutil.Run(ctx, db, `INSERT INTO transactions (txn_id, tenant, kind, amount_minor, currency, request_hash, first_seq, business_date, effective_date)
				VALUES (gen_random_uuid(), 'bank-a', 'posting', 1, 'USD', sha256(''), 1, '2026-11-26', '2026-11-26')`)
			testutil.Run(ctx, db, `INSERT INTO entries (seq, txn_id, account_id, account_seq, amount_minor, currency, balance_after, kind, epoch, posted_at, actor, channel, request_id, prev_hash, hash,
				business_date, effective_date, transaction_code, external_ref)
				SELECT 1::bigint << 42, txn_id, 217000000000001, 1::bigint << 41, 1, 'USD', 1, 'posting', 1, now(), 'a', 'b', 'c', sha256(''), sha256('x'),
				'2026-11-26', '2026-11-26', '', '' FROM transactions`)
			testutil.Run(ctx, db, `INSERT INTO cell_counters VALUES ('seq', 1::bigint << 42), ('outbox_seq', 1::bigint << 43), ('tenant_seq/bank-a', 1::bigint << 44)`)

			// ===== STEP 2: Post =====
			w := started(ctx, configOf(name), designLimits())
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal("201"))
			Expect(testutil.List(ctx, db, "SELECT concat_ws(' ', seq, account_seq, epoch) FROM entries ORDER BY seq OFFSET 1")).To(Equal([]string{
				"4398046511105 2199023255553 1099511627777", "4398046511106 2199023255553 1099511627777"}))
			Expect(testutil.List(ctx, db, "SELECT concat_ws(' ', outbox_seq, tenant_seq, epoch, payload->'entries'->1->>'seq') FROM outbox")).To(
				Equal([]string{"8796093022209 17592186044417 1099511627777 4398046511106"}))
			Expect(testutil.List(ctx, db, "SELECT first_seq::text FROM transactions ORDER BY first_seq OFFSET 1")).To(Equal([]string{"4398046511105"}))
			Expect(testutil.List(ctx, db, "SELECT name || ' ' || last FROM cell_counters ORDER BY name")).To(
				Equal([]string{"outbox_seq 8796093022209", "seq 4398046511106", "tenant_seq/bank-a 17592186044417"}))
		})
	})

	// ===== PHASE 2: Error Cases =====
	Describe("Phase 2: Error Cases", func() {
		It("declines with each reason, stores it, and posts the good ones next to it", func() {
			// ===== STEP 1: Prepare the Accounts =====
			testutil.Run(ctx, db, `INSERT INTO accounts (id, tenant, customer, class, currency, balance_minor, status, overdraft_allowed) VALUES
				(217000000000011, 'bank-a', 'alice', 'customer', 'USD', 100, 'frozen', false), (217000000000012, 'bank-a', 'x', 'customer', 'USD', 0, 'closed', false),
				(217000000000013, 'bank-a', 'x', 'customer', 'JPY', 0, 'open', false), (217000000000014, 'bank-a', 'x', 'customer', 'USD', 9007199254740990, 'open', false)`)
			w := started(ctx, configOf(name), gathering())
			from := func(account, to, minor int64) Request {
				r := transfer(alice, to, minor)
				r.Transfer.From = account
				return r
			}
			bank := transfer(alice, bob, 1)
			bank.Customer = nil
			stranger := transfer(carol, dave, 1)
			stranger.Transfer.From = alice

			// ===== STEP 2: Send All in One Batch =====
			Expect(said(together(ctx, w, transfer(alice, bob, 1), from(bob, alice, 1), from(vault, bob, 1), from(217000000000099, bob, 1), bank, stranger,
				transfer(alice, 217000000000099, 1), transfer(alice, dave, 1), from(217000000000011, bob, 1), transfer(alice, 217000000000012, 1),
				transfer(alice, 217000000000013, 1), transfer(alice, bob, 10000), transfer(alice, 217000000000014, 2), transfer(alice, 217000000000014, 1))...)).To(Equal([]string{
				"201", "422 payer_not_found", "422 payer_not_found", "422 payer_not_found", "422 payer_not_found", "422 payer_not_found",
				"422 payee_not_found", "422 payee_not_found", "422 payer_not_open", "422 payee_not_open",
				"422 currency_mismatch", "422 insufficient_funds", "422 balance_limit", "201"}))

			// ===== STEP 3: Read What Is Stored =====
			Expect(testutil.List(ctx, db, "SELECT reason || ' ' || count(*) FROM (SELECT response->>'error' AS reason FROM idempotency WHERE status_code = 422 AND txn_id IS NULL) x GROUP BY reason ORDER BY reason")).To(
				Equal([]string{"balance_limit 1", "currency_mismatch 1", "insufficient_funds 1", "payee_not_found 2", "payee_not_open 1", "payer_not_found 5", "payer_not_open 1"}))
			Expect(testutil.List(ctx, db, "SELECT seq::text FROM entries ORDER BY seq")).To(Equal([]string{"1", "2", "3", "4"}))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		DescribeTable("refuses the key with another request, and keeps the first answer", func(change func(*Request)) {
			testutil.Run(ctx, db, "INSERT INTO accounts (id, tenant, customer, currency, balance_minor) VALUES (217000000000021, 'bank-a', 'alice', 'USD', 10000)")
			w := started(ctx, configOf(name), gathering())
			for _, first := range []Request{transfer(alice, bob, 5), transfer(alice, bob, 50000)} {
				other := first
				change(&other)
				Expect(said(together(ctx, w, first, other)...)[1]).To(Equal("422 key_reused"))
				before := everything(ctx, db)
				Expect(said(together(ctx, w, other, first)...)).To(HaveExactElements("422 key_reused", ContainSubstring(" again")))
				Expect(everything(ctx, db)).To(Equal(before))
			}
		},
			Entry("another amount", func(r *Request) { r.Transfer.Amount.Minor++ }),
			Entry("another payee", func(r *Request) { r.Transfer.To = vault }),
			Entry("another currency", func(r *Request) { r.Transfer.Amount.Currency = "JPY" }),
			Entry("another payer", func(r *Request) {
				r.Transfer = ledger.Transfer{From: 217000000000021, To: alice, Amount: r.Transfer.Amount}
			}),
		)

		It("doesn't show a customer's answer to anybody else", func() {
			// ===== STEP 1: Post, and Lose One Key =====
			w := started(ctx, configOf(name), gathering())
			r, old, no := transfer(alice, bob, 5), transfer(alice, bob, 6), transfer(alice, bob, 50000)
			together(ctx, w, r, old, no)
			testutil.Run(ctx, db, "DELETE FROM idempotency WHERE key = '"+old.Key.String()+"'")
			before := everything(ctx, db)

			// ===== STEP 2: Ask as Somebody Else =====
			name := "bob"
			for _, customer := range []*string{&name, nil} {
				for _, q := range []*Request{&r, &old, &no} {
					asked := *q
					asked.Customer = customer
					another := asked // Not even that the key was used
					another.Transfer.Amount.Minor++
					Expect(said(together(ctx, w, asked, another)...)).To(Equal([]string{"422 payer_not_found", "422 payer_not_found"}))
				}
			}
			Expect(everything(ctx, db)).To(Equal(before))
			Expect(said(together(ctx, w, r, old, no)...)).To(Equal([]string{"201 again", "201 again", "422 again insufficient_funds"}))

			// ===== STEP 3: Ask First as Somebody Else =====
			mine := transfer(alice, bob, 7)
			theirs := mine
			theirs.Customer = &name
			Expect(said(together(ctx, w, theirs, theirs)...)).To(Equal([]string{"422 payer_not_found", "422 again payer_not_found"}))
		})

		It("refuses a payer in a bucket that the cell doesn't hold, and stores nothing", func() {
			w := started(ctx, configOf(name), designLimits())
			r := transfer(alice, bob, 1)
			for _, from := range []int64{18000000000001, 1, -5, 4095000000000001, 1<<63 - 1} {
				r.Transfer.From = from
				Expect(one(ctx, w, r)).To(Equal(ErrNotHere.Error()))
			}
			Expect(testutil.Read[int](ctx, db, keyCount)).To(BeZero())
		})

		It("refuses a wrong request, and the good one next to it posts", func() {
			w := started(ctx, configOf(name), designLimits())
			bad := transfer(alice, bob, 1)
			bad.RequestID = "a\x00"
			got := submit(ctx, w, bad, transfer(alice, bob, 1))()
			Expect(got[0].err).To(MatchError(ErrRequest))
			Expect(said(got[1])).To(Equal([]string{"201"}))
			Expect(testutil.Read[int](ctx, db, keyCount)).To(Equal(1))
		})

		It("returns the context error before it queues anything", func() {
			w := started(ctx, configOf(name), designLimits())
			ended, stop := context.WithCancel(ctx)
			stop()
			_, err := w.Submit(ended, Request{})
			Expect(err).To(Equal(context.Canceled))
		})
	})

	// ===== PHASE 3: Edge Cases =====
	Describe("Phase 3: Edge Cases", func() {
		It("answers a posted transfer whose key is gone, and writes nothing", func() {
			// ===== STEP 1: Post, and Lose the Keys =====
			w := started(ctx, configOf(name), gathering())
			r := transfer(alice, bob, 1<<33)
			testutil.Run(ctx, db, "UPDATE accounts SET balance_minor = 1::bigint << 34 WHERE id = 217000000000001")
			first := together(ctx, w, r)
			Expect(said(first...)).To(Equal([]string{"201"}))
			testutil.Run(ctx, db, "DELETE FROM idempotency")
			// Its own two days count, which are different here, and not the day that is open now.
			testutil.Run(ctx, db, "UPDATE transactions SET business_date = '2026-11-26', effective_date = '2026-10-31'")
			testutil.Run(ctx, db, "UPDATE banks SET open_date = '2026-11-30'")
			days := strings.NewReplacer(`"business_date":"2026-11-27"`, `"business_date":"2026-11-26"`, `"effective_date":"2026-11-27"`, `"effective_date":"2026-10-31"`)
			before := everything(ctx, db)

			// ===== STEP 2: Try Again =====
			other := r
			other.Transfer.Amount.Minor++
			again := together(ctx, w, r, other, r)
			Expect(said(again...)).To(Equal([]string{"201 again", "422 key_reused", "201 again"}))
			Expect(again[0].answer.Body).To(MatchJSON(days.Replace(first[0].answer.Body)))
			Expect(everything(ctx, db)).To(Equal(before))

			// ===== STEP 3: Try Again Behind a New Request =====
			Expect(said(together(ctx, w, transfer(alice, bob, 1), r)...)).To(Equal([]string{"201", "201 again"}))
		})

		It("gives each late retry of a batch the days of its own transaction", func() {
			// ===== STEP 1: Post on Three Days, and Lose the Keys =====
			w := started(ctx, configOf(name), gathering())
			requests := []Request{transfer(alice, bob, 1), transfer(alice, bob, 2), transfer(carol, dave, 3)}
			first := together(ctx, w, requests[0])
			testutil.Run(ctx, db, "UPDATE banks SET open_date = '2026-11-30' WHERE tenant = 'bank-a'")
			first = append(first, together(ctx, w, requests[1:]...)...)
			testutil.Run(ctx, db, "DELETE FROM idempotency")

			// ===== STEP 2: Try Again in Three Orders =====
			for _, order := range [][]int{{0, 1, 2}, {2, 1, 0}, {1, 0, 2}} {
				again := together(ctx, w, requests[order[0]], requests[order[1]], requests[order[2]])
				Expect(said(again...)).To(Equal([]string{"201 again", "201 again", "201 again"}))
				for i, n := range order {
					Expect(again[i].answer.Body).To(MatchJSON(first[n].answer.Body))
					Expect(again[i].answer.Body).To(ContainSubstring(`"business_date":"` + []string{"2026-11-27", "2026-11-30", "2026-12-31"}[n] + `"`))
				}
			}
		})

		DescribeTable("writes a day with ten characters", func(day string) {
			testutil.Run(ctx, db, "UPDATE banks SET open_date = '"+day+"'")
			w := started(ctx, configOf(name), gathering())
			got := together(ctx, w, transfer(alice, bob, 5))
			Expect(got[0].answer.Body).To(HaveSuffix(`,"business_date":"` + day + `","effective_date":"` + day + `"}`))
			Expect(testutil.List(ctx, db, "SELECT payload->>'business_date' || ' ' || (payload->>'effective_date') FROM outbox")).To(Equal([]string{day + " " + day}))
			Expect(testutil.List(ctx, db, "SELECT DISTINCT to_char(business_date, 'YYYY-MM-DD') || to_char(effective_date, ' YYYY-MM-DD') FROM entries")).To(Equal([]string{day + " " + day}))
			Expect(problems(ctx, db)).To(BeEmpty())
		},
			Entry("for the first day that a bank can have", "0001-01-01"),
			Entry("for the last one", "9999-12-31"),
			Entry("for a leap day", "2028-02-29"),
		)

		It("decides a declined transfer again when its key is gone", func() {
			w := started(ctx, configOf(name), gathering())
			r := transfer(bob, alice, 5)
			Expect(said(together(ctx, w, r)...)).To(Equal([]string{"422 insufficient_funds"}))
			testutil.Run(ctx, db, "DELETE FROM idempotency")
			Expect(said(together(ctx, w, transfer(alice, bob, 5), r)...)).To(Equal([]string{"201", "201"}))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		It("isn't changed by a customer's name that changes after the call", func() {
			w := started(ctx, configOf(name), gathering())
			customer := "alice"
			r := transfer(alice, bob, 5)
			r.Customer = &customer
			short, stop := context.WithTimeout(ctx, 20*time.Millisecond)
			defer stop()
			asked := submit(short, w, r)
			Eventually(ctx, func() bool {
				w.queue.mu.Lock()
				defer w.queue.mu.Unlock()
				return w.queue.waiting.Len() == 1 && w.queue.waiting.Front().Value.(*item).Customer != &customer
			}, time.Second, time.Millisecond).Should(BeTrue())
			Expect(asked()[0].err).To(Equal(context.DeadlineExceeded))
		})
	})

	// ===== PHASE 4: Concurrency =====
	Describe("Phase 4: Concurrency", func() {
		It("keeps every rule with many callers, repeats and new owners", func() {
			// ===== STEP 1: Prepare =====
			const callers, calls, owners = 16, 25, 5
			var current atomic.Pointer[Writer]
			current.Store(started(ctx, configOf(name), designLimits()))
			failures := make(chan string, callers)

			// ===== STEP 2: Send, and Try Again Until There Is an Answer =====
			for caller := range callers {
				go func() {
					random := rand.New(rand.NewPCG(uint64(caller), 1))
					people := []int64{alice, bob, vault}
					for range calls {
						from := random.IntN(3)
						r := transfer(people[from], people[(from+1+random.IntN(2))%3], 1+random.Int64N(3000))
						first, answers := "", 0
						for answers < 2 {
							a, err := current.Load().Submit(ctx, r)
							if err != nil {
								if ctx.Err() != nil {
									failures <- err.Error()
									return
								}
								time.Sleep(time.Millisecond)
								continue
							}
							var fields map[string]any // Their order can differ
							_ = json.Unmarshal([]byte(a.Body), &fields)
							id := fmt.Sprint(fields)
							if answers++; answers == 2 && id != first {
								failures <- "another answer: " + a.Body
								return
							}
							first = id
						}
					}
					failures <- ""
				}()
			}

			// ===== STEP 3: Take Over =====
			for range owners {
				time.Sleep(50 * time.Millisecond)
				current.Store(started(ctx, configOf(name), designLimits()))
			}
			for range callers {
				Expect(<-failures).To(BeEmpty())
			}

			// ===== STEP 4: Compare =====
			Expect(problems(ctx, db)).To(BeEmpty())
			Expect(testutil.Read[int](ctx, db, keyCount)).To(Equal(callers * calls))
			Expect(testutil.List(ctx, db, fence)).To(Equal([]string{fmt.Sprint("17 ", owners+1)}))
			Expect(testutil.Read[int64](ctx, db, "SELECT sum(balance_minor)::bigint FROM accounts WHERE tenant = 'bank-a'")).To(Equal(int64(10000)))
		})
	})
})
