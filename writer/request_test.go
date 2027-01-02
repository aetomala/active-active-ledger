package writer

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/aetomala/active-active-ledger/internal/observability"
	"github.com/aetomala/active-active-ledger/ledger"
)

// ===== Tests =====

// These tests need no database.
var _ = Describe("Without a database", func() {
	// verified returns a Config that Start accepts, for a server that isn't there.
	verified := func() Config {
		c := DefaultConfig()
		var err error
		c.Connection, err = pgx.ParseConfig("host=127.0.0.1 port=1 user=nobody sslmode=disable")
		Expect(err).NotTo(HaveOccurred())
		c.Connection.TLSConfig = &tls.Config{ServerName: "db.example"}
		return c
	}

	// ===== PHASE 1: Default Configuration =====
	Describe("Phase 1: Default Configuration", func() {
		It("has the limits of the design", func() {
			Expect(designLimits()).To(Equal(limits{
				batch: 50, gather: 5 * time.Millisecond, wait: time.Second, queue: 2000,
				start: 10 * time.Second, statements: 2 * time.Second, commit: time.Second,
				resolve: 10 * time.Second, again: 50 * time.Millisecond, failures: 3,
				pruneRows: 1000, pruneEvery: time.Minute,
			}))
		})

		It("sends the settings of the design", func() {
			Expect(sessionSettings()).To(Equal(map[string]string{
				"role": "ledger_writer", "synchronous_commit": "on", "client_encoding": "UTF8", "search_path": "public", "TimeZone": "UTC",
				"statement_timeout": "500ms", "idle_in_transaction_session_timeout": "2s", "enable_seqscan": "off",
				"lock_timeout": "0", "transaction_timeout": "0", "idle_session_timeout": "0",
			}))
		})

		It("fills the optional fields, and leaves the caller's Config alone", func() {
			given := Config{Cell: 63, Connection: verified().Connection}
			c, err := given.complete()
			Expect(err).NotTo(HaveOccurred())
			Expect(c.Location).To(Equal("A"))
			Expect(c.Logger).To(Equal(observability.NoOpLogger{}))
			Expect(c.Metrics).To(Equal(observability.NoOpMetrics{}))
			Expect(c.Tracer).To(Equal(observability.NoOpTracer{}))
			Expect(c.Connection).NotTo(BeIdenticalTo(given.Connection))
			Expect(given.Location).To(BeEmpty())
			d := DefaultConfig()
			Expect([]any{d.Location, d.Logger, d.Metrics, d.Tracer}).To(Equal([]any{c.Location, c.Logger, c.Metrics, c.Tracer}))
		})
	})

	// ===== PHASE 2: Error Cases =====
	Describe("Phase 2: Error Cases", func() {
		DescribeTable("refuses a Config", func(change func(*Config)) {
			c := verified()
			r := newRecorder(&c)
			dialed := false
			change(&c)
			if c.Connection != nil {
				c.Connection.LookupFunc = func(context.Context, string) ([]string, error) { dialed = true; return nil, errNetwork }
			}
			_, err := Start(context.Background(), c)
			Expect(err).To(MatchError(ErrConfig))
			Expect(dialed).To(BeFalse())
			lines, _, _ := r.all()
			Expect(lines).To(ConsistOf(HavePrefix("ERROR the writer didn't start [")))
		},
			Entry("without a connection", func(c *Config) { c.Connection = nil }),
			Entry("for a cell below 0", func(c *Config) { c.Cell = -1 }),
			Entry("for cell 64", func(c *Config) { c.Cell = 64 }),
			Entry("with two addresses", func(c *Config) { c.Connection.Fallbacks = []*pgconn.FallbackConfig{{Host: "b"}} }),
			Entry("with two addresses for a test", func(c *Config) {
				c.Connection.Fallbacks, c.AllowUnverified = []*pgconn.FallbackConfig{{Host: "b"}}, true
			}),
			Entry("without TLS", func(c *Config) { c.Connection.TLSConfig = nil }),
			Entry("whose TLS doesn't verify the server", func(c *Config) { c.Connection.TLSConfig.InsecureSkipVerify = true }),
			Entry("with a location of 256 bytes", func(c *Config) { c.Location = strings.Repeat("é", 128) }),
			Entry("with a zero byte in the location", func(c *Config) { c.Location = "a\x00" }),
			Entry("with a location that isn't UTF-8", func(c *Config) { c.Location = "a\xff" }),
		)

		DescribeTable("accepts a Config", func(change func(*Config)) {
			c := verified()
			change(&c)
			_, err := c.complete()
			Expect(err).NotTo(HaveOccurred())
		},
			Entry("for cell 0", func(c *Config) { c.Cell = 0 }),
			Entry("for cell 63", func(c *Config) { c.Cell = 63 }),
			Entry("with a location of 255 bytes", func(c *Config) { c.Location = strings.Repeat("é", 127) + "a" }),
			Entry("without TLS, for a test", func(c *Config) { c.Connection.TLSConfig, c.AllowUnverified = nil, true }),
			Entry("with TLS that doesn't verify the server, for a test", func(c *Config) { c.Connection.TLSConfig.InsecureSkipVerify, c.AllowUnverified = true, true }),
		)

		It("returns the context error before it looks at the Config", func() {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_, err := Start(ctx, Config{})
			Expect(err).To(Equal(context.Canceled))
		})

		DescribeTable("refuses a request", func(name string, change func(*Request)) {
			r := transfer(alice, bob, 1)
			change(&r)
			err := r.check()
			Expect(err).To(MatchError(ErrRequest))
			Expect(err).To(MatchError(ContainSubstring(name)))
			Expect(err).NotTo(MatchError(ContainSubstring("secret")))
		},
			Entry("without a bank", "bank is empty", func(r *Request) { r.Tenant = "" }),
			Entry("without an actor", "actor is empty", func(r *Request) { r.Actor = "" }),
			Entry("without a channel", "channel is empty", func(r *Request) { r.Channel = "" }),
			Entry("without a request ID", "request ID is empty", func(r *Request) { r.RequestID = "" }),
			Entry("with an empty customer", "customer is empty", func(r *Request) { r.Customer = new(string) }),
			Entry("with a bank of 256 bytes", "bank is longer than 255 bytes", func(r *Request) { r.Tenant = strings.Repeat("é", 128) }),
			Entry("with an actor of 256 bytes", "actor is longer than 255 bytes", func(r *Request) { r.Actor = strings.Repeat("a", 256) }),
			Entry("with a channel of 256 bytes", "channel is longer than 255 bytes", func(r *Request) { r.Channel = strings.Repeat("a", 256) }),
			Entry("with a request ID of 256 bytes", "request ID is longer than 255 bytes", func(r *Request) { r.RequestID = strings.Repeat("a", 256) }),
			Entry("with a customer of 256 bytes", "customer is longer than 255 bytes", func(r *Request) { c := strings.Repeat("a", 256); r.Customer = &c }),
			Entry("with a zero byte in the bank", "bank has a zero byte", func(r *Request) { r.Tenant = "secret\x00" }),
			Entry("with a zero byte in the actor", "actor has a zero byte", func(r *Request) { r.Actor = "secret\x00" }),
			Entry("with a zero byte in the channel", "channel has a zero byte", func(r *Request) { r.Channel = "\x00secret" }),
			Entry("with a zero byte in the request ID", "request ID has a zero byte", func(r *Request) { r.RequestID = "se\x00secret" }),
			Entry("with a zero byte in the customer", "customer has a zero byte", func(r *Request) { c := "secret\x00"; r.Customer = &c }),
			Entry("with a bank that isn't UTF-8", "bank isn't UTF-8", func(r *Request) { r.Tenant = "secret\xff" }),
			Entry("with an actor that isn't UTF-8", "actor isn't UTF-8", func(r *Request) { r.Actor = "\xc3" }),
			Entry("with a channel that isn't UTF-8", "channel isn't UTF-8", func(r *Request) { r.Channel = "\xed\xa0\x80" }),
			Entry("with a request ID that isn't UTF-8", "request ID isn't UTF-8", func(r *Request) { r.RequestID = "\xff" }),
			Entry("with a customer that isn't UTF-8", "customer isn't UTF-8", func(r *Request) { c := "\xff"; r.Customer = &c }),
			Entry("with a key of zeros", "key is all zeros", func(r *Request) { r.Key = uuid.Nil }),
			Entry("from an account to itself", "the same", func(r *Request) { r.Transfer.To = r.Transfer.From }),
			Entry("for nothing", "amount", func(r *Request) { r.Transfer.Amount.Minor = 0 }),
			Entry("for less than nothing", "amount", func(r *Request) { r.Transfer.Amount.Minor = -1 }),
			Entry("for 2^53", "amount", func(r *Request) { r.Transfer.Amount.Minor = 1 << 53 }),
			Entry("without a currency", "currency", func(r *Request) { r.Transfer.Amount.Currency = "" }),
			Entry("in a currency in small letters", "currency", func(r *Request) { r.Transfer.Amount.Currency = "usd" }),
			Entry("in a currency that isn't in the list", "currency", func(r *Request) { r.Transfer.Amount.Currency = "EUR" }),
		)

		DescribeTable("accepts a request", func(change func(*Request)) {
			r := transfer(alice, bob, 1)
			change(&r)
			Expect(r.check()).To(Succeed())
		},
			Entry("without a customer", func(r *Request) { r.Customer = nil }),
			Entry("with texts of 255 bytes", func(r *Request) {
				long := strings.Repeat("é", 127) + "a"
				r.Tenant, r.Customer, r.Actor, r.Channel, r.RequestID = long, &long, long, long, long
			}),
			Entry("for 2^53 - 1", func(r *Request) { r.Transfer.Amount.Minor = 1<<53 - 1 }),
			Entry("for 1", func(r *Request) { r.Transfer.Amount.Minor = 1 }),
		)

		DescribeTable("declines with the first reason that applies", func(want string, change func(r *Request, payer, payee *account)) {
			r := transfer(alice, bob, 100)
			payer := &account{tenant: "bank-a", class: "customer", currency: "USD", status: "open", balance: 100}
			payee := &account{tenant: "bank-a", class: "customer", currency: "USD", status: "open"}
			change(&r, payer, payee)
			Expect(refusal(r, payer, payee)).To(Equal(want))
		},
			Entry("nothing: the whole balance", "", func(*Request, *account, *account) {}),
			Entry("a payee of another bank", "payee_not_found", func(_ *Request, p, q *account) { q.tenant, p.status = "bank-b", "frozen" }),
			Entry("a frozen payer", "payer_not_open", func(_ *Request, p, q *account) { p.status, q.status = "frozen", "closed" }),
			Entry("a closed payer", "payer_not_open", func(_ *Request, p, _ *account) { p.status = "closed" }),
			Entry("a frozen payee", "payee_not_open", func(_ *Request, p, q *account) { q.status, p.currency = "frozen", "JPY" }),
			Entry("a closed payee", "payee_not_open", func(_ *Request, _, q *account) { q.status = "closed" }),
			Entry("a payer in another currency", "currency_mismatch", func(_ *Request, p, _ *account) { p.currency, p.balance = "JPY", 0 }),
			Entry("a payee in another currency", "currency_mismatch", func(_ *Request, _, q *account) { q.currency = "JPY" }),
			Entry("a request in another currency", "currency_mismatch", func(r *Request, _, _ *account) { r.Transfer.Amount.Currency = "JPY" }),
			Entry("one more than the balance", "insufficient_funds", func(_ *Request, p, q *account) { p.balance, q.balance = 99, maxExact }),
			Entry("a settlement account without the right to go below zero", "insufficient_funds", func(_ *Request, p, _ *account) { p.balance, p.class = 99, "settlement" }),
			Entry("a sub-ledger", "insufficient_funds", func(_ *Request, p, _ *account) { p.balance, p.class = 99, "sub_ledger" }),
			Entry("nothing: an account that may go below zero", "", func(_ *Request, p, _ *account) { p.balance, p.overdraft = 0, true }),
			Entry("nothing: a clearing account", "", func(_ *Request, p, _ *account) { p.balance, p.class = 0, "clearing" }),
			Entry("nothing: a payer down to -(2^53 - 1)", "", func(_ *Request, p, _ *account) { p.balance, p.overdraft = -maxExact+100, true }),
			Entry("a payer below that", "balance_limit", func(_ *Request, p, _ *account) { p.balance, p.overdraft = -maxExact+99, true }),
			Entry("nothing: a payee up to 2^53 - 1", "", func(_ *Request, _, q *account) { q.balance = 1<<53 - 1 - 100 }),
			Entry("a payee above that", "balance_limit", func(_ *Request, _, q *account) { q.balance = 1<<53 - 100 }),
		)

		It("declines when there is no payee", func() {
			payer := &account{tenant: "bank-a", status: "frozen"}
			Expect(refusal(transfer(alice, bob, 1), payer, nil)).To(Equal("payee_not_found"))
		})

		DescribeTable("lets debit", func(accountOf, asking string, bank string, want bool) {
			named := func(s string) *string {
				if s == "" {
					return nil
				}
				return &s
			}
			a := &account{tenant: "bank-a", customer: named(accountOf)}
			Expect(a.belongsTo(Request{Tenant: bank, Customer: named(asking)})).To(Equal(want))
		},
			Entry("the customer", "alice", "alice", "bank-a", true),
			Entry("the bank itself its own account", "", "", "bank-a", true),
			Entry("not another customer", "alice", "bob", "bank-a", false),
			Entry("not a customer whose name is longer", "alice", "alice ", "bank-a", false),
			Entry("not a customer in capitals", "alice", "Alice", "bank-a", false),
			Entry("not the bank an account of a customer", "alice", "", "bank-a", false),
			Entry("not a customer an account of the bank", "", "alice", "bank-a", false),
			Entry("not the customer of another bank", "alice", "alice", "bank-b", false),
			Entry("not another bank", "", "", "bank-b", false),
		)

		DescribeTable("says which errors can go away", func(err error, closed, want bool) {
			Expect(passes(fmt.Errorf("write entries: %w", err), closed)).To(Equal(want))
		},
			Entry("no connection, whatever the code", fmt.Errorf("%w: %w", errConnect, &pgconn.PgError{Code: "28P01"}), true, true),
			Entry("a statement that took too long", &pgconn.PgError{Code: "57014"}, false, true),
			Entry("a transaction that was idle", &pgconn.PgError{Code: "25P03"}, true, true),
			Entry("a full disk", &pgconn.PgError{Code: "53100"}, false, true),
			Entry("a shutdown", &pgconn.PgError{Code: "57P01"}, true, true),
			Entry("a crash", &pgconn.PgError{Code: "57P02"}, true, true),
			Entry("a server that starts", &pgconn.PgError{Code: "57P03"}, true, true),
			Entry("a lost connection", &pgconn.PgError{Code: "08006"}, true, true),
			Entry("a closed connection", errNetwork, true, true),
			Entry("the end of the time", context.DeadlineExceeded, false, true),
			Entry("a duplicate", &pgconn.PgError{Code: "23505"}, false, false),
			Entry("a missing account", &pgconn.PgError{Code: "23503"}, false, false),
			Entry("too little memory", &pgconn.PgError{Code: "53200"}, false, false),
			Entry("an error of the disk", &pgconn.PgError{Code: "58030"}, false, false),
			Entry("damaged data", &pgconn.PgError{Code: "XX001"}, true, false),
			Entry("a deadlock", &pgconn.PgError{Code: "40P01"}, false, false),
			Entry("a missing right", &pgconn.PgError{Code: "42501"}, false, false),
			Entry("a dropped database", &pgconn.PgError{Code: "57P04"}, true, false),
			Entry("any other error on an open connection", errNetwork, false, false),
		)

		DescribeTable("knows balance_floor", func(code, constraint string, want bool) {
			Expect(onFloor(fmt.Errorf("write accounts: %w", &pgconn.PgError{Code: code, ConstraintName: constraint}))).To(Equal(want))
		},
			Entry("by its code and name", "23514", "balance_floor", true),
			Entry("and no other constraint", "23514", "account_number", false),
			Entry("and no other code", "23505", "balance_floor", false),
		)
	})

	// ===== PHASE 3: Edge Cases =====
	Describe("Phase 3: Edge Cases", func() {
		It("keeps the order of the queue, and takes at most what it is asked for", func() {
			q, all := newQueue(3), items(transfer(alice, bob, 1), transfer(alice, bob, 2), transfer(alice, bob, 3), transfer(alice, bob, 4))
			for _, it := range all[:3] {
				Expect(q.put(it)).To(Succeed())
			}
			Expect(q.put(all[3])).To(Equal(ErrUnavailable))
			n, arrived := q.first()
			Expect(n).To(Equal(3))
			Expect(arrived).To(Equal(all[0].arrived))
			Expect(q.leave(all[1])).To(BeTrue())
			Expect(q.leave(all[1])).To(BeFalse())
			Expect(q.put(all[3])).To(Succeed())
			Expect(q.take(2)).To(Equal([]*item{all[0], all[2]}))
			Expect(q.leave(all[0])).To(BeFalse())
			Expect(q.close()).To(Equal([]*item{all[3]}))
			Expect(q.leave(all[3])).To(BeFalse())
			Expect(q.put(all[1])).To(Equal(ErrUnavailable))
			Expect(q.close()).To(BeEmpty())
			n, _ = q.first()
			Expect(n).To(BeZero())
		})

		It("writes the day that a date shows, whatever its time zone, into the answer and the event", func() {
			at := times{posted: time.Date(2027, time.January, 2, 3, 4, 5, 0, time.UTC),
				business:  time.Date(2026, time.November, 27, 23, 30, 0, 0, time.FixedZone("west", -11*60*60)),
				effective: time.Date(2026, time.October, 31, 0, 30, 0, 0, time.FixedZone("east", 14*60*60))}
			const days = `"business_date":"2026-11-27","effective_date":"2026-10-31"`
			Expect(postedBody(uuid.Nil, ledger.Transfer{}, at)).To(ContainSubstring(days))
			Expect(eventPayload("USD", at, nil)).To(ContainSubstring(days))
		})

		It("connects once, and tries again only after a failure", func() {
			results := []error{errNetwork, nil, nil}
			calls := 0
			dial := once(func(context.Context, string, string) (net.Conn, error) { calls++; return nil, results[calls-1] })
			var got []error
			for range 3 {
				_, err := dial(context.Background(), "tcp", "x")
				got = append(got, err)
			}
			Expect(got).To(Equal([]error{errNetwork, nil, errSecondDial}))
			Expect(calls).To(Equal(2))
		})
	})

	// ===== PHASE 4: Concurrency =====
	Describe("Phase 4: Concurrency", func() {
		It("gives each item to one side only", func() {
			// ===== STEP 1: Let Items Be Taken and Leave at Once =====
			const all = 5000
			q := newQueue(all)
			requests := slices.Repeat([]Request{{Transfer: ledger.Transfer{From: alice, To: bob}}}, all)
			waiting := items(requests...)
			for _, it := range waiting {
				Expect(q.put(it)).To(Succeed())
			}
			left := make(chan []*item)
			go func() {
				var gone []*item
				for i := range waiting {
					if it := waiting[all-1-i]; q.leave(it) {
						gone = append(gone, it)
					}
				}
				left <- gone
			}()

			// ===== STEP 2: Compare =====
			var got []*item
			for batch := q.take(7); len(batch) > 0; batch = q.take(7) {
				got = append(got, batch...)
			}
			got = append(got, <-left...)
			Expect(got).To(HaveLen(all))
			times := map[*item]int{}
			for _, it := range got {
				times[it]++
			}
			Expect(times).To(HaveLen(all))
		})
	})
})
