package schema

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// ===== Values =====

const (
	hash = "decode(repeat('ab', 32), 'hex')"
	id1  = "'00000000-0000-0000-0000-000000000001'" // A transaction and a key that exist
	id2  = "'00000000-0000-0000-0000-000000000002'" // Free
)

// ===== Rows =====

// cellRows are the rows of a cell without a bank. The tables have been the same since
// the first schema.
const cellRows = `
INSERT INTO cell_fence VALUES ('17', 1);
INSERT INTO cell_owners (epoch, location) VALUES (1, 'A');
INSERT INTO cell_counters VALUES ('seq', 1);
INSERT INTO cell_buckets VALUES (0, 0), (217, 2), (4113, 1);`

// oldRows are an account, a posting with one entry, and its key, in the form of the
// first two schemas. They go after cellRows.
const oldRows = `
INSERT INTO accounts (id, tenant, customer, currency) VALUES (217000000000001, 'bank-x', 'c1', 'USD');
INSERT INTO transactions VALUES (` + id1 + `, 'bank-x', 'posting', 5, 'USD', ` + hash + `, 1);
INSERT INTO entries VALUES (1, ` + id1 + `, 217000000000001, 1, 5, 'USD', 5, 'posting', NULL, 1, now(), 'a', 'c', 'r', '', '', ` + hash + `, ` + hash + `);
INSERT INTO idempotency VALUES ('bank-x', ` + id1 + `, ` + hash + `, ` + id1 + `, 201, '{}');`

// base is one valid cell — bucket 217, a bank, two customers' accounts, a clearing
// account in the cell's own bucket, and one posting.
const base = cellRows + `
INSERT INTO banks VALUES ('bank-x', '2027-01-29');
INSERT INTO accounts (id, tenant, customer, currency) VALUES
  (217000000000001, 'bank-x', 'c1', 'USD'), (217000000000002, 'bank-x', 'c2', 'USD');
INSERT INTO accounts (id, tenant, class, currency) VALUES (4113000000000001, 'bank-x', 'clearing', 'USD');
INSERT INTO account_changes VALUES (217000000000001, 1, 'open', false, 1, now(), 'a', 'c', 'r');
INSERT INTO transactions (txn_id, tenant, kind, amount_minor, currency, request_hash, first_seq, business_date, effective_date)
  VALUES (` + id1 + `, 'bank-x', 'posting', 5, 'USD', ` + hash + `, 1, '2027-01-29', '2027-01-29');
INSERT INTO entries VALUES (1, ` + id1 + `, 217000000000001, 1, 5, 'USD', 5, 'posting', NULL, 1, now(), 'a', 'c', 'r', '', '', ` + hash + `, ` + hash + `,
  '2027-01-29', '2027-01-29', '', '');
INSERT INTO idempotency VALUES ('bank-x', ` + id1 + `, ` + hash + `, ` + id1 + `, 201, '{}');
INSERT INTO outbox VALUES (1, ` + id1 + `, 'bank-x', 1, 'posted', ` + id1 + `, '{}', 1);`

// valid has a row for each table that the database accepts next to base. The
// table cell_fence isn't here, because it can't have a second row.
var valid = map[string]map[string]string{
	"cell_owners":   {"epoch": "2", "location": "'A'"},
	"cell_counters": {"name": "'outbox_seq'", "last": "1"},
	"cell_buckets":  {"bucket": "5"},
	"banks":         {"tenant": "'bank-z'", "open_date": "'2027-01-29'"},
	"accounts":      {"id": "217000000000009", "tenant": "'bank-x'", "customer": "'c9'", "currency": "'USD'"},
	"account_changes": {"account_id": "217000000000001", "change_no": "2", "status": "'open'", "overdraft_allowed": "false",
		"epoch": "1", "changed_at": "now()", "actor": "'a'", "channel": "'c'", "request_id": "'r'"},
	"idempotency": {"tenant": "'bank-x'", "key": id2, "request_hash": hash, "status_code": "422", "response": "'{}'"},
	"transactions": {"txn_id": id2, "tenant": "'bank-x'", "kind": "'posting'", "amount_minor": "1", "currency": "'USD'",
		"request_hash": hash, "first_seq": "2", "business_date": "'2027-01-29'", "effective_date": "'2027-01-29'"},
	"entries": {"seq": "2", "txn_id": id1, "account_id": "217000000000001", "account_seq": "2", "amount_minor": "-5",
		"currency": "'USD'", "balance_after": "0", "kind": "'posting'", "epoch": "1", "posted_at": "now()", "actor": "'a'",
		"channel": "'c'", "request_id": "'r'", "prev_hash": hash, "hash": hash, "business_date": "'2027-01-29'",
		"effective_date": "'2027-01-29'", "transaction_code": "''", "external_ref": "''"},
	"outbox": {"outbox_seq": "2", "event_id": id2, "tenant": "'bank-x'", "tenant_seq": "2", "kind": "'posted'", "txn_id": id1,
		"payload": "'{}'", "epoch": "1"},
	"schema_migrations": {"version": "4", "name": "'0004_more'", "sha256": hash},
}

// row returns an INSERT of the valid row of table. In changes, each column name
// is followed by its new value.
func row(table string, changes ...string) string {
	values := maps.Clone(valid[table])
	for i := 0; i < len(changes); i += 2 {
		values[changes[i]] = changes[i+1]
	}
	columns := slices.Sorted(maps.Keys(values))
	list := make([]string, len(columns))
	for i, c := range columns {
		list[i] = values[c]
	}
	return "INSERT INTO " + table + " (" + strings.Join(columns, ", ") + ") VALUES (" + strings.Join(list, ", ") + ")"
}

// account returns an UPDATE of the first customer's account.
func account(set string) string { return "UPDATE accounts SET " + set + " WHERE id = 217000000000001" }

// columns has every column of every table: name, type, NOT NULL, default.
var columns = map[string][]string{
	"cell_fence": {
		"cell_id text NOT NULL",
		"epoch bigint NOT NULL",
	},
	"cell_owners": {
		"epoch bigint NOT NULL",
		"location text NOT NULL",
		"raised_at timestamp with time zone NOT NULL DEFAULT now()",
	},
	"cell_counters": {
		"name text NOT NULL",
		"last bigint NOT NULL",
	},
	"cell_buckets": {
		"bucket integer NOT NULL",
		"last_account bigint NOT NULL DEFAULT 0",
	},
	"banks": {
		"tenant text NOT NULL",
		"open_date date NOT NULL",
	},
	"accounts": {
		"id bigint NOT NULL",
		"bucket integer NOT NULL GENERATED ((id / '1000000000000'::bigint))::integer",
		"tenant text NOT NULL",
		"customer text",
		"class text NOT NULL DEFAULT 'customer'::text",
		"currency character(3) NOT NULL",
		"balance_minor bigint NOT NULL DEFAULT 0",
		"account_seq bigint NOT NULL DEFAULT 0",
		"overdraft_allowed boolean NOT NULL DEFAULT false",
		"status text NOT NULL DEFAULT 'open'::text",
	},
	"account_changes": {
		"account_id bigint NOT NULL",
		"change_no bigint NOT NULL",
		"status text NOT NULL",
		"overdraft_allowed boolean NOT NULL",
		"epoch bigint NOT NULL",
		"changed_at timestamp with time zone NOT NULL",
		"actor text NOT NULL",
		"channel text NOT NULL",
		"request_id text NOT NULL",
		"reason_code text NOT NULL DEFAULT ''::text",
	},
	"idempotency": {
		"tenant text NOT NULL",
		"key uuid NOT NULL",
		"request_hash bytea NOT NULL",
		"txn_id uuid",
		"status_code smallint NOT NULL",
		"response jsonb NOT NULL",
		"created_at timestamp with time zone NOT NULL DEFAULT now()",
	},
	"transactions": {
		"txn_id uuid NOT NULL",
		"tenant text NOT NULL",
		"kind text NOT NULL",
		"amount_minor bigint NOT NULL",
		"currency character(3) NOT NULL",
		"request_hash bytea NOT NULL",
		"first_seq bigint NOT NULL",
		"created_at timestamp with time zone NOT NULL DEFAULT now()",
		"business_date date NOT NULL",
		"effective_date date NOT NULL",
	},
	"entries": {
		"seq bigint NOT NULL",
		"txn_id uuid NOT NULL",
		"account_id bigint NOT NULL",
		"account_seq bigint NOT NULL",
		"amount_minor bigint NOT NULL",
		"currency character(3) NOT NULL",
		"balance_after bigint NOT NULL",
		"kind text NOT NULL",
		"reverses uuid",
		"epoch bigint NOT NULL",
		"posted_at timestamp with time zone NOT NULL",
		"actor text NOT NULL",
		"channel text NOT NULL",
		"request_id text NOT NULL",
		"reason_code text NOT NULL DEFAULT ''::text",
		"policy_version text NOT NULL DEFAULT ''::text",
		"prev_hash bytea NOT NULL",
		"hash bytea NOT NULL",
		"business_date date NOT NULL",
		"effective_date date NOT NULL",
		"transaction_code text NOT NULL",
		"external_ref text NOT NULL",
	},
	"outbox": {
		"outbox_seq bigint NOT NULL",
		"event_id uuid NOT NULL",
		"tenant text NOT NULL",
		"tenant_seq bigint NOT NULL",
		"kind text NOT NULL",
		"txn_id uuid NOT NULL",
		"payload jsonb NOT NULL",
		"epoch bigint NOT NULL",
		"published_at timestamp with time zone",
	},
	"schema_migrations": {
		"version integer NOT NULL",
		"name text NOT NULL",
		"sha256 bytea NOT NULL",
		"applied_at timestamp with time zone NOT NULL DEFAULT now()",
	},
}

// ===== Queries =====

const (
	columnsOf = `
SELECT a.attname || ' ' || format_type(a.atttypid, a.atttypmod) || CASE WHEN a.attnotnull THEN ' NOT NULL' ELSE '' END ||
       CASE WHEN d.oid IS NULL THEN '' WHEN a.attgenerated = '' THEN ' DEFAULT ' ELSE ' GENERATED ' END ||
       coalesce(pg_get_expr(d.adbin, d.adrelid), '')
FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
WHERE a.attnum > 0 AND NOT a.attisdropped AND a.attrelid = `

	// Every constraint with its definition, and every index that no constraint made.
	constraints = `
SELECT conrelid::regclass || ': ' || conname || ' ' || pg_get_constraintdef(oid)
FROM pg_constraint WHERE connamespace = 'public'::regnamespace
UNION ALL
SELECT pg_get_indexdef(i.indexrelid) FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid
WHERE c.relnamespace = 'public'::regnamespace AND NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conindid = i.indexrelid AND contype IN ('p', 'u', 'x'))`

	// Things that change what a statement does or what a crash leaves, and that the
	// design doesn't have: triggers, also PostgreSQL's own when they are switched
	// off, rules, row security, tables that aren't written to the log, and other
	// kinds of relations than tables and indexes.
	surprises = `
SELECT 'trigger ' || tgname FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid
WHERE c.relnamespace = 'public'::regnamespace AND NOT (tgisinternal AND tgenabled = 'O')
UNION ALL
SELECT 'rule ' || rulename FROM pg_rewrite w JOIN pg_class c ON c.oid = w.ev_class
WHERE c.relnamespace = 'public'::regnamespace
UNION ALL
SELECT 'row security ' || relname FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relrowsecurity
UNION ALL
SELECT 'not logged ' || relname FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relpersistence <> 'p'
UNION ALL
SELECT 'relation ' || relname FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind NOT IN ('r', 'i')`

	// Every right on a table or a column that somebody other than the owner has.
	rightsOf = `
SELECT r.relname || ' ' || x.privilege_type || r.attname ||
       CASE WHEN g.rolname = 'ledger_writer' THEN '' ELSE ' to ' || coalesce(g.rolname, 'PUBLIC') END ||
       CASE WHEN x.is_grantable THEN ' with grant option' ELSE '' END
FROM (SELECT relname::text, relowner, '' AS attname, relacl AS acl FROM pg_class WHERE relnamespace = 'public'::regnamespace
      UNION ALL
      SELECT c.relname::text, c.relowner, ' ' || a.attname, a.attacl FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
      WHERE c.relnamespace = 'public'::regnamespace) r
CROSS JOIN LATERAL aclexplode(r.acl) x LEFT JOIN pg_roles g ON g.oid = x.grantee
WHERE x.grantee <> r.relowner`
)

// ===== Tests =====

var _ = Describe("Tables", func() {
	var (
		ctx            context.Context
		cancel         context.CancelFunc
		admins, writer *pgx.Conn
	)

	BeforeEach(func() {
		ctx, cancel = context.WithTimeout(context.Background(), waitLimit)
		name := newDatabase(ctx, database)
		Expect(Apply(ctx, connect(ctx, ownerLogin, name))).To(Equal(3))
		admins, writer = connect(ctx, "", name), connect(ctx, writeLogin, name)
		run(ctx, admins, base)
	})

	AfterEach(func() {
		cancel()
	})

	// ===== PHASE 1: Core Operations =====
	Describe("Phase 1: Core Operations", func() {
		It("have exactly these constraints", func() {
			Expect(list(ctx, admins, constraints)).To(ConsistOf(
				`cell_fence: cell_fence_pkey PRIMARY KEY (cell_id)`,
				`cell_owners: cell_owners_pkey PRIMARY KEY (epoch)`,
				`cell_counters: cell_counters_pkey PRIMARY KEY (name)`,
				`cell_buckets: cell_buckets_bucket_check CHECK (((bucket >= 0) AND (bucket <= 4159)))`,
				`cell_buckets: cell_buckets_last_account_check CHECK (((last_account >= 0) AND (last_account <= '999999999999'::bigint)))`,
				`cell_buckets: cell_buckets_pkey PRIMARY KEY (bucket)`,
				`banks: banks_open_date_check CHECK (((open_date >= '0001-01-01'::date) AND (open_date <= '9999-12-31'::date)))`,
				`banks: banks_pkey PRIMARY KEY (tenant)`,
				`accounts: account_bank FOREIGN KEY (tenant) REFERENCES banks(tenant)`,
				`accounts: accounts_currency_check CHECK ((currency ~ '^[A-Z]{3}$'::text))`,
				`accounts: accounts_status_check CHECK ((status = ANY (ARRAY['open'::text, 'frozen'::text, 'closed'::text])))`,
				`accounts: account_number CHECK (((id % '1000000000000'::bigint) > 0))`,
				`accounts: account_class CHECK ((class = ANY (ARRAY['customer'::text, 'clearing'::text, 'settlement'::text, 'sub_ledger'::text])))`,
				`accounts: account_customer CHECK (((class = ANY (ARRAY['customer'::text, 'sub_ledger'::text])) = (customer IS NOT NULL)))`,
				`accounts: balance_floor CHECK (((balance_minor >= 0) OR overdraft_allowed OR (class = 'clearing'::text)))`,
				`accounts: accounts_pkey PRIMARY KEY (id)`,
				`accounts: accounts_bucket_fkey FOREIGN KEY (bucket) REFERENCES cell_buckets(bucket)`,
				`account_changes: account_changes_status_check CHECK ((status = ANY (ARRAY['open'::text, 'frozen'::text, 'closed'::text])))`,
				`account_changes: account_changes_pkey PRIMARY KEY (account_id, change_no)`,
				`account_changes: account_changes_account_id_fkey FOREIGN KEY (account_id) REFERENCES accounts(id)`,
				`idempotency: idempotency_request_hash_check CHECK ((octet_length(request_hash) = 32))`,
				`idempotency: idempotency_pkey PRIMARY KEY (tenant, key)`,
				`transactions: transactions_amount_minor_check CHECK ((amount_minor > 0))`,
				`transactions: transactions_currency_check CHECK ((currency ~ '^[A-Z]{3}$'::text))`,
				`transactions: transactions_request_hash_check CHECK ((octet_length(request_hash) = 32))`,
				`transactions: transaction_dates CHECK ((effective_date <= business_date))`,
				`transactions: transactions_pkey PRIMARY KEY (txn_id)`,
				`entries: entries_amount_minor_check CHECK ((amount_minor <> 0))`,
				`entries: entries_currency_check CHECK ((currency ~ '^[A-Z]{3}$'::text))`,
				`entries: entries_prev_hash_check CHECK ((octet_length(prev_hash) = 32))`,
				`entries: entries_hash_check CHECK ((octet_length(hash) = 32))`,
				`entries: entry_dates CHECK ((effective_date <= business_date))`,
				`entries: entries_pkey PRIMARY KEY (seq)`,
				`entries: entries_account_id_account_seq_key UNIQUE (account_id, account_seq)`,
				`entries: entries_txn_id_fkey FOREIGN KEY (txn_id) REFERENCES transactions(txn_id)`,
				`entries: entries_account_id_fkey FOREIGN KEY (account_id) REFERENCES accounts(id)`,
				`outbox: outbox_pkey PRIMARY KEY (outbox_seq)`,
				`outbox: outbox_tenant_tenant_seq_key UNIQUE (tenant, tenant_seq)`,
				`schema_migrations: schema_migrations_version_check CHECK ((version > 0))`,
				`schema_migrations: schema_migrations_sha256_check CHECK ((octet_length(sha256) = 32))`,
				`schema_migrations: schema_migrations_pkey PRIMARY KEY (version)`,
				`CREATE UNIQUE INDEX cell_fence_one_row ON public.cell_fence USING btree ((true))`,
				`CREATE INDEX idempotency_created_at ON public.idempotency USING btree (created_at)`,
			))
		})

		It("have no trigger, no rule, no row security and no table that a crash empties", func() {
			Expect(list(ctx, admins, surprises)).To(BeEmpty())

			// The query finds each of them.
			run(ctx, admins, `
				CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NULL; END';
				CREATE TRIGGER t BEFORE INSERT ON outbox FOR EACH ROW EXECUTE FUNCTION f();
				CREATE RULE r AS ON DELETE TO entries DO INSTEAD NOTHING;
				ALTER TABLE accounts ENABLE ROW LEVEL SECURITY;
				ALTER TABLE outbox SET UNLOGGED;
				CREATE VIEW v AS SELECT 1 AS a`)
			Expect(list(ctx, admins, surprises)).To(ConsistOf("trigger t", "rule r", "rule _RETURN", "row security accounts",
				"not logged outbox", "not logged outbox_pkey", "not logged outbox_tenant_tenant_seq_key", "relation v"))
			run(ctx, admins, "ALTER TABLE cell_buckets DISABLE TRIGGER ALL")
			Expect(list(ctx, admins, surprises)).To(ContainElement(HavePrefix("trigger RI_ConstraintTrigger")))
		})

		It("give exactly these rights", func() {
			Expect(list(ctx, admins, rightsOf)).To(ConsistOf(
				"cell_fence SELECT", "cell_fence UPDATE epoch",
				"cell_owners SELECT", "cell_owners INSERT",
				"cell_counters SELECT", "cell_counters INSERT", "cell_counters UPDATE last",
				"cell_buckets SELECT", "cell_buckets UPDATE last_account",
				"banks SELECT", "banks INSERT", "banks UPDATE open_date",
				"accounts SELECT", "accounts INSERT", "accounts UPDATE balance_minor", "accounts UPDATE account_seq",
				"accounts UPDATE overdraft_allowed", "accounts UPDATE status",
				"account_changes SELECT", "account_changes INSERT",
				"transactions SELECT", "transactions INSERT",
				"entries SELECT", "entries INSERT",
				"idempotency SELECT", "idempotency INSERT", "idempotency DELETE",
				"outbox SELECT", "outbox INSERT",
				"schema_migrations SELECT"))
		})

		for _, table := range slices.Sorted(maps.Keys(columns)) {
			It("have exactly these columns: "+table, func() {
				Expect(list(ctx, admins, columnsOf+"'"+table+"'::regclass ORDER BY a.attnum")).To(Equal(columns[table]))
			})
		}

		DescribeTable("let the writer", func(sql string) {
			run(ctx, writer, sql)
		},
			Entry("read the fence and hold it", "SELECT epoch, pg_current_xact_id(), pg_backend_pid(), now() FROM cell_fence WHERE cell_id = '17' FOR SHARE"),
			Entry("raise the epoch", "UPDATE cell_fence SET epoch = epoch + 1 WHERE cell_id = '17'"),
			Entry("record an owner", row("cell_owners")),
			Entry("insert and raise counters in one statement", `INSERT INTO cell_counters
				SELECT * FROM unnest(ARRAY['seq', 'tenant_seq/bank-x'], ARRAY[2, 1]::bigint[])
				ON CONFLICT (name) DO UPDATE SET last = excluded.last`),
			Entry("give out an account number", "UPDATE cell_buckets SET last_account = 3 WHERE bucket = 217"),
			Entry("open a bank", row("banks")),
			Entry("close a day of a bank", "UPDATE banks SET open_date = '2027-02-01' WHERE tenant = 'bank-x' AND open_date = '2027-01-29' AND open_date < '2027-02-01'"),
			Entry("open an account", row("accounts")),
			Entry("change an account", account("balance_minor = 5, account_seq = 2, overdraft_allowed = true, status = 'frozen'")),
			Entry("record a change to an account", row("account_changes")),
			Entry("write a transaction", row("transactions")),
			Entry("write an entry", row("entries")),
			Entry("write a key", row("idempotency")),
			Entry("prune a key", "DELETE FROM idempotency WHERE created_at < now() - interval '30 days'"),
			Entry("write an event", row("outbox")),
			Entry("read the schema's version", "SELECT max(version) FROM schema_migrations"),
		)

		It("don't let the writer's role end a session of its own login", func() {
			other := connect(ctx, writeLogin, writer.Config().Database)
			run(ctx, writer, "SET ROLE ledger_writer")
			_, err := writer.Exec(ctx, "SELECT pg_terminate_backend($1)", other.PgConn().PID())
			Expect(code(err)).To(Equal("42501"))
		})
	})

	// ===== PHASE 2: Error Cases =====
	Describe("Phase 2: Error Cases", func() {
		DescribeTable("refuse, by a constraint", func(constraint, sqlstate, sql string) {
			_, err := admins.Exec(ctx, sql)
			var pg *pgconn.PgError
			Expect(errors.As(err, &pg)).To(BeTrue(), "accepted: "+sql)
			Expect(pg.Code + " " + pg.ConstraintName).To(Equal(sqlstate + " " + constraint))
		},
			func(constraint, _, sql string) string { return constraint + ": " + sql },
			Entry(nil, "cell_fence_pkey", "23505", "INSERT INTO cell_fence VALUES ('17', 2)"),
			Entry(nil, "cell_fence_one_row", "23505", "INSERT INTO cell_fence VALUES ('18', 1)"),
			Entry(nil, "cell_owners_pkey", "23505", row("cell_owners", "epoch", "1")),
			Entry(nil, "cell_counters_pkey", "23505", row("cell_counters", "name", "'seq'")),
			Entry(nil, "cell_buckets_pkey", "23505", row("cell_buckets", "bucket", "217")),
			Entry(nil, "cell_buckets_bucket_check", "23514", row("cell_buckets", "bucket", "-1")),
			Entry(nil, "cell_buckets_bucket_check", "23514", row("cell_buckets", "bucket", "4160")),
			Entry(nil, "cell_buckets_last_account_check", "23514", row("cell_buckets", "last_account", "-1")),
			Entry(nil, "cell_buckets_last_account_check", "23514", row("cell_buckets", "last_account", "1000000000000")),
			Entry(nil, "banks_pkey", "23505", row("banks", "tenant", "'bank-x'")),
			Entry(nil, "banks_open_date_check", "23514", row("banks", "open_date", "'infinity'")),
			Entry(nil, "banks_open_date_check", "23514", row("banks", "open_date", "'-infinity'")),
			Entry(nil, "banks_open_date_check", "23514", row("banks", "open_date", "'0001-12-31 BC'")),
			Entry(nil, "banks_open_date_check", "23514", "UPDATE banks SET open_date = '10000-01-01'"),
			Entry(nil, "account_bank", "23503", row("accounts", "tenant", "'bank-y'")),
			Entry(nil, "account_bank", "23503", row("accounts", "tenant", "'Bank-X'")),
			Entry(nil, "account_bank", "23503", "DELETE FROM banks"),
			Entry(nil, "accounts_pkey", "23505", row("accounts", "id", "217000000000001")),
			Entry(nil, "accounts_bucket_fkey", "23503", row("accounts", "id", "218000000000001")),
			Entry(nil, "account_number", "23514", row("accounts", "id", "-5")),
			Entry(nil, "account_number", "23514", row("accounts", "id", "0")),
			Entry(nil, "account_number", "23514", row("accounts", "id", "217000000000000")),
			Entry(nil, "accounts_currency_check", "23514", row("accounts", "currency", "'usd'")),
			Entry(nil, "accounts_currency_check", "23514", row("accounts", "currency", "'US'")),
			Entry(nil, "accounts_status_check", "23514", row("accounts", "status", "'paused'")),
			Entry(nil, "account_class", "23514", row("accounts", "class", "'other'", "customer", "NULL")),
			Entry(nil, "account_customer", "23514", row("accounts", "customer", "NULL")),
			Entry(nil, "account_customer", "23514", row("accounts", "class", "'sub_ledger'", "customer", "NULL")),
			Entry(nil, "account_customer", "23514", row("accounts", "class", "'clearing'")),
			Entry(nil, "account_customer", "23514", row("accounts", "class", "'settlement'")),
			Entry(nil, "balance_floor", "23514", account("balance_minor = -1")),
			Entry(nil, "account_changes_pkey", "23505", row("account_changes", "change_no", "1")),
			Entry(nil, "account_changes_account_id_fkey", "23503", row("account_changes", "account_id", "217000000000008")),
			Entry(nil, "account_changes_status_check", "23514", row("account_changes", "status", "'paused'")),
			Entry(nil, "idempotency_pkey", "23505", row("idempotency", "key", id1)),
			Entry(nil, "idempotency_request_hash_check", "23514", row("idempotency", "request_hash", "'short'")),
			Entry(nil, "transactions_pkey", "23505", row("transactions", "txn_id", id1)),
			Entry(nil, "transactions_amount_minor_check", "23514", row("transactions", "amount_minor", "0")),
			Entry(nil, "transactions_currency_check", "23514", row("transactions", "currency", "'US'")),
			Entry(nil, "transactions_request_hash_check", "23514", row("transactions", "request_hash", "'short'")),
			Entry(nil, "transaction_dates", "23514", row("transactions", "effective_date", "'2027-01-30'")),
			Entry(nil, "entry_dates", "23514", row("entries", "effective_date", "'2027-01-30'")),
			Entry(nil, "entries_pkey", "23505", row("entries", "seq", "1")),
			Entry(nil, "entries_txn_id_fkey", "23503", row("entries", "txn_id", id2)),
			Entry(nil, "entries_account_id_fkey", "23503", row("entries", "account_id", "217000000000008")),
			Entry(nil, "entries_amount_minor_check", "23514", row("entries", "amount_minor", "0")),
			Entry(nil, "entries_currency_check", "23514", row("entries", "currency", "'US'")),
			Entry(nil, "entries_prev_hash_check", "23514", row("entries", "prev_hash", "'short'")),
			Entry(nil, "entries_hash_check", "23514", row("entries", "hash", "'short'")),
			Entry(nil, "entries_account_id_account_seq_key", "23505", row("entries", "account_seq", "1")),
			Entry(nil, "outbox_pkey", "23505", row("outbox", "outbox_seq", "1")),
			Entry(nil, "outbox_tenant_tenant_seq_key", "23505", row("outbox", "tenant_seq", "1")),
			Entry(nil, "schema_migrations_pkey", "23505", row("schema_migrations", "version", "1")),
			Entry(nil, "schema_migrations_version_check", "23514", row("schema_migrations", "version", "0")),
			Entry(nil, "schema_migrations_sha256_check", "23514", row("schema_migrations", "sha256", "'short'")),
			// Not constraints, so PostgreSQL names none.
			Entry(nil, "", "428C9", row("accounts", "bucket", "217")),
			Entry(nil, "", "22001", row("accounts", "currency", "'USDX'")),
			Entry(nil, "", "22001", row("transactions", "currency", "'USDX'")),
			Entry(nil, "", "22001", row("entries", "currency", "'USDX'")),
		)

		for _, table := range slices.Sorted(maps.Keys(columns)) {
			It("refuse NULL in each required column: "+table, func() {
				for _, definition := range columns[table] {
					column, _, _ := strings.Cut(definition, " ")
					if !strings.Contains(definition, " NOT NULL") || strings.Contains(definition, " GENERATED ") {
						continue // A generated column takes no value, and a missing id is refused first
					}
					sql := "UPDATE cell_fence SET " + column + " = NULL" // It can't have a second row
					if table != "cell_fence" {
						sql = row(table, column, "NULL")
					}
					_, err := admins.Exec(ctx, sql)
					var pg *pgconn.PgError
					Expect(errors.As(err, &pg)).To(BeTrue(), "accepted: "+sql)
					Expect(pg.Code+" "+pg.ColumnName).To(Equal("23502 "+column), sql)
				}
			})
		}

		DescribeTable("refuse the writer", func(sql string) {
			_, err := writer.Exec(ctx, sql)
			Expect(code(err)).To(Equal("42501"), sql)
		},
			func(sql string) string { return sql },
			Entry(nil, "UPDATE entries SET reason_code = 'x'"),
			Entry(nil, "DELETE FROM entries"),
			Entry(nil, "TRUNCATE entries"),
			Entry(nil, "UPDATE transactions SET kind = 'x'"),
			Entry(nil, "DELETE FROM transactions"),
			Entry(nil, "TRUNCATE transactions"),
			Entry(nil, "UPDATE account_changes SET actor = 'x'"),
			Entry(nil, "DELETE FROM account_changes"),
			Entry(nil, "TRUNCATE account_changes"),
			Entry(nil, "UPDATE cell_owners SET location = 'x'"),
			Entry(nil, "DELETE FROM cell_owners"),
			Entry(nil, "TRUNCATE cell_owners"),
			Entry(nil, "INSERT INTO cell_fence VALUES ('18', 1)"),
			Entry(nil, "UPDATE cell_fence SET cell_id = '18'"),
			Entry(nil, "DELETE FROM cell_fence"),
			Entry(nil, "TRUNCATE cell_fence"),
			Entry(nil, "UPDATE cell_counters SET name = 'x'"),
			Entry(nil, "DELETE FROM cell_counters"),
			Entry(nil, "TRUNCATE cell_counters"),
			Entry(nil, "INSERT INTO cell_buckets (bucket) VALUES (5)"),
			Entry(nil, "UPDATE cell_buckets SET bucket = 5"),
			Entry(nil, "DELETE FROM cell_buckets"),
			Entry(nil, "TRUNCATE cell_buckets"),
			Entry(nil, "UPDATE banks SET tenant = 'bank-y'"),
			Entry(nil, "DELETE FROM banks"),
			Entry(nil, "TRUNCATE banks"),
			Entry(nil, account("id = 217000000000003")),
			Entry(nil, account("tenant = 'bank-y'")),
			Entry(nil, account("customer = 'c2'")),
			Entry(nil, account("currency = 'EUR'")),
			Entry(nil, account("class = 'clearing'")),
			Entry(nil, "DELETE FROM accounts"),
			Entry(nil, "TRUNCATE accounts"),
			Entry(nil, "UPDATE idempotency SET status_code = 200"),
			Entry(nil, "TRUNCATE idempotency"),
			Entry(nil, "UPDATE outbox SET published_at = now()"),
			Entry(nil, "DELETE FROM outbox"),
			Entry(nil, "TRUNCATE outbox"),
			Entry(nil, "INSERT INTO schema_migrations VALUES (2, 'x', "+hash+")"),
			Entry(nil, "UPDATE schema_migrations SET name = 'x'"),
			Entry(nil, "DELETE FROM schema_migrations"),
			Entry(nil, "TRUNCATE schema_migrations"),
			Entry(nil, "CREATE TABLE x (a int)"),
			Entry(nil, "ALTER TABLE accounts DROP CONSTRAINT balance_floor"),
			Entry(nil, "DROP TABLE outbox"),
			Entry(nil, "SET ROLE ledger_owner"),
			// PostgreSQL only warns about the GRANT. The UPDATE shows that it gave nothing.
			Entry(nil, "DO $$ BEGIN GRANT UPDATE ON entries TO ledger_writer; UPDATE entries SET kind = 'x'; END $$"),
		)
	})

	// ===== PHASE 3: Edge Cases =====
	Describe("Phase 3: Edge Cases", func() {
		DescribeTable("accept", func(sql string) {
			run(ctx, admins, sql)
		},
			Entry("the lowest bucket's neighbor", row("cell_buckets", "bucket", "1")),
			Entry("the highest bucket", row("cell_buckets", "bucket", "4159")),
			Entry("the last counter part", row("cell_buckets", "last_account", "999999999999")),
			Entry("the first account number of bucket 0", row("accounts", "id", "1")),
			Entry("the last account number of a bucket", row("accounts", "id", "217999999999999")),
			Entry("a sub-ledger with a customer", row("accounts", "class", "'sub_ledger'")),
			Entry("a settlement account without one", row("accounts", "class", "'settlement'", "customer", "NULL")),
			Entry("a frozen account", row("accounts", "status", "'frozen'")),
			Entry("a closed account", row("accounts", "status", "'closed'")),
			Entry("a balance of zero", account("balance_minor = 0")),
			Entry("a balance below zero with an overdraft", account("balance_minor = -1, overdraft_allowed = true")),
			Entry("a clearing account below zero", "UPDATE accounts SET balance_minor = -1 WHERE id = 4113000000000001"),
			Entry("the same key from another bank", row("idempotency", "key", id1, "tenant", "'bank-y'")),
			Entry("the same tenant_seq from another bank", row("outbox", "tenant_seq", "1", "tenant", "'bank-y'")),
			Entry("the smallest amount", row("transactions")),
			Entry("the first day that a bank can have", row("banks", "open_date", "'0001-01-01'")),
			Entry("the last one", row("banks", "open_date", "'9999-12-31'")),
			Entry("a transaction that counts from an earlier day", row("transactions", "effective_date", "'2026-12-31'")),
			Entry("an entry that counts from an earlier day", row("entries", "effective_date", "'2026-12-31'")),
			Entry("a debit", row("entries")),
		)
	})
})
