-- One row. Only a new owner or a schema upgrade (§3.4) raises the epoch.
CREATE TABLE cell_fence (
  cell_id TEXT   PRIMARY KEY,
  epoch   BIGINT NOT NULL
);
CREATE UNIQUE INDEX cell_fence_one_row ON cell_fence ((true));

-- Every epoch that became an owner, and where. A copy that shows the current
-- epoch's row shares the primary's history (R7).
CREATE TABLE cell_owners (
  epoch     BIGINT      PRIMARY KEY,
  location  TEXT        NOT NULL,
  raised_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The last number assigned under each name: 'seq', 'outbox_seq', and
-- 'tenant_seq/<bank>' for each bank in the cell.
CREATE TABLE cell_counters (
  name TEXT   PRIMARY KEY,
  last BIGINT NOT NULL
);

-- The buckets this cell holds, and the counter part of the last account number
-- given out in each. 4,159 is the bucket of cell 63 (§3.1).
CREATE TABLE cell_buckets (
  bucket       INT    PRIMARY KEY CHECK (bucket BETWEEN 0 AND 4159),
  last_account BIGINT NOT NULL DEFAULT 0 CHECK (last_account BETWEEN 0 AND 999999999999)
);

CREATE TABLE accounts (
  id                BIGINT  PRIMARY KEY,
  bucket            INT     NOT NULL GENERATED ALWAYS AS ((id / 1000000000000)::int) STORED REFERENCES cell_buckets,
  tenant            TEXT    NOT NULL,
  customer          TEXT,   -- NULL for the bank's own accounts
  class             TEXT    NOT NULL DEFAULT 'customer',
  currency          CHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
  balance_minor     BIGINT  NOT NULL DEFAULT 0,
  account_seq       BIGINT  NOT NULL DEFAULT 0,
  overdraft_allowed BOOLEAN NOT NULL DEFAULT false,
  status            TEXT    NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'frozen', 'closed')),
  -- -5 would otherwise count as bucket 0.
  CONSTRAINT account_number CHECK (id % 1000000000000 > 0),
  CONSTRAINT account_class CHECK (class IN ('customer', 'clearing', 'settlement', 'sub_ledger')),
  CONSTRAINT account_customer CHECK ((class IN ('customer', 'sub_ledger')) = (customer IS NOT NULL)),
  -- A clearing account is below zero while another cell owes this one (§7).
  CONSTRAINT balance_floor CHECK (balance_minor >= 0 OR overdraft_allowed OR class = 'clearing')
);

-- Append-only. Opening an account and each change to it, with who and why.
CREATE TABLE account_changes (
  account_id        BIGINT      NOT NULL REFERENCES accounts,
  change_no         BIGINT      NOT NULL,
  status            TEXT        NOT NULL CHECK (status IN ('open', 'frozen', 'closed')),
  overdraft_allowed BOOLEAN     NOT NULL,
  epoch             BIGINT      NOT NULL,
  changed_at        TIMESTAMPTZ NOT NULL,
  actor TEXT NOT NULL, channel TEXT NOT NULL, request_id TEXT NOT NULL,
  reason_code TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (account_id, change_no)
);

-- Kept for 30 days. A decline has a row too, with no txn_id.
CREATE TABLE idempotency (
  tenant       TEXT        NOT NULL,
  key          UUID        NOT NULL,
  request_hash BYTEA       NOT NULL CHECK (octet_length(request_hash) = 32),
  txn_id       UUID,
  status_code  SMALLINT    NOT NULL,
  response     JSONB       NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant, key)
);

-- Append-only, and never moved out of the cell. It is the permanent record that
-- a key was posted (§5.2). Its entries have consecutive numbers from first_seq.
CREATE TABLE transactions (
  txn_id       UUID        PRIMARY KEY,
  tenant       TEXT        NOT NULL,
  kind         TEXT        NOT NULL,
  amount_minor BIGINT      NOT NULL CHECK (amount_minor > 0),
  currency     CHAR(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
  request_hash BYTEA       NOT NULL CHECK (octet_length(request_hash) = 32),
  first_seq    BIGINT      NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Append-only. hash covers every field and the previous entry's hash (§5.6).
CREATE TABLE entries (
  seq           BIGINT      PRIMARY KEY,
  txn_id        UUID        NOT NULL REFERENCES transactions,
  account_id    BIGINT      NOT NULL REFERENCES accounts,
  account_seq   BIGINT      NOT NULL,
  amount_minor  BIGINT      NOT NULL CHECK (amount_minor <> 0),  -- debit < 0, credit > 0
  currency      CHAR(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
  balance_after BIGINT      NOT NULL,
  kind          TEXT        NOT NULL,
  reverses      UUID,
  epoch         BIGINT      NOT NULL,
  posted_at     TIMESTAMPTZ NOT NULL,
  actor TEXT NOT NULL, channel TEXT NOT NULL, request_id TEXT NOT NULL,
  reason_code TEXT NOT NULL DEFAULT '', policy_version TEXT NOT NULL DEFAULT '',
  prev_hash     BYTEA       NOT NULL CHECK (octet_length(prev_hash) = 32),
  hash          BYTEA       NOT NULL CHECK (octet_length(hash) = 32),
  UNIQUE (account_id, account_seq)
);

-- Events, written with the money. Pruned 7 days after publishing.
CREATE TABLE outbox (
  outbox_seq   BIGINT      PRIMARY KEY,
  event_id     UUID        NOT NULL,
  tenant       TEXT        NOT NULL,
  tenant_seq   BIGINT      NOT NULL,
  kind         TEXT        NOT NULL,
  txn_id       UUID        NOT NULL,
  payload      JSONB       NOT NULL,
  epoch        BIGINT      NOT NULL,
  published_at TIMESTAMPTZ,
  UNIQUE (tenant, tenant_seq)
);

GRANT SELECT, UPDATE (epoch) ON cell_fence TO ledger_writer;
GRANT SELECT, INSERT ON cell_owners TO ledger_writer;
GRANT SELECT, INSERT, UPDATE (last) ON cell_counters TO ledger_writer;
GRANT SELECT, UPDATE (last_account) ON cell_buckets TO ledger_writer;
GRANT SELECT, INSERT, UPDATE (balance_minor, account_seq, overdraft_allowed, status) ON accounts TO ledger_writer;
GRANT SELECT, INSERT ON account_changes, transactions, entries TO ledger_writer;
GRANT SELECT, INSERT, DELETE ON idempotency TO ledger_writer;
GRANT SELECT, INSERT ON outbox TO ledger_writer;

-- Every schema file that was applied. sha256 covers the bytes of the file.
CREATE TABLE schema_migrations (
  version    INT         PRIMARY KEY CHECK (version > 0),
  name       TEXT        NOT NULL,
  sha256     BYTEA       NOT NULL CHECK (octet_length(sha256) = 32),
  applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
GRANT SELECT ON schema_migrations TO ledger_writer;
