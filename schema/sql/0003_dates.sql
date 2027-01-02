-- One row for each bank in the cell, with the day that is open in its books.
CREATE TABLE banks (
  tenant    TEXT PRIMARY KEY,
  open_date DATE NOT NULL CHECK (open_date BETWEEN '0001-01-01' AND '9999-12-31')
);
GRANT SELECT, INSERT, UPDATE (open_date) ON banks TO ledger_writer;

-- No account without a bank, so no entry without an open day.
ALTER TABLE accounts ADD CONSTRAINT account_bank FOREIGN KEY (tenant) REFERENCES banks;

-- No defaults: this fails in a cell that already has transactions or entries.
ALTER TABLE transactions
  ADD COLUMN business_date  DATE NOT NULL,
  ADD COLUMN effective_date DATE NOT NULL,
  ADD CONSTRAINT transaction_dates CHECK (effective_date <= business_date);
ALTER TABLE entries
  ADD COLUMN business_date    DATE NOT NULL,
  ADD COLUMN effective_date   DATE NOT NULL,
  ADD COLUMN transaction_code TEXT NOT NULL,
  ADD COLUMN external_ref     TEXT NOT NULL,
  ADD CONSTRAINT entry_dates CHECK (effective_date <= business_date);
