-- The two roles of a cell's database (docs/design/ledger.md §3.3). Roles belong
-- to the PostgreSQL server, so an administrator runs this once for each server,
-- before the schema is applied. Then the database is created:
--
--   CREATE DATABASE <name> OWNER ledger_owner TEMPLATE template0 ENCODING 'UTF8'
--     LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8' LOCALE 'C';
CREATE ROLE ledger_owner NOLOGIN;
CREATE ROLE ledger_writer NOLOGIN;
