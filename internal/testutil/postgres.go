package testutil

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// ===== Settings =====

const (
	OwnerLogin = "ledger_test_owner"  // A member of ledger_owner
	WriteLogin = "ledger_test_writer" // A member of ledger_writer

	// Cell has the options of a database that can hold a cell.
	Cell = "OWNER ledger_owner TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8' LOCALE 'C'"

	dsnEnv     = "LEDGER_TEST_POSTGRES_DSN" // An administrator's connection
	requireEnv = "LEDGER_REQUIRE_POSTGRES"  // 1: a missing database is a failure
	password   = "ledger-test"              // Of both logins
)

// databases counts the databases of this run, so that each gets its own name.
var databases int

// ===== Connections =====

// admin returns a connection as the administrator. Without an address for it, the
// test is skipped, or fails if PostgreSQL is required.
func admin(ctx context.Context) *pgx.Conn {
	GinkgoHelper()
	if os.Getenv(dsnEnv) == "" {
		if os.Getenv(requireEnv) == "1" {
			Fail(dsnEnv + " isn't set, and " + requireEnv + " is 1")
		}
		Skip(dsnEnv + " isn't set")
	}
	return Connect(ctx, "", "")
}

// Config returns the settings of a connection as user to the database name. An
// empty user keeps the administrator, and an empty name keeps its database.
func Config(user, name string) *pgx.ConnConfig {
	GinkgoHelper()
	cfg, err := pgx.ParseConfig(os.Getenv(dsnEnv))
	Expect(err).NotTo(HaveOccurred())
	if user != "" {
		cfg.User, cfg.Password = user, password
	}
	if name != "" {
		cfg.Database = name
	}
	return cfg
}

// Open returns a connection with the settings cfg. It is closed after the test.
func Open(ctx context.Context, cfg *pgx.ConnConfig) *pgx.Conn {
	GinkgoHelper()
	c, err := pgx.ConnectConfig(ctx, cfg)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func(ctx context.Context) { _ = c.Close(ctx) })
	return c
}

// Connect is Open for the settings of Config.
func Connect(ctx context.Context, user, name string) *pgx.Conn {
	GinkgoHelper()
	return Open(ctx, Config(user, name))
}

// ===== Databases =====

// NewDatabase creates an empty database with options and returns its name. It is
// dropped after the test. roles is the path of schema/roles.sql, which creates the
// two roles. They belong to the server and stay, so they may be there already, or
// another run may create them right now.
func NewDatabase(ctx context.Context, roles, options string) string {
	GinkgoHelper()

	// ===== STEP 1: Create the Roles =====
	a := admin(ctx)
	statements, err := os.ReadFile(roles)
	Expect(err).NotTo(HaveOccurred())
	_, body, found := strings.Cut(string(statements), "\nCREATE ROLE")
	Expect(found).To(BeTrue())
	for _, q := range append(strings.SplitAfter(strings.TrimSpace("CREATE ROLE"+body), "\n"),
		fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s' IN ROLE ledger_owner", OwnerLogin, password),
		fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s' IN ROLE ledger_writer", WriteLogin, password)) {
		_, err := a.Exec(ctx, q)
		// 42710: it exists. 23505: another run created it at the same moment.
		Expect(Code(err)).To(BeElementOf("", "42710", "23505"), q)
	}

	// ===== STEP 2: Create the Database =====
	databases++
	name := fmt.Sprintf("ledger_test_%d_%d", os.Getpid(), databases)
	Run(ctx, a, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	Run(ctx, a, "CREATE DATABASE "+name+" "+options)
	DeferCleanup(func(ctx context.Context) { Run(ctx, a, "DROP DATABASE "+name+" WITH (FORCE)") })
	return name
}

// ===== Statements =====

// Code returns the SQLSTATE of err. It is empty without an error, and "none"
// for an error that isn't PostgreSQL's.
func Code(err error) string {
	var pg *pgconn.PgError
	switch {
	case err == nil:
		return ""
	case errors.As(err, &pg):
		return pg.Code
	}
	return "none"
}

// Run executes sql, and fails the test if that gives an error.
func Run(ctx context.Context, c *pgx.Conn, sql string) {
	GinkgoHelper()
	_, err := c.Exec(ctx, sql)
	Expect(err).NotTo(HaveOccurred(), sql)
}

// Read returns the one value that sql selects, and fails the test if there is
// none.
func Read[T any](ctx context.Context, c *pgx.Conn, sql string) T {
	GinkgoHelper()
	var v T
	Expect(c.QueryRow(ctx, sql).Scan(&v)).To(Succeed(), sql)
	return v
}

// List returns all rows of sql, which selects one column of text.
func List(ctx context.Context, c *pgx.Conn, sql string) []string {
	GinkgoHelper()
	rows, _ := c.Query(ctx, sql) // An error comes out of CollectRows
	values, err := pgx.CollectRows(rows, pgx.RowTo[string])
	Expect(err).NotTo(HaveOccurred(), sql)
	return values
}
