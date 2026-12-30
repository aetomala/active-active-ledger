package schema

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/aetomala/active-active-ledger/internal/testutil"
)

// ===== Settings =====

const (
	ownerLogin = testutil.OwnerLogin
	writeLogin = testutil.WriteLogin
	database   = testutil.Cell
	waitLimit  = 10 * time.Second // For one test
)

// TestSchema runs all tests of the package.
func TestSchema(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Schema")
}

// ===== Helpers =====

// The helpers of internal/testutil, under the names that the tests here use.
var (
	config  = testutil.Config
	open    = testutil.Open
	connect = testutil.Connect
	code    = testutil.Code
	run     = testutil.Run
	list    = testutil.List
)

// newDatabase is testutil.NewDatabase with the roles of this package.
func newDatabase(ctx context.Context, options string) string {
	GinkgoHelper()
	return testutil.NewDatabase(ctx, "roles.sql", options)
}

// read is testutil.Read.
func read[T any](ctx context.Context, c *pgx.Conn, sql string) T {
	GinkgoHelper()
	return testutil.Read[T](ctx, c, sql)
}
