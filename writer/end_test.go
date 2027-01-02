package writer

import (
	"context"
	"net"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/aetomala/active-active-ledger/internal/testutil"
)

// ===== Ways to End =====

// end is one way in which a writer ends by itself. It is suitable for one entry of
// a table. It isn't safe for concurrent use.
type end struct {
	// ===== Cause =====
	spoil   func() // Changes the cell under the running writer
	breakAt string // The connection breaks once when this is sent after spoil. Empty: never.

	// ===== Result =====
	want    error // The only sentinel error that Err matches
	unknown int   // What commit_unknown_total counts
	refused int   // What batch_refused_total counts. It pages at 1, so nothing else may count there.
	dials   int64 // Connections of the writer
}

// ===== Tests =====

var _ = Describe("The end of a writer", func() {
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

	// The causes.
	newer := func() { GinkgoHelper(); started(ctx, configOf(name), designLimits()) }
	replica := func() {
		GinkgoHelper()
		testutil.Run(ctx, db, "ALTER ROLE "+testutil.WriteLogin+" IN DATABASE "+name+" SET session_replication_role = replica")
	}
	refuse := func(event, table, code string) func() {
		return func() {
			GinkgoHelper()
			testutil.Run(ctx, db, "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'broken by a test' USING ERRCODE = '"+code+"'; END $$")
			testutil.Run(ctx, db, "CREATE TRIGGER t BEFORE "+event+" ON "+table+" EXECUTE FUNCTION f()")
		}
	}
	counter := func() {
		GinkgoHelper()
		testutil.Run(ctx, db, "INSERT INTO cell_counters VALUES ('tenant_seq/bank-c', 1)")
	}
	busy := func() { // The fence is locked, as by a session that doesn't end. A batch can still go on.
		GinkgoHelper()
		tx, err := testutil.Connect(ctx, "", name).Begin(ctx)
		Expect(err).NotTo(HaveOccurred())
		_, err = tx.Exec(ctx, "SELECT 1 FROM cell_fence FOR SHARE")
		Expect(err).NotTo(HaveOccurred())
	}

	// check runs a writer, spoils the cell, sends requests one after the other, and
	// compares how the writer ended.
	check := func(e end, l limits, requests int) {
		GinkgoHelper()
		// ===== STEP 1: Run a Writer Whose Connection Can Break =====
		l.resolve = 500 * time.Millisecond
		c := configOf(name)
		var armed, broken atomic.Bool
		var dials atomic.Int64
		c.Connection.AfterNetConnect = afterConnect(func(n net.Conn) net.Conn {
			dials.Add(1)
			return wire{n, func(sent string) error {
				if e.breakAt != "" && armed.Load() && strings.Contains(sent, e.breakAt) && broken.CompareAndSwap(false, true) {
					return errNetwork
				}
				return nil
			}}
		})
		r := newRecorder(&c)
		w := started(ctx, c, l)
		Eventually(ctx, func() []string { lines, _, _ := r.all(); return lines }).Should(ContainElement(HavePrefix("DEBUG old keys are deleted")))

		// ===== STEP 2: End It =====
		armed.Store(e.breakAt == "rollback") // Only a spoiled cell causes one, and it can come before spoil returns
		e.spoil()
		armed.Store(true)
		for range requests {
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(ErrUnavailable.Error()))
		}
		Eventually(w.Done(), 3*time.Second).Should(BeClosed())

		// ===== STEP 3: Compare =====
		Expect(broken.Load()).To(Equal(e.breakAt != ""))
		for _, known := range []error{ErrFenced, ErrRefused, ErrFailing, ErrCommit, ErrReplication, ErrHistory} {
			if known == e.want {
				Expect(w.Err()).To(MatchError(known))
			} else {
				Expect(w.Err()).NotTo(MatchError(known))
			}
		}
		Expect(r.count("commit_unknown_total")).To(Equal(e.unknown), "commit_unknown_total")
		Expect(r.count("batch_refused_total")).To(Equal(e.refused), "batch_refused_total")
		Expect(dials.Load()).To(Equal(e.dials))
		Expect(w.conn.IsClosed()).To(BeTrue())
	}

	// ===== PHASE 1: By a Batch =====
	Describe("Phase 1: By a Batch", func() {
		DescribeTable("has one error, and the right metric", func(e func() end, requests int) { check(e(), designLimits(), requests) },
			Entry("for a newer writer", func() end { return end{newer, "", ErrFenced, 0, 0, 1} }, 1),
			Entry("for a newer writer when the connection breaks too", func() end { return end{newer, "rollback", ErrFenced, 0, 0, 1} }, 1),
			Entry("for foreign keys that are off on a later connection", func() end { return end{replica, "INSERT INTO entries", ErrReplication, 0, 0, 2} }, 2),
			Entry("for three failures in a row", func() end { return end{refuse("INSERT", "entries", "53100"), "", ErrFailing, 0, 0, 1} }, 3),
			Entry("for a constraint", func() end { return end{refuse("INSERT", "entries", "23505"), "", ErrRefused, 0, 1, 1} }, 1),
			Entry("for a commit that stays unknown", func() end { return end{busy, commitSent, ErrCommit, 1, 0, 2} }, 1),
			Entry("for an unknown commit and a changed cell", func() end { return end{counter, commitSent, ErrHistory, 1, 1, 2} }, 1),
			Entry("for an unknown commit and foreign keys that are off", func() end { return end{replica, commitSent, ErrReplication, 1, 0, 2} }, 1),
		)
	})

	// ===== PHASE 2: By a Pruning =====
	Describe("Phase 2: By a Pruning", func() {
		DescribeTable("has one error, and the right metric, without a request", func(e func() end) {
			l := designLimits()
			l.pruneEvery = 250 * time.Millisecond
			check(e(), l, 0)
		},
			Entry("for a newer writer", func() end { return end{newer, "", ErrFenced, 0, 0, 1} }),
			Entry("for a newer writer when the connection breaks too", func() end { return end{newer, "rollback", ErrFenced, 0, 0, 1} }),
			Entry("for foreign keys that are off on a later connection", func() end { return end{replica, "begin", ErrReplication, 0, 0, 2} }),
			Entry("for a missing right", func() end { return end{refuse("DELETE", "idempotency", "42501"), "", ErrRefused, 0, 1, 1} }),
			Entry("for a commit that stays unknown", func() end { return end{busy, commitSent, ErrCommit, 1, 0, 2} }),
			Entry("for an unknown commit and a changed cell", func() end { return end{counter, commitSent, ErrHistory, 1, 1, 2} }),
			Entry("for an unknown commit and foreign keys that are off", func() end { return end{replica, commitSent, ErrReplication, 1, 0, 2} }),
		)
	})
})
