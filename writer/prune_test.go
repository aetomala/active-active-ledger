package writer

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/aetomala/active-active-ledger/internal/testutil"
)

// ===== Tests =====

var _ = Describe("Pruning and signals", func() {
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

	// keys adds n answers that are as old as age.
	keys := func(n int, age string) {
		GinkgoHelper()
		testutil.Run(ctx, db, fmt.Sprintf(`INSERT INTO idempotency (tenant, key, request_hash, status_code, response, created_at)
SELECT '%s', gen_random_uuid(), sha256(''), 422, '{}', now() - interval '%s' FROM generate_series(1, %d)`, age, age, n))
	}
	left := func() []string {
		GinkgoHelper()
		return testutil.List(ctx, db, "SELECT tenant || ': ' || count(*) FROM idempotency GROUP BY tenant ORDER BY tenant")
	}
	// refuse makes every DELETE of old keys fail with code.
	refuse := func(code string) {
		GinkgoHelper()
		testutil.Run(ctx, db, `CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'broken by a test' USING ERRCODE = '`+code+`'; END $$;
CREATE TRIGGER t BEFORE DELETE ON idempotency EXECUTE FUNCTION f()`)
	}
	often := func(every time.Duration) limits { l := designLimits(); l.pruneEvery = every; return l }
	beginning := func(lines []string, with string) int {
		n := 0
		for _, line := range lines {
			if strings.HasPrefix(line, with) {
				n++
			}
		}
		return n
	}

	// ===== PHASE 1: Core Operations =====
	Describe("Phase 1: Core Operations", func() {
		It("deletes keys that are older than 720 hours, 1,000 at a time, right after the start", func() {
			keys(2100, "720 hours 1 minute")
			keys(3, "719 hours 59 minutes")
			c := configOf(name)
			r := newRecorder(&c)
			w := started(ctx, c, designLimits())
			Eventually(ctx, left).Should(Equal([]string{"719 hours 59 minutes: 3"}))
			Expect(w.Stop(ctx)).To(Succeed())
			lines, _, spans := r.all()
			Expect(lines).To(HaveExactElements(HavePrefix("INFO the writer has started"), "DEBUG old keys are deleted [cell 17 keys 1000]",
				"DEBUG old keys are deleted [cell 17 keys 1000]", "DEBUG old keys are deleted [cell 17 keys 100]", HavePrefix("INFO the writer has stopped")))
			Expect(spans).To(ContainElement("writer.prune ok 17A"))
		})

		It("looks for old keys again after its interval, and not before", func() {
			c := configOf(name)
			r := newRecorder(&c)
			w := started(ctx, c, often(400*time.Millisecond))
			Eventually(ctx, func() int { lines, _, _ := r.all(); return beginning(lines, "DEBUG old keys are deleted") }).
				WithPolling(time.Millisecond).Should(Equal(1))
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal("201"))
			keys(1, "721 hours")
			Consistently(left, 200*time.Millisecond).Should(ContainElement("721 hours: 1"))
			Eventually(ctx, left).Should(Equal([]string{"bank-a: 1"}))
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal("201"))
			Expect(problems(ctx, db)).To(BeEmpty())
		})

		It("answers waiting requests first", func() {
			w := &Writer{limits: designLimits(), queue: newQueue(2), stopping: make(chan struct{})}
			got, ok := w.next()
			Expect(ok).To(BeTrue())
			Expect(got).To(BeEmpty())
			waiting := items(transfer(alice, bob, 1))
			Expect(w.queue.put(waiting[0])).To(Succeed())
			got, ok = w.next()
			Expect(ok).To(BeTrue())
			Expect(got).To(Equal(waiting))
			close(w.stopping)
			Expect(w.queue.put(items(transfer(alice, bob, 1))[0])).To(Succeed())
			_, ok = w.next()
			Expect(ok).To(BeFalse())
		})
	})

	// ===== PHASE 2: Error Cases =====
	Describe("Phase 2: Error Cases", func() {
		It("goes on when the deletion fails, however often", func() {
			refuse("57014")
			c := configOf(name)
			r := newRecorder(&c)
			w := started(ctx, c, often(10*time.Millisecond))
			Eventually(ctx, func() int { lines, _, _ := r.all(); return beginning(lines, "WARN old keys weren't deleted") }).Should(BeNumerically(">", 4))
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal("201"))
			Expect(w.Err()).NotTo(HaveOccurred())
		})

		It("waits for its interval after a deletion that failed", func() {
			refuse("57014")
			c := configOf(name)
			r := newRecorder(&c)
			started(ctx, c, designLimits())
			failed := func() int { lines, _, _ := r.all(); return beginning(lines, "WARN old keys weren't deleted") }
			Eventually(ctx, failed).Should(Equal(1))
			Consistently(failed, 200*time.Millisecond).Should(Equal(1))
		})

		It("waits for a late commit, whatever became of the time of its statements", func() {
			keys(1, "721 hours")
			c := configOf(name)
			deleted, late := false, false
			watch(c, func(sent string) error {
				deleted = deleted || strings.Contains(sent, "DELETE FROM idempotency")
				if deleted && !late && isCommit(sent) {
					late = true
					time.Sleep(700 * time.Millisecond)
				}
				return nil
			})
			l := designLimits()
			l.statements = 400 * time.Millisecond
			w := started(ctx, c, l)
			Eventually(ctx, left).Should(BeEmpty())
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal("201"))
		})

		It("doesn't end the count of failed batches", func() {
			// ===== STEP 1: Refuse Every Posting =====
			testutil.Run(ctx, db, `CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'broken by a test' USING ERRCODE = '53100'; END $$;
CREATE TRIGGER t BEFORE INSERT ON entries EXECUTE FUNCTION f()`)
			c := configOf(name)
			r := newRecorder(&c)
			w := started(ctx, c, often(5*time.Millisecond))

			// ===== STEP 2: Fail With a Deletion Between =====
			deleted := func() int { lines, _, _ := r.all(); return beginning(lines, "DEBUG old keys are deleted") }
			for range 3 {
				Expect(w.Err()).NotTo(HaveOccurred())
				Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal(ErrUnavailable.Error()))
				n := deleted()
				Eventually(ctx, func() bool { return deleted() > n+1 || w.Err() != nil }).Should(BeTrue())
			}
			Expect(w.Err()).To(MatchError(ErrFailing))
		})

		It("gives a deletion up when nobody answers, and posts on another connection", func() {
			c := configOf(name)
			var dials atomic.Int64
			var quiet atomic.Bool
			c.Connection.AfterNetConnect = afterConnect(func(n net.Conn) net.Conn {
				if dials.Add(1) > 1 {
					return n
				}
				return wire{mute{n, &quiet}, onFirst("DELETE FROM idempotency", func() error { quiet.Store(true); return nil })}
			})
			l := designLimits()
			l.statements = 300 * time.Millisecond
			w := started(ctx, c, l)
			Eventually(ctx, quiet.Load).Should(BeTrue())
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal("201"))
			Expect(dials.Load()).To(Equal(int64(2)))
		})

		It("ends with an error that can't go away", func() {
			refuse("42501")
			w := started(ctx, configOf(name), designLimits())
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(MatchError(ErrRefused))
		})

		It("ends when a newer writer has started, also without a request", func() {
			w := started(ctx, configOf(name), often(20*time.Millisecond))
			started(ctx, configOf(name), designLimits())
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(MatchError(ErrFenced))
		})

		It("ends when it doesn't know what became of the commit", func() {
			keys(1, "721 hours")
			c := configOf(name)
			deleted := false
			watch(c, func(sent string) error {
				deleted = deleted || strings.Contains(sent, "DELETE FROM idempotency")
				if deleted && isCommit(sent) {
					return errNetwork
				}
				return nil
			})
			w := started(ctx, c, designLimits())
			Eventually(ctx, w.Done()).Should(BeClosed())
			Expect(w.Err()).To(MatchError(ErrCommit))
			Expect(left()).To(Equal([]string{"721 hours: 1"}))
		})
	})

	// ===== PHASE 3: Signals =====
	Describe("Phase 3: Signals", func() {
		It("measures a posting from its arrival, and a batch from its start", func() {
			testutil.Run(ctx, db, `CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(0.1); RETURN NULL; END $$;
CREATE TRIGGER t BEFORE INSERT ON idempotency EXECUTE FUNCTION f()`)
			c := configOf(name)
			r := newRecorder(&c)
			l := designLimits()
			l.gather = 400 * time.Millisecond
			w := started(ctx, c, l)
			Expect(one(ctx, w, transfer(alice, bob, 1))).To(Equal("201"))
			Expect(r.last("posting_seconds")).To(BeNumerically("~", 600*time.Millisecond, 100*time.Millisecond))
			Expect(r.last("batch_commit_seconds")).To(BeNumerically("~", 200*time.Millisecond, 100*time.Millisecond))
		})

		It("counts what happened, and never names a customer, an account or an amount", func() {
			// ===== STEP 1: Let Everything Happen =====
			c := configOf(name)
			r := newRecorder(&c)
			w := started(ctx, c, gathering())
			yes := transfer(alice, bob, 4321)
			another := yes // Uses the key again, and isn't a repeat
			another.Transfer.Amount.Minor = 9998
			Expect(said(together(ctx, w, yes, yes, another, transfer(alice, bob, 9999))...)).To(Equal([]string{"201", "201 again", "422 key_reused", "422 insufficient_funds"}))
			wrong := yes
			wrong.Actor = "\x00"
			Expect(one(ctx, w, wrong)).To(ContainSubstring("actor has a zero byte"))
			testutil.Run(ctx, db, "UPDATE cell_counters SET last = 9 WHERE name = 'seq'")
			Expect(one(ctx, w, transfer(alice, bob, 4321))).To(Equal(ErrUnavailable.Error()))
			Eventually(ctx, w.Done()).Should(BeClosed())

			// ===== STEP 2: Compare =====
			lines, counts, spans := r.all()
			Expect(counts).To(Equal([]string{"batch_commit_seconds map[cell:17 location:A]", "batch_refused_total map[cell:17 location:A]",
				"idempotent_replay_total map[cell:17 location:A]", "posting_seconds map[cell:17 location:A]"}))
			for _, metric := range []string{"batch_commit_seconds", "batch_refused_total", "idempotent_replay_total", "posting_seconds"} {
				Expect(r.count(metric)).To(Equal(1), metric)
			}
			Expect(spans).To(Equal([]string{"writer.Start ok 17A", "writer.Submit error 17A", "writer.batch error 17A", "writer.batch ok 17A", "writer.prune ok 17A"}))
			Expect(lines).To(ContainElements(HavePrefix("INFO the writer has started [cell 17 epoch 1 seq 0]"), HavePrefix("DEBUG a request got no answer [cell 17 error "),
				HavePrefix("ERROR the writer has ended by itself [cell 17 error ")))
			Expect(strings.Join(lines, "\n")).NotTo(MatchRegexp("alice|bob|bank-a|2170000|4321|999[89]|actor-1"))
		})
	})
})
