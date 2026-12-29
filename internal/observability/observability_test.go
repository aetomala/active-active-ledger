package observability_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/aetomala/active-active-ledger/internal/observability"
)

// ===== Values =====

// traceKey is the key of a value in a context. It is suitable for showing that a
// logger passes the context on. It is an empty type, so it is safe for
// concurrent use.
type traceKey struct{}

// contextHandler is a slog.Handler that adds the trace of the context to each
// line. It is suitable for showing that a logger passes the context on. It is
// safe for concurrent use as far as the handler inside is.
type contextHandler struct {
	slog.Handler // Writes the line
}

// Handle adds the trace of ctx, if there is one, and writes the line. It has the
// errors of the handler inside.
func (h contextHandler) Handle(ctx context.Context, r slog.Record) error {
	if v, ok := ctx.Value(traceKey{}).(string); ok {
		r.AddAttrs(slog.String("trace", v))
	}
	return h.Handler.Handle(ctx, r)
}

// WithAttrs returns a contextHandler whose lines have attrs.
func (h contextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return contextHandler{h.Handler.WithAttrs(attrs)}
}

// ===== Tests =====

var _ = Describe("SlogLogger", func() {
	var (
		ctx context.Context
		out *bytes.Buffer // What was logged
		sut *observability.SlogLogger
	)

	BeforeEach(func() {
		ctx = context.WithValue(context.Background(), traceKey{}, "t1")
		out = new(bytes.Buffer)
		handler := slog.NewTextHandler(out, &slog.HandlerOptions{
			Level: slog.LevelDebug,
			ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
				if a.Key == slog.TimeKey {
					return slog.Attr{}
				}
				return a
			},
		})
		var err error
		sut, err = observability.NewSlogLogger(slog.New(contextHandler{handler}))
		Expect(err).NotTo(HaveOccurred())
	})

	// ===== PHASE 1: Constructor and Initialization =====
	Describe("Phase 1: Constructor and Initialization", func() {
		It("refuses a missing logger", func() {
			l, err := observability.NewSlogLogger(nil)
			Expect(err).To(BeIdenticalTo(observability.ErrNoLogger))
			Expect(l).To(BeNil())
		})
	})

	// ===== PHASE 2: Core Operations =====
	Describe("Phase 2: Core Operations", func() {
		DescribeTable("writes the level, the message, the values and the trace", func(log func(observability.Logger), line string) {
			log(sut)
			Expect(out.String()).To(Equal(line))
		},
			Entry("for Debug", func(l observability.Logger) { l.Debug(ctx, "m", "k", 1, "l", 2, "odd") }, "level=DEBUG msg=m k=1 l=2 !BADKEY=odd trace=t1\n"),
			Entry("for Info", func(l observability.Logger) { l.Info(ctx, "m", "k", 1, "l", 2, "odd") }, "level=INFO msg=m k=1 l=2 !BADKEY=odd trace=t1\n"),
			Entry("for Warn", func(l observability.Logger) { l.Warn(ctx, "m", "k", 1, "l", 2, "odd") }, "level=WARN msg=m k=1 l=2 !BADKEY=odd trace=t1\n"),
			Entry("for Error", func(l observability.Logger) { l.Error(ctx, "m", "k", 1, "l", 2, "odd") }, "level=ERROR msg=m k=1 l=2 !BADKEY=odd trace=t1\n"),
		)

		It("adds the values of With to every line, and leaves the first logger alone", func() {
			with := sut.With("cell", 17, "location", "a", "odd")
			with.Info(ctx, "a")
			with.Info(ctx, "b", "k", 1)
			sut.Info(ctx, "c")
			Expect(out.String()).To(Equal("level=INFO msg=a cell=17 location=a !BADKEY=odd trace=t1\nlevel=INFO msg=b cell=17 location=a !BADKEY=odd k=1 trace=t1\nlevel=INFO msg=c trace=t1\n"))
		})
	})
})

var _ = Describe("NoOp types", func() {
	// ===== PHASE 1: Core Operations =====
	Describe("Phase 1: Core Operations", func() {
		It("can be used without any setup, as the interfaces they stand for", func() {
			var (
				ctx                           = context.WithValue(context.Background(), traceKey{}, "t1")
				logger  observability.Logger  = observability.NoOpLogger{}
				metrics observability.Metrics = observability.NoOpMetrics{}
				tracer  observability.Tracer  = observability.NoOpTracer{}
			)

			logger.Debug(ctx, "m", "k", 1)
			logger.Info(ctx, "m", "k", 1)
			logger.Warn(ctx, "m", "k", 1)
			logger.Error(ctx, "m", "k", 1)
			Expect(logger.With("k", 1)).To(Equal(logger))

			metrics.IncrementCounter("n", nil)
			metrics.AddCounter("n", 1, nil)
			metrics.SetGauge("n", 1, nil)
			metrics.RecordHistogram("n", 1, nil)
			metrics.RecordDuration("n", time.Second, nil)

			got, span := tracer.Start(ctx, "s")
			Expect(got).To(BeIdenticalTo(ctx))
			span.SetStatus(observability.StatusError, "d")
			span.SetAttributes(map[string]string{"k": "v"})
			span.RecordError(errors.New("x"))
			span.End()
		})

		It("tell success and failure of a span apart", func() {
			Expect(observability.StatusOK).NotTo(Equal(observability.StatusError))
		})
	})
})
