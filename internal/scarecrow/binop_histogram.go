package scarecrow

import (
	"context"
	"math"
	"time"

	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
)

func hasBitwise(expr parser.Expr) bool {
	found := false
	parser.Inspect(expr, func(n parser.Node, _ []parser.Node) error {
		if binary, ok := n.(*parser.BinaryExpr); ok && isBitwise(binary.Op) {
			found = true
		}
		return nil
	})
	return found
}

// Native histograms require upstream's sample type and vector matching semantics.
func (q *query) execBitwiseWithHistograms(ctx context.Context) *promql.Result {
	opts := q.engine.opts
	remaining := math.MaxInt
	if opts.MaxSamples > 0 {
		left := int64(opts.MaxSamples) - q.budget.Used()
		if left <= 0 {
			return &promql.Result{Err: promql.ErrTooManySamples("query execution")}
		}
		remaining = int(left)
	}
	engine := promql.NewEngine(promql.EngineOpts{
		MaxSamples:           remaining,
		Timeout:              time.Duration(math.MaxInt64),
		LookbackDelta:        q.lookback,
		EnableAtModifier:     opts.EnableAtModifier,
		EnableNegativeOffset: opts.EnableNegativeOffset,
		Parser:               parser.NewParser(opts.Parser),
		NoStepSubqueryIntervalFn: func(int64) int64 {
			return opts.NoStepSubqueryInterval.Milliseconds()
		},
	})
	queryOpts := promql.NewPrometheusQueryOpts(false, q.lookback, nil)
	var ref promql.Query
	var err error
	if q.instant() {
		ref, err = engine.NewInstantQuery(ctx, q.queryable, queryOpts, q.text, q.start)
	} else {
		ref, err = engine.NewRangeQuery(ctx, q.queryable, queryOpts, q.text, q.start, q.end, q.interval)
	}
	if err != nil {
		return &promql.Result{Err: queryContextErr(ctx, err)}
	}
	q.reference = ref
	return ref.Exec(ctx)
}
