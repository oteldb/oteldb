package logqlengine

import (
	"context"
	"slices"
	"time"

	"github.com/oteldb/oteldb/internal/logql"
	"github.com/oteldb/oteldb/internal/logql/logqlengine/logqlmetric"
)

// planGroupedCount allows early label projection when the remaining operators only rank the
// final samples. Other consumers can use the labels kept internally by vector aggregation.
func planGroupedCount(root MetricNode) {
	for {
		n, ok := root.(*VectorAggregation)
		if !ok {
			return
		}
		switch n.Expr.Op {
		case logql.VectorOpSum:
			n.groupedCount = true
			return
		case logql.VectorOpTopk, logql.VectorOpBottomk, logql.VectorOpSort, logql.VectorOpSortDesc:
			if n.Expr.Grouping != nil {
				return
			}
			root = n.Input
		default:
			return
		}
	}
}

func rangeEvaluationBounds(params MetricParams, qrange logql.LogRangeExpr) (start, end time.Time) {
	start, end = params.Start, params.End
	if o := qrange.Offset; o != nil {
		start = start.Add(-o.Duration)
		end = end.Add(-o.Duration)
	}
	return start, end
}

func (n *VectorAggregation) evalGroupedCount(ctx context.Context, params MetricParams) (_ StepIterator, used bool, _ error) {
	if n.Expr.Op != logql.VectorOpSum {
		return nil, false, nil
	}
	by := []logql.Label{}
	if g := n.Expr.Grouping; g != nil {
		if g.Without || len(g.Labels) == 0 {
			return nil, false, nil
		}
		by = slices.Clone(g.Labels)
		slices.Sort(by)
		by = slices.Compact(by)
	}
	rn, ok := n.Input.(*RangeAggregation)
	if !ok || rn.Expr.Op != logql.RangeOpCount || rn.Expr.Grouping != nil || rn.Expr.Range.Unwrap != nil {
		return nil, false, nil
	}
	sampler, ok := rn.Input.(*SamplingNode)
	if !ok {
		// Storage can already supply bucketed counts for some selectors.
		return nil, false, nil
	}

	// The outer sum can count all surviving rows directly under its final grouping.
	qrange := rn.Expr.Range
	start, end := rangeEvaluationBounds(params, qrange)
	eval := EvalParams{
		Start:                start.Add(-qrange.Range),
		End:                  end,
		Step:                 params.Step,
		Direction:            DirectionForward,
		Limit:                -1,
		BodyProjectionLabels: bodyProjectionLabels(sampler.Input, by),
	}
	if start.Equal(end) {
		if iter, used, err := evalColumnCount(ctx, sampler.Input, eval, by); used {
			return iter, true, err
		}
	}
	iter, err := sampler.evalSample(ctx, eval, by)
	if err != nil {
		return nil, true, err
	}
	return logqlmetric.CountOverTimeSteps(iter, start, end, params.Step, qrange.Range), true, nil
}
