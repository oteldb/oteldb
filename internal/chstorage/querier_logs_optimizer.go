package chstorage

import (
	"context"
	"slices"

	"github.com/go-faster/sdk/zctx"
	"go.uber.org/zap"

	"github.com/oteldb/oteldb/internal/logql"
	"github.com/oteldb/oteldb/internal/logql/logqlengine"
)

// ClickhouseOptimizer replaces LogQL engine execution
// nodes with optimzied Clickhouse queries.
type ClickhouseOptimizer struct{}

var _ logqlengine.Optimizer = (*ClickhouseOptimizer)(nil)

// Name returns optimizer name.
func (o *ClickhouseOptimizer) Name() string {
	return "ClickhouseOptimizer"
}

var nopLogger = zap.NewNop()

// Optimize implements [Optimizer].
func (o *ClickhouseOptimizer) Optimize(ctx context.Context, q logqlengine.Query) (logqlengine.Query, error) {
	lg := nopLogger
	if logqlengine.IsExplainQuery(ctx) {
		lg = zctx.From(ctx).With(
			zap.String("optimizer", o.Name()),
		)
	}

	switch q := q.(type) {
	case *logqlengine.LogQuery:
		q.Root = o.optimizePipeline(q.Root, lg)
	case *logqlengine.MetricQuery:
		if err := logqlengine.VisitNode(q.Root, func(n *logqlengine.SamplingNode) error {
			n.Input = o.optimizePipeline(n.Input, lg)
			return nil
		}); err != nil {
			return nil, err
		}
		q.Root = o.optimizeSampling(q.Root, lg)
	}
	return q, nil
}

func (o *ClickhouseOptimizer) optimizeSampling(n logqlengine.MetricNode, lg *zap.Logger) logqlengine.MetricNode {
	switch n := n.(type) {
	case *logqlengine.VectorAggregation:
		// The offloaded SQL query always computes a per-(step, group) SUM of
		// raw samples. Summing per-stream count_over_time/bytes_over_time
		// values grouped by the outer labels is equivalent to summing the
		// raw samples directly under those labels, so offload is safe for
		// `sum by(...)`. It is NOT safe for avg/min/max/count/stddev/stdvar:
		// those aren't associative across the regrouping from per-stream
		// values to per-outer-label values (e.g. avg-of-sums != avg of the
		// raw per-stream values unless every group has the same number of
		// underlying streams), and bottomk/topk/sort/sortDesc need the full
		// per-stream series, not a pre-summed one.
		if n.Expr.Op != logql.VectorOpSum {
			return n
		}

		labels, ok := getGroupByLabels(n.Expr.Grouping)
		if !ok {
			return n
		}

		rn, ok := n.Input.(*logqlengine.RangeAggregation)
		if !ok {
			return n
		}
		n.Input = o.buildRangeAggregationSampling(rn, labels, lg)

		return n
	case *logqlengine.LabelReplace:
		n.Input = o.optimizeSampling(n.Input, lg)
		return n
	case *logqlengine.LiteralBinOp:
		n.Input = o.optimizeSampling(n.Input, lg)
		return n
	case *logqlengine.BinOp:
		n.Left = o.optimizeSampling(n.Left, lg)
		n.Right = o.optimizeSampling(n.Right, lg)
		return n
	default:
		return n
	}
}

func (o *ClickhouseOptimizer) buildRangeAggregationSampling(n *logqlengine.RangeAggregation, grouping []logql.Label, lg *zap.Logger) logqlengine.MetricNode {
	if g := n.Expr.Grouping; g != nil {
		return n
	}

	sampleNode, ok := n.Input.(*logqlengine.SamplingNode)
	if !ok {
		return n
	}

	// If it is possible to offload the pipeline to Clickhouse entirely
	// preceding optimizer should replace node with [InputNode].
	pipelineNode, ok := sampleNode.Input.(*InputNode)
	if !ok {
		return n
	}

	op, ok := getSamplingOp(n.Expr)
	if !ok {
		return n
	}

	if ce := lg.Check(zap.DebugLevel, "Sampling could be offloaded to Clickhouse"); ce != nil {
		ce.Write(
			zap.Stringer("sampling_op", op),
			zap.Stringers("grouping_labels", grouping),
		)
	}
	n.Input = &SamplingNode{
		Sel:            pipelineNode.Sel,
		Sampling:       op,
		GroupingLabels: grouping,
		q:              pipelineNode.q,
	}
	return n
}

func getGroupByLabels(g *logql.Grouping) ([]logql.Label, bool) {
	if g == nil || g.Without || len(g.Labels) == 0 {
		return nil, false
	}
	return g.Labels, true
}

func getSamplingOp(e *logql.RangeAggregationExpr) (SamplingOp, bool) {
	if er := e.Range; er.Unwrap != nil || er.Offset != nil {
		return 0, false
	}
	switch e.Op {
	case logql.RangeOpCount, logql.RangeOpRate:
		return CountSampling, true
	case logql.RangeOpBytes, logql.RangeOpBytesRate:
		return BytesSampling, true
	default:
		return 0, false
	}
}

func (o *ClickhouseOptimizer) optimizePipeline(n logqlengine.PipelineNode, lg *zap.Logger) logqlengine.PipelineNode {
	pn, ok := n.(*logqlengine.ProcessorNode)
	if !ok {
		return n
	}

	sn, ok := pn.Input.(*InputNode)
	if !ok {
		// NOTE(tdakkota): this should not happen as long
		// 	as there is only one possible node made by storage.
		return n
	}

	sn.Sel.Line = o.offloadLineFilters(pn.Pipeline)
	if f := sn.Sel.Line; len(f) > 0 {
		if ce := lg.Check(zap.DebugLevel, "Offloading line filters"); ce != nil {
			ce.Write(zap.Stringers("line_filters", f))
		}
	}

	sn.Sel.PipelineLabels = o.offloadLabelFilters(pn.Pipeline)
	if f := sn.Sel.PipelineLabels; len(f) > 0 {
		if ce := lg.Check(zap.DebugLevel, "Offloading pipeline label filters"); ce != nil {
			ce.Write(zap.Stringers("pipeline_labels", f))
		}
	}

	offloaded := len(sn.Sel.Line) + len(sn.Sel.PipelineLabels)
	// Replace original node with [InputNode], since we can execute filtering entirely in
	// Clickhouse.
	if len(pn.Pipeline) == offloaded && !pn.EnableOTELAdapter {
		lg.Debug("Pipeline could be fully offloaded to Clickhouse",
			zap.Stringer("selector", logql.Selector{Matchers: sn.Sel.Labels}),
		)
		return sn
	}
	return n
}

func (o *ClickhouseOptimizer) offloadLabelFilters(pipeline []logql.PipelineStage) (filters []logql.LabelPredicate) {
	labels := make(map[logql.Label]struct{}, 4)
nextStage:
	for i, stage := range pipeline {
		f, ok := stage.(*logql.LabelFilter)
		if !ok {
			continue
		}

		// Collect labels that predicate matches.
		clear(labels)
		if !o.collectPredicateLabels(labels, f.Pred) {
			continue
		}

		// Ensure that any stage before filter does not affect labels
		// that predicates matches.
		for label := range labels {
			if slices.ContainsFunc(pipeline[:i], func(stage logql.PipelineStage) bool {
				return logql.PipelineStageEffects(stage)&logql.StageOrderDependent != 0 || logql.StageAffectsLabel(stage, label)
			}) {
				continue nextStage
			}
		}

		filters = append(filters, f.Pred)
	}
	return filters
}

func (o *ClickhouseOptimizer) collectPredicateLabels(labels map[logql.Label]struct{}, pred logql.LabelPredicate) bool {
	pred = logql.UnparenLabelPredicate(pred)

	switch pred := pred.(type) {
	case *logql.LabelPredicateBinOp:
		switch pred.Op {
		case logql.OpAnd, logql.OpOr:
		default:
			return false
		}
		return o.collectPredicateLabels(labels, pred.Left) &&
			o.collectPredicateLabels(labels, pred.Right)
	case *logql.LabelMatcher:
		labels[pred.Label] = struct{}{}
		return true
	default:
		return false
	}
}

func (o *ClickhouseOptimizer) offloadLineFilters(pipeline []logql.PipelineStage) (line []logql.LineFilter) {
	for _, stage := range pipeline {
		if logql.PipelineStageEffects(stage)&(logql.StageWritesBody|logql.StageOrderDependent) != 0 {
			break
		}
		if filter, ok := stage.(*logql.LineFilter); ok && o.canOffloadLineFilter(filter) {
			line = append(line, *filter)
		}
	}
	return line
}

func (o *ClickhouseOptimizer) canOffloadLineFilter(lf *logql.LineFilter) bool {
	switch lf.Op {
	case logql.OpPattern, logql.OpNotPattern:
		return false
	}
	if lf.By.IP {
		return false
	}
	for _, by := range lf.Or {
		if by.IP {
			return false
		}
	}
	return true
}
