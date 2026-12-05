package storagebackend

import (
	"bytes"
	"context"

	"github.com/oteldb/storage/index/bloom"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	siglog "github.com/oteldb/storage/signal/log"

	"github.com/oteldb/oteldb/internal/logql"
	"github.com/oteldb/oteldb/internal/logql/logqlengine"
	"github.com/oteldb/oteldb/internal/xregexp"
)

// LogQLOptimizer pushes eligible body and attribute filters to the storage fetch. Exact filters
// reduce materialization on both embedded and split storage. Required whole-word literals also
// allow the body Bloom to prune parts.
type LogQLOptimizer struct{}

var _ logqlengine.Optimizer = (*LogQLOptimizer)(nil)

// Name implements [logqlengine.Optimizer].
func (*LogQLOptimizer) Name() string { return "StorageLogQLOptimizer" }

// Optimize implements [logqlengine.Optimizer].
func (o *LogQLOptimizer) Optimize(_ context.Context, q logqlengine.Query) (logqlengine.Query, error) {
	switch q := q.(type) {
	case *logqlengine.LogQuery:
		o.optimizePipeline(q.Root)
	case *logqlengine.MetricQuery:
		if err := logqlengine.VisitNode(q.Root, func(n *logqlengine.SamplingNode) error {
			o.optimizePipeline(n.Input)
			return nil
		}); err != nil {
			return nil, err
		}
		q.Root = o.optimizeSampling(q.Root)
	}
	return q, nil
}

// optimizeSampling rewrites `sum [by (<level labels>)] (count_over_time|bytes_over_time(<bare
// selector>[w]))` to push the per-(step, level) bucketing into the columnar scan via
// [bucketSamplingNode]. Summing per-line count/bytes grouped by the outer labels equals summing the
// raw samples under those labels, so the offload is exact for `sum`. Severity-derived groups use
// columnar bucketing. Stream-only count groups can use the owner's per-stream aggregates.
func (o *LogQLOptimizer) optimizeSampling(n logqlengine.MetricNode) logqlengine.MetricNode {
	switch n := n.(type) {
	case *logqlengine.VectorAggregation:
		if n.Expr.Op != logql.VectorOpSum {
			return n
		}
		by, ok := sumGroupingLabels(n.Expr.Grouping)
		if !ok {
			return n
		}
		if rn, ok := n.Input.(*logqlengine.RangeAggregation); ok {
			o.offloadRangeAggregation(rn, by)
		}
		return n
	case *logqlengine.LabelReplace:
		n.Input = o.optimizeSampling(n.Input)
	case *logqlengine.LiteralBinOp:
		n.Input = o.optimizeSampling(n.Input)
	case *logqlengine.BinOp:
		n.Left = o.optimizeSampling(n.Left)
		n.Right = o.optimizeSampling(n.Right)
	}
	return n
}

// offloadRangeAggregation swaps a range-aggregation's generic sampling node for a bucketSamplingNode
// when the shape is offload-safe: a bare storage selector (no pipeline above), count/bytes sampling
// with no unwrap/offset, and no inner grouping (the outer sum's grouping is carried in by).
func (o *LogQLOptimizer) offloadRangeAggregation(rn *logqlengine.RangeAggregation, by []logql.Label) {
	if rn.Expr.Grouping != nil {
		return
	}
	op, ok := samplingOpFor(rn.Expr)
	if !ok || (op != countSampling && !levelGrouping(by)) {
		return
	}
	sn, ok := rn.Input.(*logqlengine.SamplingNode)
	if !ok {
		return
	}
	src := storageNode(sn.Input)
	if src == nil {
		return
	}
	rn.Input = &bucketSamplingNode{inner: sn, src: src, op: op, by: by}
}

// storageNode unwraps a sampling node's input to the underlying storage log node when nothing between
// them filters or transforms records: the bare node, or an empty (no-op) ProcessorNode around it.
// Returns nil if a pipeline stage sits in between (then the offload is unsafe and we fall back).
func storageNode(n logqlengine.PipelineNode) *logStreamNode {
	switch n := n.(type) {
	case *logStreamNode:
		return n
	case *logqlengine.ProcessorNode:
		if len(n.Pipeline) == 0 {
			if sn, ok := n.Input.(*logStreamNode); ok {
				return sn
			}
		}
	}
	return nil
}

// sumGroupingLabels returns the explicit grouping labels of a `sum [by (...)]`.
func sumGroupingLabels(g *logql.Grouping) ([]logql.Label, bool) {
	if g == nil {
		return nil, true
	}
	if g.Without || len(g.Labels) == 0 {
		return nil, false
	}
	return g.Labels, true
}

// samplingOpFor maps an offloadable range-aggregation to its per-line sample, or ok=false otherwise.
func samplingOpFor(e *logql.RangeAggregationExpr) (sampleOp, bool) {
	if e.Range.Unwrap != nil || e.Range.Offset != nil {
		return 0, false
	}
	switch e.Op {
	case logql.RangeOpCount, logql.RangeOpRate:
		return countSampling, true
	case logql.RangeOpBytes, logql.RangeOpBytesRate:
		return bytesSampling, true
	default:
		return 0, false
	}
}

// optimizePipeline attaches offloadable line-filter conditions to the storage log node wrapped by a
// ProcessorNode, if any.
func (o *LogQLOptimizer) optimizePipeline(n logqlengine.PipelineNode) {
	pn, ok := n.(*logqlengine.ProcessorNode)
	if !ok {
		return
	}
	sn, ok := pn.Input.(*logStreamNode)
	if !ok {
		return
	}
	if !pn.EnableOTELAdapter {
		sn.conditions = lineFilterConditions(pn.Pipeline)
	}
	sn.pipelineLabels = labelFilterMatchers(pn.Pipeline)
	sn.preparedPipeline = preparePipelineSelector(sn.pipelineLabels)
}

// labelFilterMatchers extracts conjunctive string-label filters before any stage that changes labels.
// The filters stay in the engine pipeline; streamFilters resolves safe stored keys and scopes.
func labelFilterMatchers(pipeline []logql.PipelineStage) (out []logql.LabelMatcher) {
	for _, stage := range pipeline {
		switch stage := stage.(type) {
		case *logql.LabelFilter:
			out = appendLabelMatchers(out, stage.Pred)
		case *logql.LineFilter, *logql.LineFormat, *logql.DecolorizeExpr:
			// These do not change the stored label set; keep scanning.
		default:
			// A parser, label_format, drop/keep, distinct, or unknown stage may change labels, so a
			// later filter could reference a derived label. Stop offloading here.
			return out
		}
	}
	return out
}

func appendLabelMatchers(dst []logql.LabelMatcher, pred logql.LabelPredicate) []logql.LabelMatcher {
	switch pred := logql.UnparenLabelPredicate(pred).(type) {
	case *logql.LabelMatcher:
		switch pred.Op {
		case logql.OpEq, logql.OpNotEq, logql.OpRe, logql.OpNotRe:
			return append(dst, *pred)
		}
	case *logql.LabelPredicateBinOp:
		if pred.Op == logql.OpAnd {
			dst = appendLabelMatchers(dst, pred.Left)
			return appendLabelMatchers(dst, pred.Right)
		}
	}
	return dst
}

// lineFilterConditions builds storage fetch conditions from the leading offloadable line filters of
// a pipeline. It stops at the first stage that may rewrite the line, after which earlier-derived
// conditions no longer hold for the modified line.
func lineFilterConditions(pipeline []logql.PipelineStage) (conds []fetch.Condition) {
stageLoop:
	for _, stage := range pipeline {
		switch stage := stage.(type) {
		case *logql.LineFilter:
			c, ok := lineFilterCondition(stage)
			if !ok {
				continue
			}
			conds = append(conds, c)
		case *logql.JSONExpressionParser,
			*logql.LogfmtExpressionParser,
			*logql.RegexpLabelParser,
			*logql.PatternLabelParser,
			*logql.LabelFilter,
			*logql.LabelFormatExpr,
			*logql.DropLabelsExpr,
			*logql.KeepLabelsExpr:
			// These stages parse or filter labels but do not rewrite the line; keep scanning.
		default:
			// A stage can rewrite the line or depend on earlier rows, as distinct does.
			break stageLoop
		}
	}
	return conds
}

// lineFilterCondition lowers a substring or regexp filter to an exact body comparison.
// Positive filters also carry safe Bloom hints from required literals when available.
func lineFilterCondition(lf *logql.LineFilter) (fetch.Condition, bool) {
	if len(lf.Or) > 0 || lf.By.IP {
		return fetch.Condition{}, false
	}

	text := &fetch.TextPredicate{Value: lf.By.Value}
	condition := fetch.Condition{Column: siglog.ColBody, PhysicalColumn: true, Text: text}
	switch lf.Op {
	case logql.OpEq, logql.OpNotEq:
		if lf.Op == logql.OpEq && lf.By.Value == "" {
			return fetch.Condition{}, false
		}
		text.Op, text.Negate = fetch.TextContains, lf.Op == logql.OpNotEq
		needle := []byte(lf.By.Value)
		condition.Match = func(v signal.Value) bool { return bytes.Contains(valueBytes(v), needle) != text.Negate }
		if !text.Negate {
			// Substring matching leaves both edges unpinned.
			condition.Tokens = bloom.SafeTokens(nil, needle, false, false)
		}
	case logql.OpRe, logql.OpNotRe:
		re := lf.By.Re
		if re == nil {
			return fetch.Condition{}, false
		}
		text.Op, text.Value, text.Negate = fetch.TextRegexp, re.String(), lf.Op == logql.OpNotRe
		condition.Match = func(v signal.Value) bool { return re.Match(valueBytes(v)) != text.Negate }
		if !text.Negate {
			condition.AnyEqual = finiteRegexpValues(re.String())
			if len(condition.AnyEqual) > 0 {
				// This finite language is already enforced by the peer's equality set.
				condition.Text = nil
			}
			for lit := range xregexp.BoundedLiterals(re.String()) {
				condition.Tokens = bloom.SafeTokens(condition.Tokens, []byte(lit.Text), lit.LeftPinned, lit.RightPinned)
			}
		}
	default:
		return fetch.Condition{}, false
	}
	return condition, true
}

// valueBytes returns the raw bytes of a string/bytes column value.
func valueBytes(v signal.Value) []byte {
	if b := v.Str(); b != nil {
		return b
	}
	return v.Bytes()
}
