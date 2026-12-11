package logqlengine

import (
	"slices"

	"github.com/oteldb/oteldb/internal/logql"
)

// planAttributeProjection limits a directly returned unwrapped aggregation to the labels it
// consumes. Other metric operators can observe labels beyond the grouping, so they keep the
// existing label set.
func planAttributeProjection(root MetricNode) {
	node, ok := root.(*RangeAggregation)
	if !ok {
		return
	}
	sample, ok := node.Input.(*SamplingNode)
	if !ok {
		return
	}
	expr := node.Expr
	group, unwrap := expr.Grouping, expr.Range.Unwrap
	if unwrap == nil || group == nil || group.Without || len(group.Labels) == 0 {
		return
	}
	names := append(slices.Clone(group.Labels), unwrap.Label)
	if input, ok := sample.Input.(*ProcessorNode); ok {
		if input.EnableOTELAdapter || (input.Prefilter != nil && input.Prefilter != NopProcessor) {
			return
		}
		for _, stage := range input.Pipeline {
			effects := logql.PipelineStageEffects(stage)
			if effects&logql.StageWritesLabels != 0 {
				return
			}
			if effects&logql.StageReadsLabels != 0 {
				filter, ok := stage.(*logql.LabelFilter)
				if !ok || !collectProjectionLabels(&names, filter.Pred) {
					return
				}
			}
		}
	}
	for _, predicate := range unwrap.Filters {
		names = append(names, predicate.Label)
	}
	slices.Sort(names)
	sample.inputLabels = slices.Compact(names)
	sample.groupLabels = slices.Clone(group.Labels)
	slices.Sort(sample.groupLabels)
	sample.groupLabels = slices.Compact(sample.groupLabels)
}

func collectProjectionLabels(dst *[]logql.Label, predicate logql.LabelPredicate) bool {
	switch p := logql.UnparenLabelPredicate(predicate).(type) {
	case *logql.LabelMatcher:
		*dst = append(*dst, p.Label)
		return true
	case *logql.LabelPredicateBinOp:
		return collectProjectionLabels(dst, p.Left) && collectProjectionLabels(dst, p.Right)
	default:
		return false
	}
}
