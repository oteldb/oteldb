package logqlengine

import (
	"slices"

	"github.com/oteldb/oteldb/internal/logql"
)

func bodyProjectionLabels(input PipelineNode, by []logql.Label) []logql.Label {
	n, ok := input.(*ProcessorNode)
	if !ok || n.EnableOTELAdapter || (n.Prefilter != nil && n.Prefilter != NopProcessor) {
		return nil
	}
	labels := slices.Clone(by)
	explicitJSON := false
	for _, stage := range n.Pipeline {
		switch stage := stage.(type) {
		case *logql.LineFilter:
		case *logql.JSONExpressionParser:
			if len(stage.Labels)+len(stage.Exprs) == 0 {
				return nil
			}
			explicitJSON = true
			// A missing JSON path leaves a stored label in place.
			labels = append(labels, stage.Labels...)
			for _, expr := range stage.Exprs {
				labels = append(labels, expr.Label)
			}
		case *logql.LabelFilter:
			m, ok := logql.UnparenLabelPredicate(stage.Pred).(*logql.LabelMatcher)
			if !ok {
				return nil
			}
			labels = append(labels, m.Label)
		default:
			return nil
		}
	}
	if !explicitJSON {
		return nil
	}
	if slices.Contains(labels, logql.ErrorDetailsLabel) {
		// An existing error label prevents the parser from replacing the error details.
		labels = append(labels, logql.ErrorLabel)
	}
	slices.Sort(labels)
	return slices.Compact(labels)
}
