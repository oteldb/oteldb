package logqlengine

import (
	"github.com/oteldb/oteldb/internal/logql"
)

// stageKeepsEveryEntry reports whether a stage always emits its input row.
func stageKeepsEveryEntry(stage logql.PipelineStage) bool {
	return logql.PipelineStageEffects(stage)&logql.StageFilters == 0 || isEmptyContains(stage)
}

func isEmptyContains(stage logql.PipelineStage) bool {
	filter, ok := stage.(*logql.LineFilter)
	return ok && filter.Op == logql.OpEq && !filter.By.IP && filter.By.Value == "" && len(filter.Or) == 0
}

// keepsEveryEntry reports whether the node passes through every entry the input node yields: the
// prefilter is a no-op and no pipeline stage can drop. The OTEL adapter rewrites the line and never
// drops, so it does not affect the answer.
func (n *ProcessorNode) keepsEveryEntry() bool {
	if p := n.Prefilter; p != nil && p != Processor(NopProcessor) {
		return false
	}
	for _, stage := range n.Pipeline {
		if !stageKeepsEveryEntry(stage) {
			return false
		}
	}
	return true
}
