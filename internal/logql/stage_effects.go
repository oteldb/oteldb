package logql

import (
	"slices"

	"github.com/oteldb/oteldb/internal/logql/logqlengine/logqlpattern"
)

// StageEffect describes the inputs a pipeline stage observes and the changes it may make.
type StageEffect uint8

const (
	StageReadsBody StageEffect = 1 << iota
	StageWritesBody
	StageReadsLabels
	StageWritesLabels
	StageFilters
	StageOrderDependent
)

// PipelineStageEffects includes all effects a stage can have, including parse errors and
// template calls. An unclassified stage conservatively has every effect.
func PipelineStageEffects(stage PipelineStage) StageEffect {
	switch stage := stage.(type) {
	case *LineFilter:
		return StageReadsBody | StageFilters
	case *JSONExpressionParser, *LogfmtExpressionParser:
		return StageReadsBody | StageReadsLabels | StageWritesLabels
	case *RegexpLabelParser, *PatternLabelParser:
		return StageReadsBody | StageWritesLabels
	case *UnpackLabelParser:
		return StageReadsBody | StageWritesBody | StageReadsLabels | StageWritesLabels
	case *LineFormat:
		return StageReadsBody | StageWritesBody | StageReadsLabels | StageWritesLabels
	case *DecolorizeExpr:
		return StageReadsBody | StageWritesBody
	case *LabelFilter:
		effects := StageReadsLabels | StageFilters
		if predicateMaySetError(stage.Pred) {
			effects |= StageWritesLabels
		}
		return effects
	case *LabelFormatExpr:
		effects := StageReadsLabels | StageWritesLabels
		if len(stage.Values) != 0 {
			effects |= StageReadsBody
		}
		return effects
	case *DropLabelsExpr, *KeepLabelsExpr:
		return StageReadsLabels | StageWritesLabels
	case *DistinctFilter:
		return StageReadsLabels | StageFilters | StageOrderDependent
	default:
		return StageReadsBody | StageWritesBody | StageReadsLabels | StageWritesLabels | StageFilters | StageOrderDependent
	}
}

// StageAffectsLabel reports whether a stage may set, remove or replace a named label.
func StageAffectsLabel(stage PipelineStage, label Label) bool {
	if PipelineStageEffects(stage)&StageWritesLabels == 0 {
		return false
	}
	isErrorLabel := label == ErrorLabel || label == ErrorDetailsLabel
	parserAffects := func(labels []Label, exprs []LabelExtractionExpr) bool {
		return isErrorLabel || len(labels)+len(exprs) == 0 || slices.Contains(labels, label) ||
			slices.ContainsFunc(exprs, func(e LabelExtractionExpr) bool { return e.Label == label })
	}
	switch stage := stage.(type) {
	case *JSONExpressionParser:
		return parserAffects(stage.Labels, stage.Exprs)
	case *LogfmtExpressionParser:
		return parserAffects(stage.Labels, stage.Exprs)
	case *RegexpLabelParser:
		for _, name := range stage.Mapping {
			if name == label {
				return true
			}
		}
		return false
	case *PatternLabelParser:
		return slices.ContainsFunc(stage.Pattern.Parts, func(p logqlpattern.Part) bool {
			return p.Type == logqlpattern.Capture && p.Value == string(label)
		})
	case *LineFormat, *LabelFilter:
		return isErrorLabel
	case *LabelFormatExpr:
		return len(stage.Values) > 0 && isErrorLabel ||
			slices.ContainsFunc(stage.Labels, func(e RenameLabel) bool { return e.From == label || e.To == label }) ||
			slices.ContainsFunc(stage.Values, func(e LabelTemplate) bool { return e.Label == label })
	default:
		return true
	}
}

func predicateMaySetError(pred LabelPredicate) bool {
	switch pred := UnparenLabelPredicate(pred).(type) {
	case *LabelPredicateBinOp:
		return predicateMaySetError(pred.Left) || predicateMaySetError(pred.Right)
	case *LabelMatcher:
		return false
	default:
		return true
	}
}
