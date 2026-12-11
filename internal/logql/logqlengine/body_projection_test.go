package logqlengine

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/oteldb/internal/logql"
)

func TestBodyProjectionLabels(t *testing.T) {
	t.Parallel()

	json := &logql.JSONExpressionParser{Exprs: []logql.LabelExtractionExpr{{Label: "repo", Expr: "repo.name"}}}
	filter := &logql.LabelFilter{Pred: &logql.LabelMatcher{Op: logql.OpNotEq, Label: "other"}}
	errorDetails := &logql.LabelFilter{Pred: &logql.LabelMatcher{Op: logql.OpNotEq, Label: logql.ErrorDetailsLabel}}
	for _, tt := range []struct {
		name     string
		pipeline []logql.PipelineStage
		adapter  bool
		want     []logql.Label
	}{
		{name: "explicit JSON and label predicate", pipeline: []logql.PipelineStage{json, filter}, want: []logql.Label{"group", "other", "repo"}},
		{
			name:     "error details depends on stored error",
			pipeline: []logql.PipelineStage{json, errorDetails},
			want:     []logql.Label{logql.ErrorLabel, logql.ErrorDetailsLabel, "group", "repo"},
		},
		{name: "implicit JSON", pipeline: []logql.PipelineStage{&logql.JSONExpressionParser{}}},
		{name: "label template", pipeline: []logql.PipelineStage{json, &logql.LabelFormatExpr{}}},
		{name: "formatter consumes record labels", pipeline: []logql.PipelineStage{json}, adapter: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			n := &ProcessorNode{Pipeline: tt.pipeline, EnableOTELAdapter: tt.adapter}
			require.Equal(t, tt.want, bodyProjectionLabels(n, []logql.Label{"group"}))
		})
	}
}
