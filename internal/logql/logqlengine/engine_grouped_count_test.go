package logqlengine

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/oteldb/internal/logql"
)

func TestGroupedCountPlanning(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		wrap func(MetricNode) MetricNode
		want bool
	}{
		{
			name: "root sum",
			wrap: func(input MetricNode) MetricNode { return input },
			want: true,
		},
		{
			name: "ungrouped rank",
			wrap: func(input MetricNode) MetricNode {
				return &VectorAggregation{Input: input, Expr: &logql.VectorAggregationExpr{Op: logql.VectorOpTopk}}
			},
			want: true,
		},
		{
			name: "grouped rank",
			wrap: func(input MetricNode) MetricNode {
				return &VectorAggregation{
					Input: input,
					Expr:  &logql.VectorAggregationExpr{Op: logql.VectorOpTopk, Grouping: &logql.Grouping{Labels: []logql.Label{"job"}}},
				}
			},
		},
		{
			name: "label replacement",
			wrap: func(input MetricNode) MetricNode { return &LabelReplace{Input: input} },
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			node := &VectorAggregation{Expr: &logql.VectorAggregationExpr{Op: logql.VectorOpSum}}
			planGroupedCount(tt.wrap(node))
			require.Equal(t, tt.want, node.groupedCount)
		})
	}
}
