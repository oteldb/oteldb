package logqlengine

import (
	"context"
	"fmt"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/oteldb/oteldb/internal/iterators"
	"github.com/oteldb/oteldb/internal/logql"
	"github.com/oteldb/oteldb/internal/logql/logqlengine/logqlabels"
	"github.com/oteldb/oteldb/internal/logql/logqlengine/logqlmetric"
	"github.com/oteldb/oteldb/internal/otelstorage"
)

type repoCountEntries []Entry

func (repoCountEntries) Traverse(NodeVisitor) error { return nil }

func (entries repoCountEntries) EvalPipeline(context.Context, EvalParams) (EntryIterator, error) {
	return iterators.Slice([]Entry(entries)), nil
}

func BenchmarkGroupedLogCount(b *testing.B) {
	const (
		rows  = 200_000
		repos = 1_000
	)
	start := time.Unix(1_700_000_000, 0)
	params := MetricParams{Start: start.Add(time.Hour), End: start.Add(time.Hour)}
	repoNames := make([]pcommon.Value, repos)
	for i := range repoNames {
		repoNames[i] = pcommon.NewValueStr(fmt.Sprintf("project/%d", i))
	}
	entries := make(repoCountEntries, rows)
	for i := range entries {
		set := logqlabels.NewLabelSet()
		set.Set("github_event_id", pcommon.NewValueInt(int64(i)))
		set.Set("repo_name", repoNames[i%repos])
		set.Set("service_name", pcommon.NewValueStr("gh-archive"))
		entries[i] = Entry{Timestamp: otelstorage.NewTimestampFromTime(start.Add(time.Duration(i+1) * time.Millisecond)), Set: set}
	}
	expr := &logql.RangeAggregationExpr{Op: logql.RangeOpCount, Range: logql.LogRangeExpr{Range: time.Hour}}
	for _, variant := range []struct {
		name    string
		grouped bool
	}{
		{name: "separate", grouped: false},
		{name: "fused", grouped: true},
	} {
		b.Run(variant.name, func(b *testing.B) {
			node := &VectorAggregation{
				Input:        &RangeAggregation{Input: &SamplingNode{Input: entries, Expr: expr}, Expr: expr},
				Expr:         &logql.VectorAggregationExpr{Op: logql.VectorOpSum, Grouping: &logql.Grouping{Labels: []logql.Label{"repo_name"}}},
				groupedCount: variant.grouped,
			}
			b.ReportAllocs()
			for b.Loop() {
				it, err := node.EvalMetric(b.Context(), params)
				if err != nil {
					b.Fatal(err)
				}
				var step logqlmetric.Step
				if !it.Next(&step) || len(step.Samples) != repos {
					b.Fatalf("expected %d repo counts, got %d: %v", repos, len(step.Samples), it.Err())
				}
				if err := it.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
