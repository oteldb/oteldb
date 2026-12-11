package storagebackend

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
	siglog "github.com/oteldb/storage/signal/log"

	"github.com/oteldb/oteldb/internal/logql"
	"github.com/oteldb/oteldb/internal/logql/logqlengine"
)

type columnBenchmarkSource struct {
	Source
	batches []*fetch.Batch
}

func (s *columnBenchmarkSource) WithQueryBudget(ctx context.Context) context.Context {
	if readbudget.From(ctx) != nil {
		return ctx
	}
	return readbudget.With(ctx, readbudget.New(2<<30))
}

func (s *columnBenchmarkSource) LogFetcher(...signal.TenantID) fetch.Fetcher { return s }

func (s *columnBenchmarkSource) LogKeys(context.Context, signal.TenantID, int64, int64) ([]storage.KeyInfo, error) {
	return []storage.KeyInfo{{Key: []byte("job"), Scope: storage.KeyScopeResource}}, nil
}

func (s *columnBenchmarkSource) Fetch(context.Context, fetch.Request) (fetch.Iterator, error) {
	return fetch.NewSliceIterator(s.batches), nil
}

type benchmarkRowQuerier struct{ *LogQuerier }

func (s benchmarkRowQuerier) Query(ctx context.Context, labels []logql.LabelMatcher) (logqlengine.PipelineNode, error) {
	node, err := s.LogQuerier.Query(ctx, labels)
	if err != nil {
		return nil, err
	}
	return struct {
		logqlengine.WindowedPipelineNode
	}{node.(*logStreamNode)}, nil
}

func BenchmarkColumnLogCount(b *testing.B) {
	const rows, batchRows = 16384, 96
	payload := strings.Repeat("metadata ", 256)
	end := time.Unix(1_700_000_000, 0)
	stored := signal.Attributes{{Key: []byte("github.event.id"), Value: signal.IntValue(1)}}.AppendHashInput(nil)
	var source columnBenchmarkSource
	for lo := 0; lo < rows; lo += batchRows {
		n := min(batchRows, rows-lo)
		body := make([][]byte, n)
		timestamps := make([]int64, n)
		attrs := make([][]byte, n)
		for i := range n {
			body[i] = fmt.Appendf(nil, `{"repo":{"name":"org/%d"},"payload":%q}`, (lo+i)%97, payload)
			timestamps[i] = end.Add(-time.Duration(rows-lo-i-1) * time.Microsecond).UnixNano()
			attrs[i] = stored
		}
		source.batches = append(source.batches, &fetch.Batch{
			Series:     signal.Series{Resource: signal.Resource{Attributes: signal.Attributes{{Key: []byte("job"), Value: signal.StringValue([]byte("archive"))}}}},
			Timestamps: timestamps,
			Columns: []fetch.NamedColumn{
				{Name: siglog.ColBody, Kind: fetch.KindBytes, Bytes: body},
				{Name: siglog.ColAttrs, Kind: fetch.KindBytes, Bytes: attrs},
			},
		})
	}
	querier := NewQuery(&source).Logs()
	for _, tc := range []struct {
		name    string
		querier logqlengine.Querier
	}{
		{name: "rows", querier: benchmarkRowQuerier{querier}},
		{name: "columns", querier: querier},
	} {
		b.Run(tc.name, func(b *testing.B) {
			e, err := logqlengine.NewEngine(tc.querier, logqlengine.Options{})
			require.NoError(b, err)
			q, err := e.NewQuery(b.Context(), `sum by (repo) (count_over_time({job="archive"} |= "repo" | json repo="repo.name" | repo!="" [5s]))`)
			require.NoError(b, err)
			params := logqlengine.EvalParams{Start: end, End: end}
			b.ReportAllocs()
			for b.Loop() {
				result, err := q.Eval(b.Context(), params)
				if err != nil {
					b.Fatal(err)
				}
				if vector, _ := result.GetVectorResult(); len(vector.Result) != 97 {
					b.Fatalf("expected 97 count groups, got %d", len(vector.Result))
				}
			}
		})
	}
}
