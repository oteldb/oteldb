package lokie2e_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/oteldb/storage"
	"github.com/oteldb/storage/signal"

	"github.com/oteldb/oteldb/integration"
	"github.com/oteldb/oteldb/internal/logql/logqlengine"
	"github.com/oteldb/oteldb/internal/lokiapi"
	"github.com/oteldb/oteldb/internal/storagebackend"
)

func TestLogCountByParsedRepo(t *testing.T) {
	t.Parallel()

	store, err := storage.InMemory()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	start := time.Unix(1_700_000_000, 0)
	data := plog.NewLogs()
	rs := data.ResourceLogs().AppendEmpty()
	rs.Resource().Attributes().PutStr("job", "archive")
	logs := rs.ScopeLogs().AppendEmpty().LogRecords()
	for i, body := range []string{
		`{"repo":"owner/one"}`, // The left endpoint is excluded.
		`{"repo":"owner/one"}`,
		`{"repo":"owner/two"}`,
		`{}`,
		`{"repo":"owner/one"}`,
		`{"repo":"owner/one"}`, // The right endpoint is included.
		`{"repo":"owner/two"}`, // After the evaluation time.
	} {
		rec := logs.AppendEmpty()
		rec.SetTimestamp(pcommon.NewTimestampFromTime(start.Add(time.Duration(i) * time.Second)))
		rec.Attributes().PutInt("github.event.id", int64(i))
		if body == `{}` {
			rec.Attributes().PutStr("repo", "owner/stored")
		}
		rec.Body().SetStr(body)
	}
	backend := storagebackend.New(store)
	require.NoError(t, backend.ConsumeLogs(t.Context(), data))
	require.NoError(t, store.Admin().Flush(t.Context(), "default", signal.Log))
	querier := backend.Logs()
	optimizers := append(logqlengine.DefaultOptimizers(), &storagebackend.LogQLOptimizer{})
	client := setupDBWithOptimizers(t, integration.TraceProvider(t), querier, querier, optimizers)

	for _, tt := range []struct {
		name  string
		query string
		want  map[string]string
	}{
		{
			name:  "count by parsed repo",
			query: `sum by (repo) (count_over_time({job="archive"} | json repo="repo" | repo!="" [5s]))`,
			want:  map[string]string{"owner/one": "3", "owner/two": "1", "owner/stored": "1"},
		},
		{
			name:  "top repo",
			query: `topk(1, sum by (repo) (count_over_time({job="archive"} | json repo="repo" | repo!="" [5s])))`,
			want:  map[string]string{"owner/one": "3"},
		},
		{
			name:  "global sum",
			query: `sum(count_over_time({job="archive"} | json repo="repo" | repo!="" [5s]))`,
			want:  map[string]string{"": "5"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp, err := client.Query(t.Context(), lokiapi.QueryParams{
				Query: tt.query,
				Time:  lokiapi.NewOptLokiTime(asLokiTime(pcommon.NewTimestampFromTime(start.Add(5 * time.Second)))),
			})
			require.NoError(t, err)
			vector, ok := resp.Data.GetVectorResult()
			require.True(t, ok)
			require.Len(t, vector.Result, len(tt.want))
			got := make(map[string]string, len(vector.Result))
			for _, row := range vector.Result {
				metric, _ := row.Metric.Get()
				for name := range metric {
					require.Equal(t, "repo", name)
				}
				got[metric["repo"]] = row.Value.V
			}
			require.Equal(t, tt.want, got)
		})
	}
}

func TestLogCountWithColumnJSONPipeline(t *testing.T) {
	t.Parallel()
	store, err := storage.InMemory()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	const copies = 1025
	start := time.Unix(1_700_000_000, 0)
	data := plog.NewLogs()
	rs := data.ResourceLogs().AppendEmpty()
	rs.Resource().Attributes().PutStr("job", "archive")
	logs := rs.ScopeLogs().AppendEmpty().LogRecords()
	logs.EnsureCapacity(4 * copies)
	for range copies {
		for _, tt := range []struct {
			body, stored string
		}{
			{body: `{"repo":{"name":"org/parsed"}}`, stored: "org/shadowed"},
			{body: `{"repo":{}}`, stored: "org/stored"},
			{body: `{"repo":`, stored: "org/malformed"},
			{body: `{}`},
		} {
			r := logs.AppendEmpty()
			r.SetTimestamp(pcommon.NewTimestampFromTime(start))
			r.Body().SetStr(tt.body)
			if tt.stored != "" {
				r.Attributes().PutStr("repo", tt.stored)
			}
		}
	}
	backend := storagebackend.New(store)
	require.NoError(t, backend.ConsumeLogs(t.Context(), data))
	require.NoError(t, store.Admin().Flush(t.Context(), "default", signal.Log))

	querier := backend.Logs()
	optimizers := append(logqlengine.DefaultOptimizers(), &storagebackend.LogQLOptimizer{})
	recorder := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { require.NoError(t, tracer.Shutdown(context.Background())) })
	client := setupDBWithOptimizers(t, tracer, querier, querier, optimizers)
	resp, err := client.Query(t.Context(), lokiapi.QueryParams{
		Query: `sum by (repo) (count_over_time({job="archive"} | json repo="repo.name" | repo!="" | __error__="" [5s]))`,
		Time:  lokiapi.NewOptLokiTime(asLokiTime(pcommon.NewTimestampFromTime(start.Add(time.Second)))),
	})
	require.NoError(t, err)
	vector, ok := resp.Data.GetVectorResult()
	require.True(t, ok)
	got := make(map[string]string, len(vector.Result))
	for _, row := range vector.Result {
		labels, _ := row.Metric.Get()
		got[labels["repo"]] = row.Value.V
	}
	require.Equal(t, map[string]string{"org/parsed": "1025", "org/stored": "1025"}, got)
	var events []string
	for _, span := range recorder.Ended() {
		for _, event := range span.Events() {
			events = append(events, event.Name)
		}
	}
	require.Contains(t, events, "logql.pipeline.columns")
}
