package lokie2e_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/oteldb/storage"
	"github.com/oteldb/storage/signal"

	"github.com/oteldb/oteldb/integration"
	"github.com/oteldb/oteldb/internal/logql/logqlengine"
	"github.com/oteldb/oteldb/internal/lokiapi"
	"github.com/oteldb/oteldb/internal/storagebackend"
)

func TestNativeGroupedLogRates(t *testing.T) {
	t.Parallel()
	store, err := storage.InMemory()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })
	end := time.Unix(1_700_000_000, 0)
	data := plog.NewLogs()
	for _, name := range []string{"a", "b"} {
		rs := data.ResourceLogs().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", name)
		logs := rs.ScopeLogs().AppendEmpty().LogRecords()
		for i, body := range []string{"left-boundary", "a", "bbb", ""} {
			r := logs.AppendEmpty()
			r.SetTimestamp(pcommon.NewTimestampFromTime(end.Add(time.Duration(i-10) * time.Second)))
			r.SetSeverityNumber(plog.SeverityNumberInfo)
			if i == 2 {
				r.SetSeverityNumber(plog.SeverityNumberWarn)
				r.Attributes().PutStr("detected_level", "error")
			}
			r.Body().SetStr(body)
		}
	}
	backend := storagebackend.New(store)
	require.NoError(t, backend.ConsumeLogs(t.Context(), data))
	require.NoError(t, store.Admin().Flush(t.Context(), "default", signal.Log))
	querier := backend.Logs()
	optimizers := append(logqlengine.DefaultOptimizers(), &storagebackend.LogQLOptimizer{})
	client := setupDBWithOptimizers(t, integration.TraceProvider(t), querier, querier, optimizers)

	for _, tc := range []struct {
		query string
		want  map[string]string
	}{
		{`sum by (service_name) (bytes_rate({service_name=~"a|b"}[10s]))`, map[string]string{"a/": "0.4", "b/": "0.4"}},
		{`sum by (service_name, detected_level) (rate({service_name=~"a|b"}[10s]))`, map[string]string{"a/info": "0.2", "b/info": "0.2", "a/error": "0.1", "b/error": "0.1"}},
		{`sum by (service_name, detected_level) (bytes_rate({service_name=~"a|b"}[10s]))`, map[string]string{"a/info": "0.1", "b/info": "0.1", "a/error": "0.3", "b/error": "0.3"}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			resp, err := client.Query(t.Context(), lokiapi.QueryParams{
				Query: tc.query,
				Time:  lokiapi.NewOptLokiTime(asLokiTime(pcommon.NewTimestampFromTime(end))),
			})
			require.NoError(t, err)
			vector, ok := resp.Data.GetVectorResult()
			require.True(t, ok)
			got := make(map[string]string, len(vector.Result))
			for _, row := range vector.Result {
				m, _ := row.Metric.Get()
				got[m["service_name"]+"/"+m["detected_level"]] = row.Value.V
			}
			require.Equal(t, tc.want, got)
		})
	}
}

func TestNativeUnwrapLabelProjection(t *testing.T) {
	t.Parallel()
	store, err := storage.InMemory()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })
	end := time.Unix(1_700_000_000, 0)
	data := plog.NewLogs()
	rs := data.ResourceLogs().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "a")
	logs := rs.ScopeLogs().AppendEmpty().LogRecords()
	for i, value := range []float64{2, 4, 9} {
		r := logs.AppendEmpty()
		r.SetTimestamp(pcommon.NewTimestampFromTime(end.Add(time.Duration(i-3) * time.Second)))
		r.SetSeverityNumber(plog.SeverityNumberInfo)
		r.Attributes().PutStr("http.route", "/work")
		r.Attributes().PutDouble("latency.seconds", value)
		r.Attributes().PutStr("unrelated", "do not project")
		body := "include"
		if i == 2 {
			body = "exclude"
		}
		r.Body().SetStr(body)
	}
	backend := storagebackend.New(store)
	require.NoError(t, backend.ConsumeLogs(t.Context(), data))
	require.NoError(t, store.Admin().Flush(t.Context(), "default", signal.Log))
	querier := backend.Logs()
	optimizers := append(logqlengine.DefaultOptimizers(), &storagebackend.LogQLOptimizer{})
	client := setupDBWithOptimizers(t, integration.TraceProvider(t), querier, querier, optimizers)

	for _, tc := range []struct {
		stages string
		want   string
	}{
		{stages: `| detected_level="info"`, want: "5"},
		{stages: `|= "include" | detected_level="info"`, want: "3"},
	} {
		resp, err := client.Query(t.Context(), lokiapi.QueryParams{
			Query: `avg_over_time({service_name="a"} ` + tc.stages + ` | unwrap latency_seconds [10s]) by (http_route)`,
			Time:  lokiapi.NewOptLokiTime(asLokiTime(pcommon.NewTimestampFromTime(end))),
		})
		require.NoError(t, err)
		vector, ok := resp.Data.GetVectorResult()
		require.True(t, ok)
		require.Len(t, vector.Result, 1)
		group, _ := vector.Result[0].Metric.Get()
		require.Equal(t, lokiapi.LabelSet{"http_route": "/work"}, group)
		require.Equal(t, tc.want, vector.Result[0].Value.V)
	}
}
