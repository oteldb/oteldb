package tempoe2e_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/oteldb/storage"
	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/signal"

	"github.com/oteldb/oteldb/integration"
	"github.com/oteldb/oteldb/internal/storagebackend"
	"github.com/oteldb/oteldb/internal/tempoapi"
)

func TestNativeDrilldownRootSpans(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := t.TempDir()
	files, err := backendfile.New(filepath.Join(dir, "parts"))
	require.NoError(t, err)
	store, err := storage.Open(ctx, storage.Options{}, storage.WithBackend(files),
		storage.WithWALDir(filepath.Join(dir, "wal")), storage.WithFlushInterval(-1))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })
	db := storagebackend.New(store)
	start := time.Unix(1_700_000_010, 0).UTC()
	for i, row := range []struct {
		name, service string
		trace, parent byte
		kind          ptrace.SpanKind
	}{
		{"root", "checkout", 1, 0, ptrace.SpanKindInternal},
		{"late child", "checkout", 1, 1, ptrace.SpanKindClient},
		{"missing parent", "checkout", 2, 99, ptrace.SpanKindServer},
		{"server grandchild", "payments", 1, 2, ptrace.SpanKindServer},
		{"root without server descendants", "cron", 3, 0, ptrace.SpanKindServer},
	} {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", row.service)
		span := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		span.SetTraceID(pcommon.TraceID{15: row.trace})
		span.SetSpanID(pcommon.SpanID{7: byte(i + 1)})
		span.SetParentSpanID(pcommon.SpanID{7: row.parent})
		span.SetName(row.name)
		span.SetKind(row.kind)
		span.Status().SetCode(ptrace.StatusCodeOk)
		span.SetStartTimestamp(pcommon.NewTimestampFromTime(start.Add(time.Duration(i+1) * time.Second)))
		span.SetEndTimestamp(span.StartTimestamp() + pcommon.Timestamp(time.Millisecond))
		require.NoError(t, db.ConsumeTraces(ctx, td))
		require.NoError(t, store.Admin().Flush(ctx, "default", signal.Trace))
	}

	q := db.Traces()
	client := setupDB(t, integration.TraceProvider(t), q, q)
	const selector = `{nestedSetParent < 0 && true && resource.service.name = "checkout"}`
	found, err := client.Search(ctx, tempoapi.SearchParams{Q: tempoapi.NewOptString(selector)})
	require.NoError(t, err)
	require.Len(t, found.Traces, 1)
	require.Len(t, found.Traces[0].SpanSet.Value.Spans, 1)
	require.Equal(t, (pcommon.SpanID{7: 1}).String(), found.Traces[0].SpanSet.Value.Spans[0].SpanID)

	result, err := client.QueryRange(ctx, tempoapi.QueryRangeParams{
		Q:     selector + ` | count_over_time() by (resource.service.name)`,
		Start: tempoTime(start),
		End:   tempoTime(start.Add(10 * time.Second)),
		Step:  tempoapi.NewOptPrometheusDuration("5s"),
	})
	require.NoError(t, err)
	require.Len(t, result.Series, 1)
	require.Len(t, result.Series[0].Samples, 3)
	for i, value := range []float64{0, 1, 0} {
		require.Equal(t, tempoapi.NewOptFloat64(value), result.Series[0].Samples[i].Value)
	}

	result, err = client.QueryRange(ctx, tempoapi.QueryRangeParams{
		Q:     selector + ` | histogram_over_time(duration) with(sample=true)`,
		Start: tempoTime(start),
		End:   tempoTime(start.Add(10 * time.Second)),
		Step:  tempoapi.NewOptPrometheusDuration("5s"),
	})
	require.NoError(t, err)
	require.Len(t, result.Series, 1)
	require.Len(t, result.Series[0].Labels, 1)
	require.Equal(t, "__bucket", result.Series[0].Labels[0].Key)
	require.Equal(t, 0.001048576, result.Series[0].Labels[0].Value.DoubleValue.DoubleValue)
	require.Len(t, result.Series[0].Samples, 3)
	for i, value := range []float64{0, 1, 0} {
		require.Equal(t, tempoapi.NewOptFloat64(value), result.Series[0].Samples[i].Value)
	}

	const drilldown = `({nestedSetParent<0 && true } &>> { kind = server }) || ({nestedSetParent<0 && true }) | select(status, resource.service.name, name, nestedSetParent, nestedSetLeft, nestedSetRight)`
	params := tempoapi.SearchParams{
		Q: tempoapi.NewOptString(drilldown), Start: tempoTime(start), End: tempoTime(start.Add(10 * time.Second)),
	}
	found, err = client.Search(ctx, params)
	require.NoError(t, err)
	require.Len(t, found.Traces, 2)
	plain := storagebackend.New(store, storagebackend.WithTraceQLPushdown(false)).Traces()
	want, err := setupDB(t, integration.TraceProvider(t), plain, plain).Search(ctx, params)
	require.NoError(t, err)
	require.Equal(t, want.Traces, found.Traces)
	got := make(map[string]tempoapi.TempoSpan)
	for _, trace := range found.Traces {
		for _, span := range trace.SpanSet.Value.Spans {
			require.NotContains(t, got, span.Name.Value)
			got[span.Name.Value] = span
		}
	}
	require.Len(t, got, 3)
	for _, tt := range []struct {
		name, service       string
		left, right, parent int64
	}{
		{"root", "checkout", 1, 6, -1},
		{"server grandchild", "payments", 3, 4, 2},
		{"root without server descendants", "cron", 1, 2, -1},
	} {
		span, ok := got[tt.name]
		require.True(t, ok, "missing span %q", tt.name)
		attrs := make(map[string]tempoapi.AnyValue, len(span.Attributes))
		for _, attr := range span.Attributes {
			attrs[attr.Key] = attr.Value
		}
		require.Len(t, attrs, 5)
		require.Equal(t, "ok", attrs["status"].StringValue.StringValue)
		require.Equal(t, tt.service, attrs["service.name"].StringValue.StringValue)
		require.Equal(t, tt.parent, attrs["nestedSetParent"].IntValue.IntValue)
		require.Equal(t, tt.left, attrs["nestedSetLeft"].IntValue.IntValue)
		require.Equal(t, tt.right, attrs["nestedSetRight"].IntValue.IntValue)
	}
}
