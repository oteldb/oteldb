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
		name          string
		trace, parent byte
	}{
		{"root", 1, 0},
		{"late child", 1, 1},
		{"missing parent", 2, 99},
	} {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", "checkout")
		span := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		span.SetTraceID(pcommon.TraceID{15: row.trace})
		span.SetSpanID(pcommon.SpanID{7: byte(i + 1)})
		span.SetParentSpanID(pcommon.SpanID{7: row.parent})
		span.SetName(row.name)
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
}
