package tempoe2e_test

import (
	"context"
	"encoding/hex"
	"io"
	"testing"
	"time"

	"github.com/go-faster/sdk/app"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"

	"github.com/oteldb/storage/signal"

	"github.com/oteldb/oteldb/integration"
	"github.com/oteldb/oteldb/internal/storagebackend"
	"github.com/oteldb/oteldb/internal/tempoapi"
)

func TestStorageHybridTraceMerge(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	db, closeStore, err := storagebackend.Open(ctx, storagebackend.Config{
		Backend: "file", Dir: t.TempDir(), RecordVerticalMerge: true,
	}, zap.NewNop(), &app.Telemetry{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, closeStore(context.Background())) })

	start := time.Now().UTC().Truncate(24 * time.Hour).Add(time.Minute)
	id := pcommon.TraceID{15: 1}
	admin := db.Store().Admin()
	for i, name := range []string{"root", "child"} {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", "hybrid")
		span := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		span.SetTraceID(id)
		span.SetSpanID(pcommon.SpanID{7: byte(i + 1)})
		span.SetName(name)
		span.SetStartTimestamp(pcommon.NewTimestampFromTime(start.Add(time.Duration(i) * time.Millisecond)))
		span.SetEndTimestamp(span.StartTimestamp() + 100)
		require.NoError(t, db.ConsumeTraces(ctx, td))
		require.NoError(t, admin.Flush(ctx, "default", signal.Trace))
	}

	require.NoError(t, admin.CompactNow(ctx, "default", signal.Trace))
	require.Equal(t, 1, db.Inspect().Tenants[0].Signals[0].Parts)

	q := db.Traces()
	client := setupDB(t, integration.TraceProvider(t), q, q)
	resp, err := client.TraceByID(ctx, tempoapi.TraceByIDParams{
		TraceID: hex.EncodeToString(id[:]), Accept: tempoapi.NewOptString("application/protobuf"),
	})
	require.NoError(t, err)
	res, ok := resp.(*tempoapi.TraceByIDHeaders)
	require.True(t, ok, "unexpected response %T", resp)
	data, err := io.ReadAll(res.Response)
	require.NoError(t, err)
	var unmarshal ptrace.ProtoUnmarshaler
	traces, err := unmarshal.UnmarshalTraces(data)
	require.NoError(t, err)
	require.Equal(t, 2, traces.SpanCount())
	var names []string
	for _, rs := range traces.ResourceSpans().All() {
		for _, ss := range rs.ScopeSpans().All() {
			for _, span := range ss.Spans().All() {
				require.Equal(t, id, span.TraceID())
				names = append(names, span.Name())
			}
		}
	}
	require.ElementsMatch(t, []string{"root", "child"}, names)
}
