package tempoe2e_test

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/oteldb/storage"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/signal"

	"github.com/oteldb/oteldb/integration"
	"github.com/oteldb/oteldb/internal/storagebackend"
	"github.com/oteldb/oteldb/internal/tempoapi"
)

func TestStorageBackendTraceIDUnderReadBudget(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	store, err := storage.Open(ctx, storage.Options{
		Backend: be, Durability: storage.DurabilityEphemeral, MaxQueryBytes: 4 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })
	backend := storagebackend.New(store)

	target := pcommon.TraceID{15: 1}
	base := pcommon.Timestamp(time.Unix(1_700_000_000, 0).UnixNano())
	write := func(start, end int) {
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", "budget-test")
		spans := rs.ScopeSpans().AppendEmpty().Spans()
		for i := start; i < end; i++ {
			sp := spans.AppendEmpty()
			var id pcommon.TraceID
			binary.BigEndian.PutUint64(id[:8], uint64(i+1))
			if i == 0 || i == 1<<16 {
				id = target
			}
			sp.SetTraceID(id)
			var sid pcommon.SpanID
			binary.BigEndian.PutUint64(sid[:], uint64(i+1))
			sp.SetSpanID(sid)
			sp.SetName("test span")
			sp.SetStartTimestamp(base + pcommon.Timestamp(i*1000))
			sp.SetEndTimestamp(sp.StartTimestamp() + 500)
		}
		require.NoError(t, backend.ConsumeTraces(ctx, td))
	}
	write(0, 1<<16)
	require.NoError(t, store.Admin().Flush(ctx, "default", signal.Trace))
	write(1<<16, 1<<17)

	q := backend.Traces()
	client := setupDB(t, integration.TraceProvider(t), q, q)
	resp, err := client.TraceByID(ctx, tempoapi.TraceByIDParams{
		TraceID: hex.EncodeToString(target[:]), Accept: tempoapi.NewOptString("application/protobuf"),
	})
	require.NoError(t, err)
	res, ok := resp.(*tempoapi.TraceByIDHeaders)
	require.True(t, ok, "unexpected response %T", resp)
	data, err := io.ReadAll(res.Response)
	require.NoError(t, err)
	var u ptrace.ProtoUnmarshaler
	got, err := u.UnmarshalTraces(data)
	require.NoError(t, err)
	require.Equal(t, 2, got.SpanCount())
	for _, rs := range got.ResourceSpans().All() {
		for _, ss := range rs.ScopeSpans().All() {
			for _, span := range ss.Spans().All() {
				require.Equal(t, target, span.TraceID())
			}
		}
	}
}
