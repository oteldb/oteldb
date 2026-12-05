package lokie2e_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/go-faster/sdk/app"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"

	"github.com/oteldb/storage/signal"

	"github.com/oteldb/oteldb/integration"
	"github.com/oteldb/oteldb/internal/lokiapi"
	"github.com/oteldb/oteldb/internal/otelstorage"
	"github.com/oteldb/oteldb/internal/storagebackend"
)

func TestStorageVerticalMerge(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	backend, closeStore, err := storagebackend.Open(ctx, storagebackend.Config{
		Backend: "file", Dir: t.TempDir(), RecordVerticalMergeSignals: []string{"log"},
	}, zap.NewNop(), &app.Telemetry{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, closeStore(context.Background())) })

	now := time.Now().UTC().Truncate(24 * time.Hour).Add(time.Minute)
	admin := backend.Store().Admin()
	for part := range 3 {
		ld := plog.NewLogs()
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("job", "vertical")
		records := rl.ScopeLogs().AppendEmpty().LogRecords()
		for row := range 20 {
			r := records.AppendEmpty()
			r.SetTimestamp(pcommon.NewTimestampFromTime(now.Add(time.Duration(row) * time.Millisecond)))
			r.Body().SetStr(fmt.Sprintf("kept part=%d row=%d", part, row))
		}
		require.NoError(t, backend.ConsumeLogs(ctx, ld))
		require.NoError(t, admin.Flush(ctx, "default", signal.Log))
	}

	querier := backend.Logs()
	client := setupDB(t, integration.TraceProvider(t), querier, querier)
	query := func(expr string) lokiapi.StreamsResult {
		t.Helper()

		resp, err := client.QueryRange(ctx, lokiapi.QueryRangeParams{
			Query: expr, Limit: lokiapi.NewOptInt(100),
			Start: lokiapi.NewOptLokiTime(asLokiTime(otelstorage.NewTimestampFromTime(now.Add(-time.Second)))),
			End:   lokiapi.NewOptLokiTime(asLokiTime(otelstorage.NewTimestampFromTime(now.Add(time.Second)))),
		})
		require.NoError(t, err)
		streams, ok := resp.Data.GetStreamsResult()
		require.True(t, ok)
		return streams
	}

	before := query(`{job="vertical"} |= "kept"`)
	require.Len(t, before.Result, 1)
	require.Len(t, before.Result[0].Values, 60)
	require.NoError(t, admin.CompactNow(ctx, "default", signal.Log))
	require.Equal(t, 1, backend.Inspect().Tenants[0].Signals[0].Parts)
	after := query(`{job="vertical"} |= "kept"`)
	require.Equal(t, before.Result, after.Result)
	require.Empty(t, query(`{job="vertical"} |= "nosuchterm"`).Result)
}
