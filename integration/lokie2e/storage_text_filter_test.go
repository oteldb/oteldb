package lokie2e_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/oteldb/storage"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"

	"github.com/oteldb/oteldb/integration"
	"github.com/oteldb/oteldb/internal/logql/logqlengine"
	"github.com/oteldb/oteldb/internal/lokiapi"
	"github.com/oteldb/oteldb/internal/storagebackend"
)

func TestSplitLogTextFiltersWithinBudget(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fs, err := file.New(t.TempDir())
	require.NoError(t, err)
	store, err := storage.Open(ctx, storage.Options{
		Backend: fs, Durability: storage.DurabilityEphemeral, MaxQueryBytes: 4 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	const parts, rows = 6, 512
	base := pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0))
	local := storagebackend.New(store)
	payload := strings.Repeat("x", 4<<10)
	for part := range parts {
		data := plog.NewLogs()
		rs := data.ResourceLogs().AppendEmpty()
		rs.Resource().Attributes().PutStr("job", "api")
		logs := rs.ScopeLogs().AppendEmpty().LogRecords()
		for row := range rows {
			rec := logs.AppendEmpty()
			rec.SetTimestamp(base + pcommon.Timestamp(part*rows+row)*pcommon.Timestamp(time.Millisecond))
			body := "noise"
			if row == 0 {
				body = fmt.Sprintf("needle part%d", part)
				rec.Attributes().PutInt("actor.id", 42)
				rec.Attributes().PutEmptyBytes("actor.tag").FromRaw([]byte("ok"))
			}
			if row == 1 {
				body = "xneedley"
			}
			rec.Body().SetStr(body)
			rec.Attributes().PutStr("payload", payload)
		}
		require.NoError(t, local.ConsumeLogs(ctx, data))
		require.NoError(t, store.Admin().Flush(ctx, "default", signal.Log))
	}
	end := base + pcommon.Timestamp(parts*rows)*pcommon.Timestamp(time.Millisecond)
	unfiltered, err := store.LogFetcher().Fetch(ctx, fetch.Request{
		Signal: signal.Log, Start: int64(base), End: int64(end),
	})
	if err == nil {
		_, err = fetch.Drain(ctx, unfiltered)
	}
	require.ErrorIs(t, err, readbudget.ErrExceeded, "returning all candidate rows exceeds the owner budget")

	var peerRows atomic.Int64
	peer := httptest.NewServer(cluster.NewReadHandler(func(ctx context.Context, r fetch.Request) ([]*fetch.Batch, error) {
		it, err := store.LogFetcher(r.Tenant).Fetch(ctx, r)
		if err != nil {
			return nil, err
		}
		batches, err := fetch.Drain(ctx, it)
		if err != nil {
			return nil, err
		}
		for _, batch := range batches {
			peerRows.Add(int64(len(batch.Timestamps)))
		}
		return batches, nil
	}))
	t.Cleanup(peer.Close)
	remoteFetcher := cluster.NewRemoteFetcher(signal.Log, strings.TrimPrefix(peer.URL, "http://"), peer.Client())
	remote := storagebackend.NewQuery(remoteLogPresenceSource{Storage: store, remote: fetch.Filter(remoteFetcher)}).Logs()

	provider := integration.TraceProvider(t)
	optimizers := append(logqlengine.DefaultOptimizers(), &storagebackend.LogQLOptimizer{})
	client := setupDBWithOptimizers(t, provider, remote, remote, optimizers)
	for _, tc := range []struct {
		name, query string
		matched     int64
		want        string
	}{
		{name: "substring", query: `{job="api"} |= "needle"`, matched: 2 * parts, want: "xneedley"},
		{name: "bounded regexp", query: `{job="api"} |~ "\\bneedle\\b"`, matched: parts, want: "needle part5"},
		{name: "typed selector", query: `{job="api", actor_id="42", actor_tag="b2s="}`, matched: parts, want: "needle part5"},
		{name: "body and pipeline regexp", query: `{job="api"} |= "needle" | actor_id=~"4."`, matched: parts, want: "needle part5"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peerRows.Store(0)
			resp, err := client.QueryRange(t.Context(), lokiapi.QueryRangeParams{
				Query: tc.query, Start: lokiapi.NewOptLokiTime(asLokiTime(base)),
				End: lokiapi.NewOptLokiTime(asLokiTime(end)), Limit: lokiapi.NewOptInt(1),
			})
			require.NoError(t, err)
			streams, ok := resp.Data.GetStreamsResult()
			require.True(t, ok)
			require.Len(t, streams.Result, 1)
			require.Len(t, streams.Result[0].Values, 1)
			require.Equal(t, tc.want, streams.Result[0].Values[0].V)
			require.Equal(t, tc.matched, peerRows.Load())
		})
	}
}
