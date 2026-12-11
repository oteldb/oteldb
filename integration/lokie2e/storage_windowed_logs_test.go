package lokie2e_test

import (
	"context"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-faster/errors"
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

func TestSplitFilteredLogLimitWithinBudget(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fs, err := file.New(t.TempDir())
	require.NoError(t, err)
	store, err := storage.Open(ctx, storage.Options{
		Backend: fs, Durability: storage.DurabilityEphemeral, MaxQueryBytes: 4 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	start := time.Unix(1_700_000_000, 0)
	end := start.Add(time.Hour)
	local := storagebackend.New(store)
	payload := strings.Repeat("x", 4<<10)
	for _, edge := range []time.Time{start, end.Add(-26 * time.Second)} {
		for part := range 6 {
			data := plog.NewLogs()
			rs := data.ResourceLogs().AppendEmpty()
			rs.Resource().Attributes().PutStr("job", "archive")
			logs := rs.ScopeLogs().AppendEmpty().LogRecords()
			for row := range 512 {
				rec := logs.AppendEmpty()
				rec.SetTimestamp(pcommon.NewTimestampFromTime(edge.Add(time.Duration(part)*5*time.Second + time.Duration(row)*time.Millisecond)))
				rec.Attributes().PutStr("payload", payload)
				body := `{}`
				if row == 100 || row == 200 {
					body = `{"repo":"owner/repo"}`
				}
				rec.Body().SetStr(body)
			}
			require.NoError(t, local.ConsumeLogs(ctx, data))
			require.NoError(t, store.Admin().Flush(ctx, "default", signal.Log))
		}
	}

	var rejected, lastStart, lastEnd, rows atomic.Int64
	peer := httptest.NewServer(cluster.NewReadHandler(func(ctx context.Context, r fetch.Request) (_ []*fetch.Batch, rerr error) {
		defer func() {
			if errors.Is(rerr, readbudget.ErrExceeded) {
				rejected.Add(1)
			}
		}()
		it, err := store.LogFetcher(r.Tenant).Fetch(ctx, r)
		if err != nil {
			return nil, err
		}
		batches, err := fetch.Drain(ctx, it)
		if err != nil {
			return nil, err
		}
		lastStart.Store(r.Start)
		lastEnd.Store(r.End)
		for _, batch := range batches {
			rows.Add(int64(len(batch.Timestamps)))
		}
		return batches, nil
	}))
	t.Cleanup(peer.Close)
	remoteFetcher := cluster.NewRemoteFetcher(signal.Log, strings.TrimPrefix(peer.URL, "http://"), peer.Client())
	remote := storagebackend.NewQuery(remoteLogPresenceSource{Storage: store, remote: fetch.Filter(remoteFetcher)}).Logs()
	optimizers := append(logqlengine.DefaultOptimizers(), &storagebackend.LogQLOptimizer{})
	client := setupDBWithOptimizers(t, integration.TraceProvider(t), remote, remote, optimizers)

	for _, tc := range []struct {
		direction lokiapi.Direction
		firstPart time.Time
	}{
		{lokiapi.DirectionBackward, end.Add(-time.Second)},
		{lokiapi.DirectionForward, start},
	} {
		t.Run(string(tc.direction), func(t *testing.T) {
			rejected.Store(0)
			rows.Store(0)
			resp, err := client.QueryRange(t.Context(), lokiapi.QueryRangeParams{
				Query:     `{job="archive"} | json repo="repo" | repo!="" | line_format "{{.repo}}"`,
				Start:     lokiapi.NewOptLokiTime(asLokiTime(pcommon.NewTimestampFromTime(start))),
				End:       lokiapi.NewOptLokiTime(asLokiTime(pcommon.NewTimestampFromTime(end))),
				Direction: lokiapi.NewOptDirection(tc.direction),
				Limit:     lokiapi.NewOptInt(2),
			})
			require.NoError(t, err)
			streams, ok := resp.Data.GetStreamsResult()
			require.True(t, ok)
			require.Len(t, streams.Result, 1)
			first := tc.firstPart.Add(100 * time.Millisecond).UnixNano()
			second := tc.firstPart.Add(200 * time.Millisecond).UnixNano()
			require.Equal(t, []lokiapi.LogEntry{
				{T: uint64(first), V: "owner/repo"},
				{T: uint64(second), V: "owner/repo"},
			}, streams.Result[0].Values)
			require.Positive(t, rejected.Load(), "the initial window must exercise budget retry")
			boundary := first
			if tc.direction == lokiapi.DirectionForward {
				boundary = second
			}
			require.LessOrEqual(t, lastStart.Load(), boundary, "the last fetch must contain the final matching entry")
			require.GreaterOrEqual(t, lastEnd.Load(), boundary, "the last fetch must contain the final matching entry")
			require.Less(t, rows.Load(), int64(6*512))
			t.Logf("Owner sent %d candidate rows after %d budget rejections", rows.Load(), rejected.Load())
		})
	}

	t.Run("count by extracted repo", func(t *testing.T) {
		resp, err := client.Query(t.Context(), lokiapi.QueryParams{
			Query: `sum by (repo) (count_over_time({job="archive"} | json repo="repo" | repo!="" [1h]))`,
			Time:  lokiapi.NewOptLokiTime(asLokiTime(pcommon.NewTimestampFromTime(end))),
		})
		require.NoError(t, err)
		vector, ok := resp.Data.GetVectorResult()
		require.True(t, ok)
		require.Len(t, vector.Result, 1)
		require.Equal(t, "24", vector.Result[0].Value.V)
	})
}
