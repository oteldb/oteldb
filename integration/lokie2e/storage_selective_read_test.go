package lokie2e_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/oteldb/storage"
	"github.com/oteldb/storage/backend/backendtest"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"

	"github.com/oteldb/oteldb/integration"
	"github.com/oteldb/oteldb/internal/lokiapi"
	"github.com/oteldb/oteldb/internal/storagebackend"
)

type remoteLogPresenceSource struct {
	*storage.Storage
	remote fetch.Fetcher
}

func (s remoteLogPresenceSource) LogFetcher(...signal.TenantID) fetch.Fetcher {
	return s.remote
}

func TestStorageBackendSelectiveFileRead(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fs, err := file.New(t.TempDir())
	require.NoError(t, err)
	be := backendtest.NewSizedByteCounter(fs)
	store, err := storage.Open(ctx, storage.Options{
		Backend: be, Durability: storage.DurabilityEphemeral, MaxQueryBytes: 4 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })
	backend := storagebackend.New(store)

	const rows = 32 << 10
	const stride = 100_000
	base := pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0))
	data := plog.NewLogs()
	for stream, name := range []string{"early", "late"} {
		res := data.ResourceLogs().AppendEmpty()
		res.Resource().Attributes().PutStr("service.name", name)
		logs := res.ScopeLogs().AppendEmpty().LogRecords()
		for i := range rows {
			rec := logs.AppendEmpty()
			rec.SetTimestamp(base + pcommon.Timestamp(stream*stride+i)*pcommon.Timestamp(time.Millisecond))
			rec.Body().SetStr(fmt.Sprintf("%s message %d", name, i%64))
		}
	}
	require.NoError(t, backend.ConsumeLogs(ctx, data))
	require.NoError(t, store.Admin().Flush(ctx, "default", signal.Log))

	q := backend.Logs()
	client := setupDB(t, integration.TraceProvider(t), q, q)
	for _, tc := range []struct {
		name string
		at   int
		want []string
	}{
		{name: "three rows", at: 61, want: []string{"early message 61", "early message 62", "early message 63"}},
		{name: "empty granules", at: stride},
	} {
		be.Reset()
		start := base + pcommon.Timestamp(tc.at)*pcommon.Timestamp(time.Millisecond)
		end := start + pcommon.Timestamp(2*time.Millisecond)
		resp, err := client.QueryRange(ctx, lokiapi.QueryRangeParams{
			Query: `{service_name="early"}`, Start: lokiapi.NewOptLokiTime(asLokiTime(start)),
			End: lokiapi.NewOptLokiTime(asLokiTime(end)), Limit: lokiapi.NewOptInt(10),
		})
		require.NoError(t, err, tc.name)
		streams, ok := resp.Data.GetStreamsResult()
		require.True(t, ok, tc.name)
		var bodies []string
		for _, stream := range streams.Result {
			for _, entry := range stream.Values {
				bodies = append(bodies, entry.V)
			}
		}
		assert.ElementsMatch(t, tc.want, bodies, tc.name)
		if len(tc.want) == 0 {
			assert.Zero(t, be.Reads(), be.Report())
		}
	}

	// The response limit also bounds payload gathering for a dense, full-stream window.
	const limit = 10
	end := base + pcommon.Timestamp(rows-1)*pcommon.Timestamp(time.Millisecond)
	request := lokiapi.QueryRangeParams{
		Query: `{service_name="early"}`, Start: lokiapi.NewOptLokiTime(asLokiTime(base)),
		End: lokiapi.NewOptLokiTime(asLokiTime(end)), Limit: lokiapi.NewOptInt(limit),
	}
	resp, err := client.QueryRange(ctx, request)
	require.NoError(t, err)
	streams, ok := resp.Data.GetStreamsResult()
	require.True(t, ok)
	require.Len(t, streams.Result, 1)
	require.Len(t, streams.Result[0].Values, limit)
	var got, want []string
	for i, entry := range streams.Result[0].Values {
		got = append(got, entry.V)
		want = append(want, fmt.Sprintf("early message %d", (rows-1-i)%64))
	}
	assert.ElementsMatch(t, want, got)

	request.Query += " |= ``"
	withEmptyFilter, err := client.QueryRange(ctx, request)
	require.NoError(t, err)
	gotStreams, ok := withEmptyFilter.Data.GetStreamsResult()
	require.True(t, ok)
	require.Equal(t, streams.Result, gotStreams.Result)

	// No owner-visible record or stream has this ordinary label. The part-level presence Bloom
	// must rule it out before the full-window read exceeds the 4 MiB budget.
	peer := httptest.NewServer(cluster.NewReadHandler(func(ctx context.Context, r fetch.Request) ([]*fetch.Batch, error) {
		it, err := store.LogFetcher(r.Tenant).Fetch(ctx, r)
		if err != nil {
			return nil, err
		}
		return fetch.Drain(ctx, it)
	}))
	t.Cleanup(peer.Close)
	remote := storagebackend.NewQuery(remoteLogPresenceSource{
		Storage: store,
		remote:  cluster.NewRemoteFetcher(signal.Log, strings.TrimPrefix(peer.URL, "http://"), peer.Client()),
	}).Logs()
	split := setupDB(t, integration.TraceProvider(t), remote, remote)

	request.Query = `{absent_attribute="any value"}`
	for _, candidate := range []*lokiapi.Client{client, split} {
		be.Reset()
		absent, err := candidate.QueryRange(ctx, request)
		require.NoError(t, err)
		absentStreams, ok := absent.Data.GetStreamsResult()
		require.True(t, ok)
		assert.Empty(t, absentStreams.Result)
		assert.Zero(t, be.Reads(), be.Report())
	}

	// Empty equality must still see rows where the label is missing.
	request.Query = `{service_name="early",absent_attribute=""}`
	request.End = lokiapi.NewOptLokiTime(asLokiTime(base + pcommon.Timestamp(2*time.Millisecond)))
	empty, err := client.QueryRange(ctx, request)
	require.NoError(t, err)
	emptyStreams, ok := empty.Data.GetStreamsResult()
	require.True(t, ok)
	require.Len(t, emptyStreams.Result, 1)
	assert.Len(t, emptyStreams.Result[0].Values, 3)
}
