package ingest

import (
	"bytes"
	"compress/gzip"
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/oteldb/storage"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/cluster/etcd"
	"github.com/oteldb/storage/cluster/etcd/etcdtest"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/signal/log"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/oteldb/tools/cmd/gh-archive-ingester/internal/gh"
)

const (
	first  = `{"id":"42","created_at":"2024-01-01T00:00:00Z","payload":{"hello":"world"}}`
	second = `{"id":43,"created_at":"2024-01-01T00:00:01Z","payload":{"hello":"again"}}`
	third  = `{"id":44,"created_at":"2024-01-01T00:00:01Z","payload":{"hello":"same timestamp"}}`
)

func TestLoadNativeFile(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	dest := Destination{dir: dir, tenant: "archive"}
	write, closeStore, err := dest.Open(ctx)
	require.NoError(t, err)

	batch := NewBatch(write, Limits{Rows: 2, Bytes: 128})
	var packed bytes.Buffer
	w := gzip.NewWriter(&packed)
	_, err = w.Write([]byte(first + "\n" + second + "\n" + third + "\n"))
	require.NoError(t, err)
	require.NoError(t, w.Close())
	loadErr := Load(ctx, &packed, batch, 1024)
	require.NoError(t, Shutdown(closeStore, loadErr))
	require.Equal(t, int64(3), batch.Rows)
	require.Equal(t, int64(len(first)+len(second)+len(third)), batch.Bytes)

	fb, err := file.New(filepath.Join(dir, "parts"))
	require.NoError(t, err)
	s, err := storage.Open(ctx, storage.Options{Backend: fb, ReadOnly: true})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, Shutdown(s.Close, nil)) })
	checkArchive(t, s)
}

func TestLoadNativeCluster(t *testing.T) {
	ctx := t.Context()
	etcdAddr := etcdtest.Start(t)
	dir := t.TempDir()
	fb, err := file.New(filepath.Join(dir, "parts"))
	require.NoError(t, err)
	s, err := storage.Open(ctx, storage.Options{
		Backend: fb, WALDir: filepath.Join(dir, "wal"),
		Cluster: &cluster.Config{
			Etcd: []string{etcdAddr}, Root: "/test-archive",
			Self: etcd.Member{ID: "single-node", Addr: "127.0.0.1:0"},
			RF:   1, ShardsPerTenant: 4, PrivateBackend: true,
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, Shutdown(s.Close, nil)) })

	dest := Destination{etcd: etcdAddr, root: "/test-archive", rf: 1, shards: 4, tenant: "archive"}
	write, closeRouter, err := dest.Open(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, Shutdown(closeRouter, nil)) })
	batch := NewBatch(write, Limits{Rows: 2, Bytes: 1024})
	require.NoError(t, Load(ctx, strings.NewReader(first+"\n"+second+"\n"+third), batch, 1024))
	require.Equal(t, int64(3), batch.Rows)
	checkArchive(t, s)
}

func checkArchive(t *testing.T, s *storage.Storage) {
	t.Helper()
	ctx := t.Context()
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	it, err := s.LogFetcher("archive").Fetch(ctx, fetch.Request{
		Start: start, End: start + int64(time.Second),
		Matchers: []fetch.Matcher{{
			Name:  []byte("service.name"),
			Match: func(v signal.Value) bool { return string(v.Str()) == "gh-archive" },
		}},
	})
	require.NoError(t, err)
	batches, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	var bodies []string
	var ids []int64
	for _, batch := range batches {
		col, ok := batch.Column(log.ColBody)
		require.True(t, ok)
		for _, raw := range col.Bytes {
			bodies = append(bodies, string(raw))
		}
		attr, ok := batch.Column(log.ColAttrs)
		require.True(t, ok)
		for _, raw := range attr.Bytes {
			attrs, _, err := signal.DecodeAttributes(raw)
			require.NoError(t, err)
			v, found := attrs.Get(eventIDKey)
			require.True(t, found)
			ids = append(ids, v.Int())
		}
	}
	require.ElementsMatch(t, []string{first, second, third}, bodies)
	require.ElementsMatch(t, []int64{42, 43, 44}, ids)
}

func TestBatchCopiesScannerInputAndHandlesOversizedRows(t *testing.T) {
	var bodies []string
	write := func(_ context.Context, batch log.Logs) (int64, error) {
		rows := batch.Resources[0].Scopes[0].Records
		for _, row := range rows {
			bodies = append(bodies, string(row.Body))
		}
		return int64(len(rows)), nil
	}
	ctx := t.Context()
	batch := NewBatch(write, Limits{Rows: 4, Bytes: len(first) + len(second)})
	event := gh.Event{Raw: []byte(first)}
	require.NoError(t, event.Parse())
	require.NoError(t, batch.Add(ctx, event))
	clear(event.Raw)
	oversized := strings.Replace(third, "same timestamp", strings.Repeat("x", 200), 1)
	require.NoError(t, Load(ctx, strings.NewReader(oversized), batch, 1024))
	require.Equal(t, []string{first, oversized}, bodies)
}
