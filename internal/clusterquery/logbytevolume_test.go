package clusterquery_test

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/cluster/etcd"
	"github.com/oteldb/storage/engine"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	siglog "github.com/oteldb/storage/signal/log"

	"github.com/oteldb/oteldb/internal/clusterquery"
	"github.com/oteldb/oteldb/internal/etcdtest"
)

func TestLogByteVolumeThroughCluster(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	endpoint := etcdtest.Start(t)
	dir := t.TempDir()
	be, err := file.New(filepath.Join(dir, "parts"))
	require.NoError(t, err)
	node, err := storage.Open(ctx, storage.Options{
		Backend: be, WALDir: filepath.Join(dir, "wal"),
		Cluster: &cluster.Config{
			Etcd: []string{endpoint}, Root: clusterRoot, RF: 1, PrivateBackend: true,
			Self: etcd.Member{ID: "log-volume", Addr: "127.0.0.1:0"},
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close(context.Background())) })
	source := clusterquery.New(openRouter(t, endpoint, 1, 1), 0)

	var logs siglog.Logs
	for _, name := range []string{"api", "other"} {
		resource := logs.AddResource()
		resource.Resource.Attributes = signal.NewAttributes(
			signal.KeyValue{Key: []byte("service.name"), Value: signal.StringValue([]byte(name))},
		)
		scope := resource.AddScope()
		for i, text := range []string{"hello", "", "é"} {
			row := scope.AddRecord()
			row.Timestamp = 10 + int64(i)*5
			row.Body = []byte(text)
		}
	}
	written, err := node.WriteLogs(ctx, logs)
	require.NoError(t, err)
	require.EqualValues(t, 6, written.Accepted)
	require.NoError(t, node.Admin().Flush(ctx, cluster.DefaultTenant, signal.Log))

	// This matcher is opaque to the owner. The router checks it against each returned stream.
	matcher := fetch.Matcher{Name: []byte("service.name"), Match: func(v signal.Value) bool {
		return bytes.Equal(v.Str(), []byte("api"))
	}}
	got, err := source.LogByteVolume(ctx, cluster.DefaultTenant, 15, 20,
		engine.WindowSpec{Step: 5, Window: 10, Anchor: 15}, []fetch.Matcher{matcher})
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, []engine.WindowAgg{
		{End: 15, SeriesAgg: engine.SeriesAgg{Rows: 2, Count: 2, Sum: 5}},
		{End: 20, SeriesAgg: engine.SeriesAgg{Rows: 2, Count: 2, Sum: 2}},
	}, got[0].Windows)
}
