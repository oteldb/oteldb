package clusterquery_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/cluster/etcd"
	"github.com/oteldb/storage/signal"
	siglog "github.com/oteldb/storage/signal/log"

	"github.com/oteldb/oteldb/internal/clusterquery"
	"github.com/oteldb/oteldb/internal/etcdtest"
)

func TestColumnValuesLimitThroughCluster(t *testing.T) {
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
			Self: etcd.Member{ID: "log-values", Addr: "127.0.0.1:0"},
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close(context.Background())) })

	for part, names := range [][2]string{{"a", "b"}, {"y", "z"}} {
		var logs siglog.Logs
		scope := logs.AddResource().AddScope()
		for row, name := range names {
			rec := scope.AddRecord()
			rec.Timestamp = int64(10 + part*10 + row)
			rec.Attributes = signal.NewAttributes(signal.KeyValue{Key: []byte("id"), Value: signal.StringValue([]byte(name))})
		}
		_, err := node.WriteLogs(ctx, logs)
		require.NoError(t, err)
		require.NoError(t, node.Admin().Flush(ctx, cluster.DefaultTenant, signal.Log))
	}

	source := clusterquery.New(openRouter(t, endpoint, 1, 1), 0)
	req := storage.ValuesRequest{Signal: signal.Log, AttrKey: []byte("id"), Limit: 2}
	exact, err := source.ColumnValues(ctx, cluster.DefaultTenant, req)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("a"), []byte("b")}, exact)

	req.StopAtLimit = true
	sampled, err := source.ColumnValues(ctx, cluster.DefaultTenant, req)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("y"), []byte("z")}, sampled)
}
