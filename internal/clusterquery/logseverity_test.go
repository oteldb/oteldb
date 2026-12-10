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

func TestLogSeverityThroughCluster(t *testing.T) {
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
			Self: etcd.Member{ID: "log-severity", Addr: "127.0.0.1:0"},
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close(context.Background())) })
	source := clusterquery.New(openRouter(t, endpoint, 1, 1), 0)

	var logs siglog.Logs
	scope := logs.AddResource().AddScope()
	scope.AddRecord().Timestamp = 10
	row := scope.AddRecord()
	row.Timestamp = 20
	row.SeverityText = []byte("custom")
	_, err = node.WriteLogs(ctx, logs)
	require.NoError(t, err)

	for _, tc := range []struct {
		name  string
		flush bool
	}{
		{"head", false},
		{"flushed", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.flush {
				require.NoError(t, node.Admin().Flush(ctx, cluster.DefaultTenant, signal.Log))
			}
			for _, check := range []struct {
				end  int64
				want bool
			}{{19, false}, {20, true}} {
				local, err := node.HasLogSeverity(ctx, cluster.DefaultTenant, 10, check.end)
				require.NoError(t, err)
				require.Equal(t, check.want, local)
				remote, err := source.HasLogSeverity(ctx, cluster.DefaultTenant, 10, check.end)
				require.NoError(t, err)
				require.Equal(t, check.want, remote)
			}
		})
	}
}
