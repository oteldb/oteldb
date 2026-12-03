package clusterquery_test

import (
	"testing"

	promstorage "github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	sigmetric "github.com/oteldb/storage/signal/metric"

	"github.com/oteldb/oteldb/internal/clusterquery"
	"github.com/oteldb/oteldb/internal/etcdtest"
	"github.com/oteldb/oteldb/internal/storagebackend"
)

// TestBackendServesFromCluster is the whole premise of the stateless node: the query stack built
// over a routed cluster view must answer the same way it does over a local engine, without any of
// it knowing the data is remote.
func TestBackendServesFromCluster(t *testing.T) {
	t.Parallel()

	const shards = 2

	endpoint := etcdtest.Start(t)

	keys := shardKeys(shards)
	startNode(t, endpoint, "node-a", map[string][]string{
		keys[0]: {"up"},
		keys[1]: {"http_requests_total"},
	})

	b := storagebackend.NewQuery(clusterquery.New(openRouter(t, endpoint, 1, shards), 0))

	q, err := b.Querier(0, 1000)
	require.NoError(t, err)

	t.Cleanup(func() { _ = q.Close() })

	values, _, err := q.LabelValues(t.Context(), "__name__", nil)
	require.NoError(t, err)

	// Both shards' series, reached through the label endpoint's enumeration seam.
	assert.Equal(t, []string{"http_requests_total", "up"}, values)
}

func TestBackendPushesMetricLabelLimitToShards(t *testing.T) {
	t.Parallel()
	const shards = 2
	endpoint := etcdtest.Start(t)
	keys := shardKeys(shards)
	node := startNode(t, endpoint, "node-a", map[string][]string{
		keys[0]: {"a", "e", "f", "g"},
		keys[1]: {"a", "b", "c", "d"},
	})

	b := storagebackend.NewQuery(clusterquery.New(openRouter(t, endpoint, 1, shards), 0))
	q, err := b.Querier(0, 1000)
	require.NoError(t, err)
	t.Cleanup(func() { _ = q.Close() })

	hint := &promstorage.LabelHints{Limit: 2}
	values, _, err := q.LabelValues(t.Context(), "__name__", hint)
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, values)
	names, _, err := q.LabelNames(t.Context(), hint)
	require.NoError(t, err)
	require.Equal(t, []string{"__name__", "route"}, names)

	node.mu.Lock()
	defer node.mu.Unlock()
	require.Len(t, node.labelRequests, 4)
	for _, req := range node.labelRequests {
		if len(req.Name) == 0 {
			require.Greater(t, req.Limit, 2, "the native index also enumerates hidden names")
		} else {
			require.Equal(t, 3, req.Limit)
		}
	}
}

// TestBackendRefusesIngest pins that a query-only backend says so rather than panicking on the
// engine it does not have.
func TestBackendRefusesIngest(t *testing.T) {
	t.Parallel()

	b := storagebackend.NewQuery(clusterquery.New(nil, 0))

	require.ErrorIs(t, b.WriteMetrics(t.Context(), sigmetric.Metrics{}), storagebackend.ErrNoEngine)
	require.ErrorIs(t, b.MaintainNow(t.Context()), storagebackend.ErrNoEngine)
	assert.Empty(t, b.Inspect().Tenants)
}
