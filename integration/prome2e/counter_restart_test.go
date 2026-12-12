package prome2e_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/oteldb/storage"
	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/signal"

	"github.com/oteldb/oteldb/integration"
	"github.com/oteldb/oteldb/internal/promapi"
	"github.com/oteldb/oteldb/internal/storagebackend"
)

func TestNativeClassicHistogramCounterRestart(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := t.TempDir()
	files, err := backendfile.New(filepath.Join(dir, "parts"))
	require.NoError(t, err)
	open := func() *storage.Storage {
		t.Helper()
		store, err := storage.Open(ctx, storage.Options{}, storage.WithBackend(files),
			storage.WithWALDir(filepath.Join(dir, "wal")), storage.WithFlushInterval(-1),
			storage.WithMetricIngestionDefaults())
		require.NoError(t, err)
		return store
	}
	store := open()
	t.Cleanup(func() { require.NoError(t, store.Close(context.WithoutCancel(ctx))) })
	backend := storagebackend.New(store)
	base := time.Unix(1_700_000_000, 0)
	timeAt := func(s int) pcommon.Timestamp {
		return pcommon.NewTimestampFromTime(base.Add(time.Duration(s) * time.Second))
	}
	write := func(start, end int, counts []uint64, total uint64) {
		t.Helper()
		md := pmetric.NewMetrics()
		metric := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
		metric.SetName("restart_duration")
		histogram := metric.SetEmptyHistogram()
		histogram.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
		point := histogram.DataPoints().AppendEmpty()
		point.SetStartTimestamp(timeAt(start))
		point.SetTimestamp(timeAt(end))
		point.ExplicitBounds().FromRaw([]float64{0.025, 0.05})
		point.BucketCounts().FromRaw(counts)
		point.SetCount(total)
		require.NoError(t, backend.ConsumeMetrics(ctx, md))
	}
	// Match the old and new storage processes on Aorus. The first cumulative
	// bucket rises, the second is flat, and +Inf drops across the same reset.
	write(-120, 10, []uint64{3, 2, 15}, 20)
	require.NoError(t, store.Admin().Flush(ctx, "default", signal.Metric))
	write(30, 70, []uint64{5, 0, 0}, 5)

	check := func(t *testing.T) {
		t.Helper()
		_, client := setupDB(t, integration.TraceProvider(t), backend)
		at := promapi.NewOptPrometheusTimestamp(getPromTS(timeAt(70)))
		rates, err := client.GetQuery(ctx, promapi.GetQueryParams{
			Query: `rate(restart_duration_bucket[70s])`, Time: at,
		})
		require.NoError(t, err)
		require.Equal(t, promapi.VectorData, rates.Data.Type)
		require.Len(t, rates.Data.Vector.Result, 3)
		for _, sample := range rates.Data.Vector.Result {
			got, ok := sample.Value.HistogramOrValue.GetStringFloat64()
			require.True(t, ok)
			require.InDelta(t, 5.0/60, got, 1e-12, "bucket %v", sample.Metric)
		}
		count, err := client.GetQuery(ctx, promapi.GetQueryParams{
			Query: `count_over_time(restart_duration_bucket{le="0.05"}[70s])`, Time: at,
		})
		require.NoError(t, err)
		require.Len(t, count.Data.Vector.Result, 1)
		samples, ok := count.Data.Vector.Result[0].Value.HistogramOrValue.GetStringFloat64()
		require.True(t, ok)
		require.Equal(t, 3.0, samples, "the zero is visible to raw sample queries")
		quantile, err := client.GetQuery(ctx, promapi.GetQueryParams{
			Query: `histogram_quantile(0.95, sum by(le)(rate(restart_duration_bucket[70s])))`, Time: at,
		})
		require.NoError(t, err)
		require.Empty(t, quantile.Infos)
		require.Len(t, quantile.Data.Vector.Result, 1)
		v, ok := quantile.Data.Vector.Result[0].Value.HistogramOrValue.GetStringFloat64()
		require.True(t, ok)
		require.InDelta(t, 0.02375, v, 1e-12)
	}
	t.Run("head and parts", check)
	require.NoError(t, store.Admin().Flush(ctx, "default", signal.Metric))
	require.Equal(t, 2, store.Inspect().Tenants[0].Signals[0].Parts)
	require.NoError(t, store.Admin().CompactNow(ctx, "default", signal.Metric))
	require.Equal(t, 1, store.Inspect().Tenants[0].Signals[0].Parts)
	require.NoError(t, store.Close(ctx))
	store = open()
	backend = storagebackend.New(store)
	t.Run("compacted and reopened", check)
}
