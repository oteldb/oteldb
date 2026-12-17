package storagebackend

import (
	"encoding/json"
	"testing"

	"github.com/go-faster/yaml"
	"github.com/oteldb/storage/signal"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/oteldb/internal/xbytes"
)

func TestMetricLayoutOptions(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, data string
		bytes      int64
		rotation   int64
		cacheBytes int64
		references bool
		err        string
		parseError bool
	}{
		{name: "defaults", data: "{}"},
		{name: "compact series references", data: "backend: file\nmetric_compact_series_references: true\nmetric_series_cache_bytes: 64 MiB", cacheBytes: 64 << 20, references: true},
		{name: "ephemeral references", data: "backend: memory\nmetric_compact_series_references: true", err: "metric_compact_series_references requires a durable"},
		{name: "bounded", data: "backend: file\nmetric_resident_head_bytes: 16 MiB\nmetric_series_cache_bytes: 64 MiB", bytes: 16 << 20, cacheBytes: 64 << 20},
		{name: "head-target", data: "metric_resident_head_bytes: 8 MiB", bytes: 8 << 20},
		{
			name:     "cluster-rotation-with-automatic-head",
			data:     "backend: file\ncluster:\n  etcd: [http://etcd:2379]\nmetric_head_rotation_bytes: 192 MiB\nmetric_series_cache_bytes: 64 MiB",
			rotation: 192 << 20, cacheBytes: 64 << 20,
		},
		{name: "standalone-rotation-over-limit", data: "backend: file\nmetric_head_rotation_bytes: 192 MiB", err: "metric_head_rotation_bytes"},
		{name: "zero", data: "metric_resident_head_bytes: 0", err: "must be positive"},
		{name: "negative", data: "metric_resident_head_bytes: -1 MiB", parseError: true},
		{name: "cache", data: "backend: file\nmetric_series_cache_bytes: 64 MiB", cacheBytes: 64 << 20},
		{name: "cache-target", data: "metric_series_cache_bytes: 8 MiB", cacheBytes: 8 << 20},
		{name: "cache-zero", data: "metric_series_cache_bytes: 0", err: "metric_series_cache_bytes: must be positive"},
		{name: "cache-negative", data: "metric_series_cache_bytes: -1 MiB", parseError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var cfg Config
			err := yaml.Unmarshal([]byte(tc.data), &cfg)
			if tc.parseError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			cfg.SetDefaults()
			err = cfg.validate()
			if tc.references && signal.MetricSeriesIDBits == 64 {
				require.ErrorContains(t, err, "incompatible with the 64-bit metric ID build")
				return
			}
			if tc.err != "" {
				require.ErrorContains(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			opts := storeOptions(cfg, cacheSettings{MaxQuery: 123})
			require.Equal(t, tc.bytes, opts.MetricResidentHeadBytes)
			require.Equal(t, tc.rotation, opts.MetricHeadRotationBytes)
			require.Equal(t, tc.cacheBytes, opts.MetricSeriesCacheBytes)
			require.Equal(t, tc.references, opts.MetricSeriesReferences)
			require.EqualValues(t, 123, opts.MaxQueryBytes)
		})
	}
	var cfg Config
	require.NoError(t, json.Unmarshal([]byte(`{"backend":"file","metric_compact_series_references":true,"metric_resident_head_bytes":"32 MiB","metric_series_cache_bytes":"64 MiB"}`), &cfg))
	err := cfg.validate()
	if signal.MetricSeriesIDBits == 64 {
		require.ErrorContains(t, err, "incompatible with the 64-bit metric ID build")
	} else {
		require.NoError(t, err)
	}
	require.True(t, cfg.MetricCompactSeriesReferences)
	require.EqualValues(t, 32<<20, *cfg.MetricResidentHeadBytes)
	require.EqualValues(t, 64<<20, *cfg.MetricSeriesCacheBytes)
}

func TestRemovedMetric64BitSeriesIDsConfig(t *testing.T) {
	t.Parallel()
	const message = "metric_64bit_series_ids moved to the oteldb_metric_series_ids_64 build tag"
	var cfg Config
	require.ErrorContains(t, yaml.Unmarshal([]byte("metric_64bit_series_ids: true"), &cfg), message)
	require.ErrorContains(t, json.Unmarshal([]byte(`{"metric_64bit_series_ids":true}`), &cfg), message)
}

func TestMetricResidentHeadValidation(t *testing.T) {
	t.Parallel()
	for _, value := range []xbytes.Bytes{-1, 0} {
		cfg := Config{MetricResidentHeadBytes: new(value)}
		err := cfg.validate()
		require.ErrorContains(t, err, "metric_resident_head_bytes")
	}
}

func TestMetricSeriesCacheValidation(t *testing.T) {
	t.Parallel()
	for _, value := range []xbytes.Bytes{-1, 0} {
		cfg := Config{MetricSeriesCacheBytes: new(value)}
		err := cfg.validate()
		require.ErrorContains(t, err, "metric_series_cache_bytes")
	}
}

func TestDefaultMetricSeriesCacheBytes(t *testing.T) {
	t.Parallel()

	cluster := &ClusterConfig{
		Etcd:            []string{"http://etcd:2379"},
		RF:              2,
		ShardsPerTenant: 4,
	}
	for _, tt := range []struct {
		name   string
		config *ClusterConfig
		memory int64
		want   int64
	}{
		{name: "small standalone", memory: 1 << 30, want: (1 << 30) / 12},
		{name: "large standalone", memory: 14 << 30, want: 512 << 20},
		{name: "inactive cluster", config: &ClusterConfig{ShardsPerTenant: 4}, memory: 14 << 30, want: 512 << 20},
		{name: "four local shards", config: cluster, memory: 7 << 30, want: (7 << 30) / 48},
		{name: "fallback divided across shards", config: cluster, want: 128 << 20},
		{name: "large cluster", config: cluster, memory: 128 << 30, want: 512 << 20},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, defaultMetricSeriesCacheBytes(tt.config, tt.memory))
		})
	}
}
