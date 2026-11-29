package storagebackend

import (
	"encoding/json"
	"testing"

	"github.com/go-faster/yaml"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/oteldb/internal/xbytes"
)

func TestMetricLayoutOptions(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, data string
		bytes      int64
		cacheBytes int64
		chunks     bool
		err        string
		parseError bool
	}{
		{name: "defaults", data: "{}"},
		{name: "chunks", data: "backend: file\nmetric_series_chunks: true", chunks: true},
		{name: "bounded", data: "backend: file\nmetric_resident_head_bytes: 16 MiB", bytes: 16 << 20},
		{name: "head-target", data: "metric_resident_head_bytes: 8 MiB", bytes: 8 << 20},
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
			if tc.err != "" {
				require.ErrorContains(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			opts := storeOptions(cfg, cacheSettings{MaxQuery: 123})
			require.Equal(t, tc.chunks, opts.MetricSeriesChunks)
			require.Equal(t, tc.bytes, opts.MetricResidentHeadBytes)
			require.Equal(t, tc.cacheBytes, opts.MetricSeriesCacheBytes)
			require.EqualValues(t, 123, opts.MaxQueryBytes)
		})
	}
	var cfg Config
	require.NoError(t, json.Unmarshal([]byte(`{"backend":"file","metric_series_chunks":true,"metric_resident_head_bytes":"32 MiB","metric_series_cache_bytes":"64 MiB"}`), &cfg))
	require.NoError(t, cfg.validate())
	require.True(t, cfg.MetricSeriesChunks)
	require.EqualValues(t, 32<<20, *cfg.MetricResidentHeadBytes)
	require.EqualValues(t, 64<<20, *cfg.MetricSeriesCacheBytes)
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
