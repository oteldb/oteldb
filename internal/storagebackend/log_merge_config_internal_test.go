package storagebackend

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/go-faster/yaml"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/recordengine"
	"github.com/oteldb/storage/signal"
)

func TestLogMergeConfig(t *testing.T) {
	t.Parallel()

	archiveTier := recordengine.LogMergeTier{
		BodyChunkBytes:         2 << 20,
		BodyBloom:              recordengine.BodyBloomPaged,
		BloomBudgetPercent:     6,
		BloomFalsePositiveRate: 0.02,
	}
	for _, tc := range []struct {
		name   string
		yaml   string
		tenant signal.TenantID
		want   recordengine.LogMergeConfig
	}{
		{name: "omitted", yaml: "backend: file"},
		{
			name: "archive tenant",
			yaml: `log_merge:
  tenant: gh-archive-live
  small: &archive
    body_chunk_bytes: 2MiB
    body_bloom: paged
    bloom_budget_percent: 6
    bloom_false_positive_rate: 0.02
  large: *archive`,
			tenant: "gh-archive-live",
			want:   recordengine.LogMergeConfig{Small: archiveTier, Large: archiveTier},
		},
		{
			name: "independent tiers for all tenants",
			yaml: `log_merge:
  small:
    body_bloom: legacy
  large:
    output_bytes: 512MiB
    body_bloom: part_only`,
			want: recordengine.LogMergeConfig{
				Small: recordengine.LogMergeTier{BodyBloom: recordengine.BodyBloomLegacy},
				Large: recordengine.LogMergeTier{OutputBytes: 512 << 20, BodyBloom: recordengine.BodyBloomPartOnly},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var cfg Config
			require.NoError(t, yaml.Unmarshal([]byte(tc.yaml), &cfg))
			opt, err := cfg.LogMerge.option()
			require.NoError(t, err)
			got := applyOption(t, opt)
			require.Equal(t, tc.tenant, got.LogMergeTenant)
			require.Equal(t, tc.want, got.LogMerge)
		})
	}
}

func TestLogMergeConfigRejectsInvalidTier(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		field string
		tier  LogMergeTierConfig
	}{
		{"output_bytes", LogMergeTierConfig{OutputBytes: -1}},
		{"body_chunk_bytes", LogMergeTierConfig{BodyChunkBytes: -1}},
		{"body_bloom", LogMergeTierConfig{BodyBloom: "unknown"}},
		{"bloom_budget_percent", LogMergeTierConfig{BloomBudgetPercent: 101}},
		{"bloom_false_positive_rate", LogMergeTierConfig{BloomFalsePositiveRate: math.NaN()}},
	} {
		t.Run(tc.field, func(t *testing.T) {
			t.Parallel()
			_, err := (LogMergeConfig{Small: tc.tier}).option()
			require.ErrorContains(t, err, "small: "+tc.field)
			_, err = (LogMergeConfig{Large: tc.tier}).option()
			require.ErrorContains(t, err, "large: "+tc.field)
		})
	}
}

func TestLogMergeConfigJSON(t *testing.T) {
	t.Parallel()

	var cfg Config
	require.NoError(t, json.Unmarshal([]byte(`{"log_merge":{"large":{"body_chunk_bytes":"4MiB","body_bloom":"paged"}}}`), &cfg))
	opt, err := cfg.LogMerge.option()
	require.NoError(t, err)
	got := applyOption(t, opt)
	require.Equal(t, recordengine.LogMergeTier{BodyChunkBytes: 4 << 20, BodyBloom: recordengine.BodyBloomPaged}, got.LogMerge.Large)
}
