package storagebackend

import (
	"testing"

	"github.com/go-faster/yaml"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage"
)

func TestMetricCompactionDuplicatePolicyConfig(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		yaml      string
		want      storage.MetricCompactionDuplicatePolicy
		wantError bool
	}{
		{name: "default", yaml: "backend: file"},
		{name: "any", yaml: "metric_compaction_duplicate_policy: any", want: storage.MetricCompactionDuplicateAny},
		{
			name: "last write wins", yaml: "metric_compaction_duplicate_policy: last_write_wins",
			want: storage.MetricCompactionDuplicateLastWriteWins,
		},
		{name: "invalid", yaml: "metric_compaction_duplicate_policy: other", wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var cfg Config
			require.NoError(t, yaml.Unmarshal([]byte(tc.yaml), &cfg))
			err := cfg.validate()
			if tc.wantError {
				require.ErrorContains(t, err, "metric_compaction_duplicate_policy")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, storeOptions(cfg, cacheSettings{}).MetricCompactionDuplicatePolicy)
		})
	}
}
