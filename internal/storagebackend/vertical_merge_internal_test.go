package storagebackend

import (
	"testing"

	"github.com/go-faster/yaml"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/signal"
)

func TestRecordVerticalMergeSignalsConfig(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		yaml string
		want []signal.Signal
	}{
		{name: "omitted", yaml: "backend: file"},
		{name: "empty", yaml: "record_vertical_merge_signals: []", want: []signal.Signal{}},
		{
			name: "selected",
			yaml: "record_vertical_merge_signals: [log, exemplar]",
			want: []signal.Signal{signal.Log, signal.Exemplar},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var cfg Config
			require.NoError(t, yaml.Unmarshal([]byte(tc.yaml), &cfg))
			signals, err := parseRecordVerticalMergeSignals(cfg.RecordVerticalMergeSignals)
			require.NoError(t, err)
			require.Equal(t, tc.want, signals)
		})
	}

	_, err := parseRecordVerticalMergeSignals([]string{"trcae"})
	require.ErrorContains(t, err, "record_vertical_merge_signals")
}
