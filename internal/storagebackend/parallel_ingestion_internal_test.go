package storagebackend

import (
	"encoding/json"
	"testing"

	"github.com/go-faster/yaml"
	"github.com/stretchr/testify/require"
)

func TestRetiredMetricIngestionOptionsLoad(t *testing.T) {
	t.Parallel()
	const data = `{"backend":"file","metric_pressure_generations":2,"metric_disk_series":true,
		"metric_separate_series":true,"metric_series_chunks":false,"metric_async_pressure_flush":false,"metric_packed_wal":true}`
	var jsonConfig, yamlConfig Config
	require.NoError(t, json.Unmarshal([]byte(data), &jsonConfig))
	require.NoError(t, yaml.Unmarshal([]byte(data), &yamlConfig))
	require.NoError(t, jsonConfig.validate())
	require.Equal(t, jsonConfig, yamlConfig)
	require.Equal(t, Config{Backend: "file", MetricPressureGenerations: 2}, jsonConfig)
}
