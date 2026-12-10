package storagebackend

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/oteldb/storage"
	"github.com/oteldb/storage/signal"
	siglog "github.com/oteldb/storage/signal/log"

	"github.com/oteldb/oteldb/internal/logql"
)

func TestLogFetchGuardedBodyProjection(t *testing.T) {
	t.Parallel()

	store, err := storage.InMemory()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })
	backend := New(store)

	input := plog.NewLogs()
	res := input.ResourceLogs().AppendEmpty()
	res.Resource().Attributes().PutStr("job", "archive")
	row := res.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	row.SetTimestamp(100)
	row.Attributes().PutStr("event.id", "123")
	row.Body().SetStr(`{"repo":"owner/project"}`)
	require.NoError(t, backend.ConsumeLogs(t.Context(), input))
	require.NoError(t, store.Admin().Flush(t.Context(), "default", signal.Log))

	n := &logStreamNode{
		q: backend.Logs(),
		selector: []logql.LabelMatcher{
			{Label: "job", Op: logql.OpEq, Value: "archive"},
		},
	}
	batches, pushed, err := n.fetchBatches(t.Context(), 90, 110, fetchOptions{
		bodyProjectionLabels: []logql.Label{"repo"},
	})
	require.NoError(t, err)
	require.True(t, pushed)
	require.Len(t, batches, 1)
	require.Len(t, batches[0].Columns, 1)
	require.Equal(t, siglog.ColBody, batches[0].Columns[0].Name)
}
