package lokie2e_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/oteldb/storage"
	"github.com/oteldb/storage/backend/backendtest"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"

	"github.com/oteldb/oteldb/integration"
	"github.com/oteldb/oteldb/internal/logstorage"
	"github.com/oteldb/oteldb/internal/lokiapi"
	"github.com/oteldb/oteldb/internal/storagebackend"
)

func TestStorageLabelNamesConstantSeverity(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	files, err := file.New(t.TempDir())
	require.NoError(t, err)
	counted := backendtest.NewSizedByteCounter(files)
	store, err := storage.Open(ctx, storage.Options{
		Backend: counted, Durability: storage.DurabilityEphemeral, MaxQueryBytes: 2 << 20,
	}, storage.WithFlushInterval(-1))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })
	backend := storagebackend.New(store)
	q := backend.Logs()
	client := setupDB(t, integration.TraceProvider(t), q, q)

	const rows = 32 << 10
	base := pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0))
	logs := plog.NewLogs()
	resource := logs.ResourceLogs().AppendEmpty()
	resource.Resource().Attributes().PutStr("service.name", "archive")
	records := resource.ScopeLogs().AppendEmpty().LogRecords()
	records.EnsureCapacity(rows)
	for i := range rows {
		rec := records.AppendEmpty()
		rec.SetTimestamp(base + pcommon.Timestamp(i)*pcommon.Timestamp(time.Millisecond))
		rec.Body().SetStr("event")
	}
	require.NoError(t, backend.ConsumeLogs(ctx, logs))
	require.NoError(t, store.Admin().Flush(ctx, "default", signal.Log))

	start := base
	end := base + pcommon.Timestamp(rows)*pcommon.Timestamp(time.Millisecond)
	counted.Reset()
	present, err := store.HasLogSeverity(ctx, "default", int64(start), int64(end))
	require.NoError(t, err)
	require.False(t, present)
	require.Zero(t, counted.Reads(), counted.Report())

	resp, err := client.Labels(ctx, lokiapi.LabelsParams{
		Start: lokiapi.NewOptLokiTime(asLokiTime(start)),
		End:   lokiapi.NewOptLokiTime(asLokiTime(end)),
	})
	require.NoError(t, err)
	require.Equal(t, []string{"service_name"}, resp.Data)

	// A source predating the presence capability runs the old severity projection.
	oldSource := struct{ storagebackend.Source }{store}
	_, err = storagebackend.NewQuery(oldSource).Logs().LabelNames(ctx, logstorage.LabelsOptions{
		Start: start.AsTime(), End: end.AsTime(),
	})
	require.ErrorIs(t, err, readbudget.ErrExceeded)
}

func TestStorageLabelNamesSeverityTimeWindow(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	files, err := file.New(t.TempDir())
	require.NoError(t, err)
	store, err := storage.Open(ctx, storage.Options{Backend: files, Durability: storage.DurabilityEphemeral},
		storage.WithFlushInterval(-1))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })
	backend := storagebackend.New(store)
	q := backend.Logs()
	client := setupDB(t, integration.TraceProvider(t), q, q)
	base := pcommon.NewTimestampFromTime(time.Unix(1_700_000_000, 0))
	sec := pcommon.Timestamp(time.Second)
	for _, fixture := range [][]struct {
		second int
		level  plog.SeverityNumber
		text   string
	}{
		{{1, plog.SeverityNumberInfo, ""}, {9, plog.SeverityNumberInfo, ""}},
		{{20, plog.SeverityNumberUnspecified, ""}, {24, plog.SeverityNumberUnspecified, "custom"}, {27, plog.SeverityNumberWarn, ""}},
	} {
		logs := plog.NewLogs()
		resource := logs.ResourceLogs().AppendEmpty()
		resource.Resource().Attributes().PutStr("service.name", "archive")
		recs := resource.ScopeLogs().AppendEmpty().LogRecords()
		for _, row := range fixture {
			rec := recs.AppendEmpty()
			rec.SetTimestamp(base + pcommon.Timestamp(row.second)*sec)
			rec.SetSeverityNumber(row.level)
			rec.SetSeverityText(row.text)
		}
		require.NoError(t, backend.ConsumeLogs(ctx, logs))
		require.NoError(t, store.Admin().Flush(ctx, "default", signal.Log))
	}

	for _, test := range []struct {
		name       string
		start, end int
		levels     bool
	}{
		{"constant in window", 0, 10, true},
		{"constant part timestamp gap", 3, 5, false},
		{"boundary includes endpoint", 5, 9, true},
		{"variable part without a level in window", 19, 23, false},
		{"variable text", 23, 25, true},
		{"variable number", 26, 28, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			resp, err := client.Labels(ctx, lokiapi.LabelsParams{
				Start: lokiapi.NewOptLokiTime(asLokiTime(base + pcommon.Timestamp(test.start)*sec)),
				End:   lokiapi.NewOptLokiTime(asLokiTime(base + pcommon.Timestamp(test.end)*sec)),
			})
			require.NoError(t, err)
			require.Equal(t, test.levels, slices.Contains(resp.Data, logstorage.LabelSeverity))
			require.Equal(t, test.levels, slices.Contains(resp.Data, logstorage.LabelDetectedLevel))
		})
	}
}
