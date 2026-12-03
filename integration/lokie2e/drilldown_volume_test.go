package lokie2e_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/oteldb/storage"
	"github.com/oteldb/storage/engine"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"

	"github.com/oteldb/oteldb/integration"
	"github.com/oteldb/oteldb/internal/logql/logqlengine"
	"github.com/oteldb/oteldb/internal/lokiapi"
	"github.com/oteldb/oteldb/internal/lokihandler"
	"github.com/oteldb/oteldb/internal/storagebackend"
)

type drilldownVolumeSource struct {
	*storage.Storage
	calls atomic.Int64
}

func (s *drilldownVolumeSource) LogByteVolume(
	ctx context.Context, tenant signal.TenantID, start, end int64, spec engine.WindowSpec, matchers []fetch.Matcher,
) ([]engine.NamedWindowAgg, error) {
	s.calls.Add(1)
	return s.Storage.LogByteVolume(ctx, tenant, start, end, spec, matchers)
}

func TestNativeDrilldownVolumeCountsStreams(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	provider := integration.TraceProvider(t)
	store, err := storage.InMemory()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })
	ingest := storagebackend.New(store)
	src := &drilldownVolumeSource{Storage: store}
	q := storagebackend.NewQuery(src).Logs()

	now := time.Unix(1700000000, 0)
	batch := plog.NewLogs()
	for i, name := range []string{"api", "api", "jobs", "skip"} {
		resource := batch.ResourceLogs().AppendEmpty()
		attrs := resource.Resource().Attributes()
		attrs.PutStr("service.name", name)
		attrs.PutInt("stream", int64(i))
		rows := resource.ScopeLogs().AppendEmpty().LogRecords()
		for range i + 1 {
			rec := rows.AppendEmpty()
			rec.SetTimestamp(pcommon.NewTimestampFromTime(now.Add(time.Second)))
			rec.Body().SetStr("body")
		}
	}
	require.NoError(t, ingest.ConsumeLogs(ctx, batch))

	opts := lokihandler.LokiAPIOptions{DrilldownEnabled: true}
	optimized := setupDBWithOptimizers(t, provider, q, q, []logqlengine.Optimizer{&storagebackend.LogQLOptimizer{}}, opts)
	oracle := setupDBWithOptimizers(t, provider, q, q, nil, opts)
	params := lokiapi.QueryVolumeParams{
		Query: lokiapi.NewOptString(`{service_name=~"api|jobs"}`),
		Start: lokiapi.NewOptLokiTime(asLokiTime(pcommon.NewTimestampFromTime(now))),
		End:   lokiapi.NewOptLokiTime(asLokiTime(pcommon.NewTimestampFromTime(now.Add(time.Minute)))),
	}

	check := func() {
		t.Helper()
		got, err := optimized.QueryVolume(ctx, params)
		require.NoError(t, err)
		want, err := oracle.QueryVolume(ctx, params)
		require.NoError(t, err)
		v, ok := got.Data.GetVectorResult()
		require.True(t, ok)
		w, ok := want.Data.GetVectorResult()
		require.True(t, ok)
		require.Len(t, v.Result, 2)
		require.ElementsMatch(t, w.Result, v.Result)
	}

	check()
	require.EqualValues(t, 1, src.calls.Load(), "the volume query should request owner counts")

	// A per-record alias can affect this selector or grouping, so preserve the row path.
	batch = plog.NewLogs()
	rec := batch.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	rec.SetTimestamp(pcommon.NewTimestampFromTime(now.Add(2 * time.Second)))
	rec.Attributes().PutStr("service_name", "api")
	require.NoError(t, ingest.ConsumeLogs(ctx, batch))
	check()
	require.EqualValues(t, 1, src.calls.Load(), "per-record service names require the existing row path")
}
