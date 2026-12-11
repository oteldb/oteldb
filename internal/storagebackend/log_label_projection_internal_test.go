package storagebackend

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	siglog "github.com/oteldb/storage/signal/log"

	"github.com/oteldb/oteldb/internal/logql/logqlengine"
)

type logProjectionSpy struct {
	columnBenchmarkSource
	projection []string
}

func (s *logProjectionSpy) LogFetcher(...signal.TenantID) fetch.Fetcher { return s }

func (s *logProjectionSpy) Fetch(ctx context.Context, req fetch.Request) (fetch.Iterator, error) {
	s.projection = req.Projection
	return s.columnBenchmarkSource.Fetch(ctx, req)
}

func TestLogMetricProjection(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, query string
		want        []string
	}{
		{
			name:  "stored labels only",
			query: `avg_over_time({job="archive"} | unwrap duration(v) [5s]) by (handler)`,
			want:  []string{siglog.ColAttrs},
		},
		{
			name:  "body and stored labels",
			query: `avg_over_time({job="archive"} |= "match" | unwrap duration(v) [5s]) by (handler)`,
			want:  []string{siglog.ColAttrs, siglog.ColBody},
		},
		{
			name:  "body parser",
			query: `avg_over_time({job="archive"} | json v="duration" | unwrap duration(v) [5s]) by (handler)`,
		},
		{
			name:  "severity read from selector",
			query: `avg_over_time({detected_level="info"} | unwrap duration(v) [5s]) by (handler)`,
			want:  []string{siglog.ColAttrs, siglog.ColSeverity, siglog.ColSeverityText},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			source := new(logProjectionSpy)
			backend := NewQuery(source)
			eng, err := logqlengine.NewEngine(backend.Logs(), logqlengine.Options{})
			require.NoError(t, err)
			query, err := eng.NewQuery(t.Context(), tc.query)
			require.NoError(t, err)
			now := time.Unix(1_700_000_000, 0)
			_, err = query.Eval(t.Context(), logqlengine.EvalParams{Start: now, End: now})
			require.NoError(t, err)
			require.ElementsMatch(t, tc.want, source.projection)
		})
	}
}
