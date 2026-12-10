package logqlmetric

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/oteldb/internal/iterators"
	"github.com/oteldb/oteldb/internal/logql"
	"github.com/oteldb/oteldb/internal/logql/logqlengine/logqlabels"
	"github.com/oteldb/oteldb/internal/otelstorage"
)

func TestCountOverTimeStepsMatchesRangeAggregation(t *testing.T) {
	t.Parallel()

	const ms = time.Millisecond
	const second = time.Second
	start := time.Unix(1_700_000_000, 137)
	a := logqlabels.AggregatedLabelsFromMap(map[string]string{"repo": "a"})
	b := logqlabels.AggregatedLabelsFromMap(map[string]string{"repo": "b"})

	for _, tt := range []struct {
		name        string
		window      time.Duration
		step        time.Duration
		queryLength time.Duration
	}{
		{name: "instant", window: 2 * second},
		{name: "one step with trailing fraction", window: second, step: second, queryLength: second - 1},
		{name: "overlap", window: 2 * second, step: 250 * ms, queryLength: 6 * second},
		{name: "fractional overlap", window: 650 * ms, step: 200 * ms, queryLength: 2 * second},
		{name: "non-overlap", window: 500 * ms, step: second, queryLength: 6 * second},
		{name: "adjacent", window: second, step: second, queryLength: 6 * second},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var samples []SampledEntry
			for j, at := range []time.Duration{
				-2 * second, -2*second + 1, -second, -500 * ms, -500*ms + 1,
				0, 0, 75 * ms, 100 * ms, 250 * ms, 500 * ms, second - 1, second, second + 1, 4 * second,
			} {
				set := a
				if j%3 == 0 {
					set = b
				}
				samples = append(samples, SampledEntry{
					Timestamp: otelstorage.NewTimestampFromTime(start.Add(at)), Sample: 1, Set: set,
				})
			}
			expr := &logql.RangeAggregationExpr{Op: logql.RangeOpCount, Range: logql.LogRangeExpr{Range: tt.window}}
			end := start.Add(tt.queryLength)
			want, err := RangeAggregation(iterators.Slice(samples), expr, start, end, tt.step)
			require.NoError(t, err)
			got := CountOverTimeSteps(iterators.Slice(samples), start, end, tt.step, tt.window)
			t.Cleanup(func() {
				require.NoError(t, want.Close())
				require.NoError(t, got.Close())
			})

			var actual, expected Step
			for want.Next(&expected) {
				require.True(t, got.Next(&actual))
				require.Equal(t, expected.Timestamp, actual.Timestamp)
				require.ElementsMatch(t, expected.Samples, actual.Samples)
			}
			require.False(t, got.Next(&actual))
			require.NoError(t, got.Err())
			require.NoError(t, want.Err())
		})
	}
}
