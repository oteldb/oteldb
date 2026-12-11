package traceqlengine

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/oteldb/internal/otelstorage"
	"github.com/oteldb/oteldb/internal/scarecrow"
	"github.com/oteldb/oteldb/internal/traceql"
	"github.com/oteldb/oteldb/internal/tracestorage"
)

func TestMetricsBucketBound(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		typ   traceql.StaticType
		input uint64
		bound float64
	}{
		{traceql.TypeDuration, 1, 0},
		{traceql.TypeDuration, 256, 256e-9},
		{traceql.TypeDuration, 257, 512e-9},
		{traceql.TypeInt, math.MaxUint64, 0},
		{traceql.TypeInt, 3, 4},
		{traceql.TypeInt, math.MaxInt64, 1 << 63},
		{traceql.TypeNumber, math.Float64bits(16), 0},
		{traceql.TypeNil, 0, 0},
	} {
		got, ok := metricsBucketBound(traceql.Static{Type: tt.typ, Data: tt.input})
		require.Equal(t, tt.bound > 0, ok, "%v %d", tt.typ, tt.input)
		require.Equal(t, tt.bound, got)
	}
}

func TestMetricsQuantileInterpolation(t *testing.T) {
	t.Parallel()
	// The zero-count bucket is absent at this step. Interpolation in the 32
	// bucket starts at the preceding populated bound (4).
	buckets := []metricsBucketColumn{
		{bound: 4, column: &scarecrow.Column{V: []float64{2}}},
		{bound: 16, column: &scarecrow.Column{V: []float64{0}}},
		{bound: 32, column: &scarecrow.Column{V: []float64{2}}},
	}
	quantiles := []float64{0, .5, .75, .99, 1}
	out := make([]*scarecrow.Column, len(quantiles))
	for i := range out {
		out[i] = scarecrow.NewColumn(scarecrow.SeriesRef(i), 1)
	}
	evaluateMetricsQuantiles(0, buckets, quantiles, out)
	for i, want := range []float64{math.Sqrt(2 * 4), 4, math.Sqrt(4 * 32), 32, 32} {
		require.InDelta(t, want, out[i].V[0], 1e-12, "p=%g", quantiles[i])
	}
}

func TestMetricsHistogramBudgets(t *testing.T) {
	t.Parallel()
	base := time.Unix(1_700_000_010, 0)
	start := otelstorage.Timestamp(base.UnixNano())
	q := &groupingMetricsQuerier{spans: []tracestorage.Span{
		{Start: start, End: start + 2},
		{Start: start, End: start + 4},
	}}
	for _, tt := range []struct {
		name, query   string
		series, cells int
	}{
		{"histogram series", `{} | histogram_over_time(duration)`, 1, 10},
		{"histogram cells", `{} | histogram_over_time(duration)`, 10, 1},
		{"quantile series", `{} | quantile_over_time(duration, .5)`, 2, 10},
		{"quantile cells", `{} | quantile_over_time(duration, .5)`, 10, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := NewEngine(q, Options{MetricsMaxSeries: tt.series, MetricsMaxSamples: tt.cells})
			_, err := e.EvalMetrics(t.Context(), tt.query, MetricsEvalParams{Start: base, End: base.Add(time.Second), Instant: true})
			var limit *MetricsLimitError
			require.ErrorAs(t, err, &limit)
		})
	}
}
