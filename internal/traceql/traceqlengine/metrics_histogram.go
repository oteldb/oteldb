package traceqlengine

import (
	"cmp"
	"context"
	"math"
	"math/bits"
	"slices"
	"time"

	"github.com/oteldb/oteldb/internal/scarecrow"
	"github.com/oteldb/oteldb/internal/traceql"
)

const metricsBucketSlot = len(metricsGroupKey{}) - 1

// metricsBucketBound rounds positive integers and durations up to a power of two,
// as in Tempo. Duration bounds are exposed in seconds.
func metricsBucketBound(v traceql.Static) (float64, bool) {
	var n int64
	scale := 1.0
	switch v.Type {
	case traceql.TypeDuration:
		n = int64(v.AsDuration())
		scale = float64(time.Second)
	case traceql.TypeInt:
		n = v.AsInt()
	default:
		return 0, false
	}
	if n < 2 {
		return 0, false
	}
	return float64(uint64(1)<<bits.Len64(uint64(n-1))) / scale, true
}

type metricsBucketColumn struct {
	bound  float64
	column *scarecrow.Column
}

// finishMetricsQuantiles uses the same bucket counts as histogram_over_time.
// Each group is sorted once, then each step is swept in quantile order.
func finishMetricsQuantiles(
	ctx context.Context,
	counts map[metricsGroupKey]*scarecrow.Column,
	parameters []float64,
	newSeries func(metricsGroupKey, string, traceql.Static) (*scarecrow.Column, error),
) error {
	if len(counts) == 0 {
		return nil
	}
	quantiles := slices.Clone(parameters)
	slices.Sort(quantiles)
	quantiles = slices.Compact(quantiles)
	groups := make(map[metricsGroupKey][]metricsBucketColumn)
	for key, column := range counts {
		bound := key[metricsBucketSlot].AsNumber()
		key[metricsBucketSlot] = traceql.Static{}
		groups[key] = append(groups[key], metricsBucketColumn{bound: bound, column: column})
	}
	out := make([]*scarecrow.Column, 0, min(len(quantiles), 16))
	for key, buckets := range groups {
		if err := ctx.Err(); err != nil {
			return err
		}
		slices.SortFunc(buckets, func(a, b metricsBucketColumn) int { return cmp.Compare(a.bound, b.bound) })
		out = out[:0]
		for _, q := range quantiles {
			var label traceql.Static
			label.SetNumber(q + 0.0) // Canonicalize signed zero.
			column, err := newSeries(key, "p", label)
			if err != nil {
				return err
			}
			out = append(out, column)
		}
		for step := range buckets[0].column.V {
			if step&127 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			evaluateMetricsQuantiles(step, buckets, quantiles, out)
		}
	}
	return nil
}

func evaluateMetricsQuantiles(step int, buckets []metricsBucketColumn, quantiles []float64, out []*scarecrow.Column) {
	var total float64
	for _, bucket := range buckets {
		total += bucket.column.V[step]
	}
	if total == 0 {
		return
	}
	// Tempo uses the rounded-up rank and interpolates exponentially between the
	// previous populated bound (or half the first bound) and the upper bound.
	var seen, lower float64
	var i int
	for _, bucket := range buckets {
		count := bucket.column.V[step]
		if count == 0 {
			continue
		}
		for i < len(quantiles) {
			rank := max(1, math.Ceil(quantiles[i]*total))
			if rank > seen+count {
				break
			}
			value := bucket.bound
			if rank < seen+count {
				start := lower
				if start == 0 {
					start = bucket.bound / 2
				}
				fraction := (rank - seen) / count
				value = start * math.Pow(bucket.bound/start, fraction)
			}
			out[i].V[step] = value
			i++
		}
		if i == len(quantiles) {
			return
		}
		seen += count
		lower = bucket.bound
	}
}
