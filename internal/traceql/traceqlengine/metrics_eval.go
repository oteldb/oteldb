package traceqlengine

import (
	"context"
	"math"
	"slices"
	"strings"

	"github.com/go-faster/errors"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/oteldb/oteldb/internal/scarecrow"
	"github.com/oteldb/oteldb/internal/tempoapi"
	"github.com/oteldb/oteldb/internal/traceql"
	"github.com/oteldb/oteldb/internal/xspan"
)

// EvalMetrics executes span aggregations and shared result operators.
// Instant evaluation returns one sample per series over the selected interval.
func (e *Engine) EvalMetrics(ctx context.Context, query string, params MetricsEvalParams) (_ []tempoapi.TimeSeries, rerr error) {
	ctx, span := e.tracer.Start(ctx, "EvalMetrics", trace.WithAttributes(attribute.String("traceql.query", query)))
	defer func() { xspan.End(span, rerr) }()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	grid, err := newMetricsGrid(params, e.metrics.steps)
	if err != nil {
		return nil, err
	}
	expr, err := traceql.Parse(query)
	if err != nil {
		return nil, &MetricsParamsError{Msg: err.Error()}
	}
	if hinted, ok := expr.(*traceql.HintedExpr); ok {
		for _, hint := range hinted.Hints {
			// Boolean sampling is advisory. Evaluate all matching spans.
			if hint.Name != "sample" || hint.Value.Type != traceql.TypeBool {
				return nil, &UnsupportedError{Msg: "only the boolean sample metrics hint is supported"}
			}
		}
		expr = hinted.Expr
	}
	metric, ok := expr.(traceql.MetricsExpr)
	if !ok {
		return nil, &MetricsParamsError{Msg: "expected a TraceQL metrics query"}
	}
	if err := validateMetrics(metric); err != nil {
		return nil, err
	}
	querier, ok := e.querier.(MetricsQuerier)
	if !ok {
		return nil, &UnsupportedError{Msg: "backend does not support TraceQL metrics"}
	}
	ctx = querier.WithQueryBudget(ctx)
	source := &spanMetricsSource{querier: querier, grid: grid, limits: e.metrics}
	ec := scarecrow.NewEvalContext(grid.steps, e.metrics.samples)
	root, err := BuildMetrics(ctx, metric, source, ec)
	if err != nil {
		return nil, err
	}
	defer func() { rerr = errors.Join(rerr, root.Close()) }()
	schema, err := root.Schema(ctx)
	if err != nil {
		return nil, err
	}
	type outputSeries struct {
		key    string
		series tempoapi.TimeSeries
	}
	outputs := []outputSeries{}
	for {
		column, err := root.Next(ctx)
		if err != nil {
			return nil, err
		}
		if column == nil {
			break
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ls, err := metricsLabels(schema.At(column.Ref))
		if err != nil {
			return nil, err
		}
		series := tempoapi.TimeSeries{Labels: ls}
		for i, value := range column.V {
			if !column.IsSet(i) || math.IsNaN(value) {
				continue
			}
			if math.IsInf(value, 0) {
				return nil, &UnsupportedError{Msg: "non-finite metrics results are unsupported"}
			}
			if int64(int(grid.steps[i])) != grid.steps[i] {
				return nil, &UnsupportedError{Msg: "metrics timestamp exceeds the API integer range"}
			}
			series.Samples = append(series.Samples, tempoapi.Sample{TimestampMs: tempoapi.NewOptInt(int(grid.steps[i])), Value: tempoapi.NewOptFloat64(value)})
		}
		if len(series.Samples) > 0 {
			outputs = append(outputs, outputSeries{key: schema.At(column.Ref).String(), series: series})
		}
	}
	slices.SortFunc(outputs, func(a, b outputSeries) int { return strings.Compare(a.key, b.key) })
	result := make([]tempoapi.TimeSeries, len(outputs))
	for i := range outputs {
		result[i] = outputs[i].series
	}
	span.SetAttributes(attribute.Int("traceql.metrics.scanned_spans", source.scanned), attribute.Int("traceql.metrics.series", len(result)))
	return result, nil
}

func validateMetrics(expr traceql.MetricsExpr) error {
	switch expr := expr.(type) {
	case *traceql.MetricsAggregation:
		return validateMetricsAggregation(expr)
	case *traceql.MetricsPipeline:
		return validateMetrics(expr.Expr)
	case *traceql.MetricsBinaryExpr:
		if err := validateMetrics(expr.Left); err != nil {
			return err
		}
		return validateMetrics(expr.Right)
	}
	return &UnsupportedError{Msg: "unsupported metrics expression"}
}

func validateMetricsAggregation(agg *traceql.MetricsAggregation) error {
	maxGroups := len(metricsGroupKey{})
	switch agg.Op {
	case traceql.MetricsOpCountOverTime, traceql.MetricsOpRate:
	case traceql.MetricsOpHistogramOverTime, traceql.MetricsOpQuantileOverTime:
		// Tempo reserves one grouping slot for the bucket bound.
		maxGroups--
		if agg.Field == nil {
			return &MetricsParamsError{Msg: "histograms and quantiles require an attribute"}
		}
		if unsupportedMetricsAttribute(*agg.Field) {
			return &UnsupportedError{Msg: "event/link aggregation in metrics is not supported yet"}
		}
	default:
		return &UnsupportedError{Msg: "unsupported metrics aggregation " + agg.Op.String()}
	}
	if len(agg.By) > maxGroups {
		if maxGroups == len(metricsGroupKey{}) {
			return &MetricsParamsError{Msg: "metrics support at most five grouping attributes"}
		}
		return &MetricsParamsError{Msg: "histograms and quantiles support at most four grouping attributes"}
	}
	return nil
}
