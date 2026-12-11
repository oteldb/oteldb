package storagebackend

import (
	"context"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"

	"github.com/oteldb/oteldb/internal/logql"
	"github.com/oteldb/oteldb/internal/logql/logqlengine"
	"github.com/oteldb/oteldb/internal/logql/logqlengine/logqlabels"
)

var _ logqlengine.LogColumnSource = (*logStreamNode)(nil)

// ReadLogColumns implements [logqlengine.LogColumnSource].
func (n *logStreamNode) ReadLogColumns(ctx context.Context, params logqlengine.EvalParams, consume func(context.Context, []logqlengine.LogColumnInput) error) error {
	ctx = n.q.b.queryContext(ctx)
	windows := logWindows{remaining: params, width: initialLogWindow}
	for !windows.remaining.End.Before(windows.remaining.Start) {
		batches, err := nextLogWindow(&windows, func(p logqlengine.EvalParams) ([]*fetch.Batch, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			lo, hi := fetchWindow(p.Start, p.End)
			batches, _, err := n.fetchBatches(ctx, lo, hi, fetchOptions{bodyProjectionLabels: p.BodyProjectionLabels})
			return batches, err
		})
		if err != nil {
			return err
		}

		columns := make([]logqlengine.LogColumnInput, len(batches))
		for i, batch := range batches {
			columns[i] = n.logColumnInput(batch)
		}
		err = consume(ctx, columns)
		for _, batch := range batches {
			batch.Release()
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (n *logStreamNode) logColumnInput(batch *fetch.Batch) logqlengine.LogColumnInput {
	return n.projectedLogColumnInput(batch, nil)
}

func (n *logStreamNode) projectedLogColumnInput(batch *fetch.Batch, projection logLabelProjection) logqlengine.LogColumnInput {
	cols := newProjectedLogColumns(batch, projection)
	body := cols.body
	cols.body = nil
	// Stream labels win over record labels in SetFromRecord. Resolve them once
	// and keep the normal row resolver for labels that need per-record data.
	stream := logqlabels.NewLabelSet()
	stream.SetAttrs(cols.scopeAttrs, cols.resource)
	selector := n.selectorMatchers()
	return logqlengine.LogColumnInput{
		Timestamps: batch.Timestamps,
		Body:       body,
		NewLabels: func() logqlengine.LogColumnLabels {
			reader := &logColumnLabelReader{batch: batch, cols: cols, stream: stream, row: -1}
			return logqlengine.LogColumnLabels{
				Match: func(row int) bool {
					for _, matcher := range selector {
						value, _ := reader.lookup(row, matcher.Label)
						if !matcher.matches(value) {
							return false
						}
					}
					return true
				},
				Lookup: reader.lookup,
			}
		},
	}
}

type logColumnLabelReader struct {
	batch  *fetch.Batch
	cols   logColumns
	stream logqlabels.LabelSet
	set    logqlabels.LabelSet
	attrs  pcommon.Map
	buf    signal.Attributes
	row    int
}

func (r *logColumnLabelReader) lookup(row int, name logql.Label) (string, bool) {
	if value, ok := r.stream.GetString(name); ok {
		return value, true
	}
	if row != r.row {
		if r.attrs == (pcommon.Map{}) {
			r.attrs = pcommon.NewMap()
		}
		r.set.Reset()
		r.attrs.Clear()
		r.set.SetFromRecord(r.cols.recordInto(r.batch, row, &r.buf, r.attrs))
		r.row = row
	}
	return r.set.GetString(name)
}
