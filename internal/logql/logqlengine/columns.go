package logqlengine

import (
	"context"

	"github.com/go-faster/jx"

	"github.com/oteldb/oteldb/internal/logql"
)

// LogColumnSource supplies native log columns a window at a time. The input of each
// callback is immutable and valid until the callback returns. Callbacks run serially.
type LogColumnSource interface {
	ReadLogColumns(context.Context, EvalParams, func(context.Context, []LogColumnInput) error) error
}

// LogColumnInput is a view of one stream's timestamps and bodies.
type LogColumnInput struct {
	Timestamps []int64
	Body       [][]byte
	// NewLabels returns a reader with private scratch for one worker.
	NewLabels func() LogColumnLabels
}

// LogColumnLabels resolves the input selector and stored labels for a worker.
type LogColumnLabels struct {
	Match  func(row int) bool
	Lookup func(row int, name logql.Label) (string, bool)
}

// columnProcessor is a stage that also evaluates directly over columns.
type columnProcessor interface {
	Processor
	ProcessColumns(*pipelineColumns)
}

type columnLabel struct {
	value   string
	present bool
}

// pipelineColumns is private to one worker. Stages only read input columns and
// write label columns or narrow the selection, whose indices retain input order.
type pipelineColumns struct {
	body      [][]byte
	selection []int
	labels    LogColumnLabels
	offset    int
	output    map[logql.Label][]columnLabel
	decoder   jx.Decoder
	rows      int
}

func (b *pipelineColumns) reset(body [][]byte, lo, hi int, labels LogColumnLabels, after, through int64, timestamps []int64) {
	b.body = body
	b.offset = lo
	b.rows = hi - lo
	b.labels = labels
	b.selection = b.selection[:0]
	for _, values := range b.output {
		clear(values)
	}
	for i := lo; i < hi; i++ {
		if ts := timestamps[i]; ts <= after || ts > through {
			continue
		}
		if labels.Match == nil || labels.Match(i) {
			b.selection = append(b.selection, i-lo)
		}
	}
}

func (b *pipelineColumns) line(row int) []byte {
	row += b.offset
	if row < len(b.body) {
		return b.body[row]
	}
	return nil
}

func (b *pipelineColumns) label(row int, name logql.Label) (string, bool) {
	if values := b.output[name]; row < len(values) && values[row].present {
		return values[row].value, true
	}
	if b.labels.Lookup != nil {
		return b.labels.Lookup(row+b.offset, name)
	}
	return "", false
}

func (b *pipelineColumns) set(row int, name logql.Label, value string) {
	if b.output == nil {
		b.output = make(map[logql.Label][]columnLabel)
	}
	values := b.output[name]
	if cap(values) < b.rows {
		values = make([]columnLabel, b.rows)
		b.output[name] = values
	} else if len(values) < b.rows {
		values = values[:b.rows]
		b.output[name] = values
	}
	values[row] = columnLabel{value: value, present: true}
}

func (b *pipelineColumns) setParseError(row int, err error) {
	if _, present := b.label(row, logql.ErrorLabel); !present {
		b.set(row, logql.ErrorLabel, "JSON parsing error")
		b.set(row, logql.ErrorDetailsLabel, err.Error())
	}
}

func (b *pipelineColumns) keep(match func(int) bool) {
	out := b.selection[:0]
	for _, row := range b.selection {
		if match(row) {
			out = append(out, row)
		}
	}
	b.selection = out
}
