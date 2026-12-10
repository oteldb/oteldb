package storagebackend

import (
	"github.com/oteldb/storage/readbudget"

	"github.com/oteldb/oteldb/internal/logql/logqlengine"
)

var _ logqlengine.PipelineBatchIterator = (*logEntries)(nil)

// logEntries owns a single materialized window. Pipe directly over its entries so batching
// neither copies rows nor opens the next storage window before the current batch is consumed.
type logEntries struct {
	remaining []logqlengine.Entry
	budget    *readbudget.Budget
}

func (i *logEntries) Next(e *logqlengine.Entry) bool {
	if len(i.remaining) == 0 {
		return false
	}
	*e, i.remaining[0] = i.remaining[0], logqlengine.Entry{}
	i.remaining = i.remaining[1:]
	return true
}

func (i *logEntries) NextPipelineBatch(maxRows, maxBytes int) ([]logqlengine.Entry, int, *readbudget.Budget) {
	rows, bytes := 0, 0
	for _, entry := range i.remaining[:min(maxRows, len(i.remaining))] {
		if rows > 0 && len(entry.Line) > maxBytes-bytes {
			break
		}
		bytes += len(entry.Line)
		rows++
	}
	batch := i.remaining[:rows:rows]
	i.remaining = i.remaining[rows:]
	return batch, bytes, i.budget
}

func (*logEntries) Err() error { return nil }

func (i *logEntries) Close() error {
	i.remaining = nil
	return nil
}
