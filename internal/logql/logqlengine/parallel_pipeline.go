package logqlengine

import (
	"context"
	"runtime"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/semaphore"

	"github.com/oteldb/storage/readbudget"

	"github.com/oteldb/oteldb/internal/logql"
)

const (
	maxPipelineWorkers  = 4
	pipelineBatchRows   = 2048
	pipelineBatchBytes  = 4 << 20
	pipelineRowsPerJob  = 512
	pipelineBytesPerJob = 512 << 10
)

var pipelineSlots = semaphore.NewWeighted(int64(max(1, runtime.GOMAXPROCS(0)-1)))

// PipelineBatchIterator hands off ordered entries with independently mutable label sets.
// A batch consumes the corresponding entries from the iterator and stays valid until the next
// batch, Next, or Close. Its consumer may compact it in place. The byte limit counts line bytes;
// a single entry larger than the limit is returned on its own. An empty batch means EOF.
type PipelineBatchIterator interface {
	EntryIterator
	NextPipelineBatch(maxRows, maxBytes int) (entries []Entry, bytes int, budget *readbudget.Budget)
}

// parallelPipelineLabels admits explicit JSON extraction and read-only filters. The compiled
// stages are immutable, and each JSON decode owns its scratch. The number of output labels
// bounds additional workspace; implicit JSON, templates and cross-entry stages run serially.
func (n *ProcessorNode) parallelPipelineLabels() int {
	labels, _ := n.pipelineLabelCount()
	return labels
}

func (n *ProcessorNode) pipelineLabelCount() (labels int, supported bool) {
	if n.EnableOTELAdapter || (n.Prefilter != nil && n.Prefilter != NopProcessor) {
		return 0, false
	}
	for _, stage := range n.Pipeline {
		switch stage := stage.(type) {
		case *logql.JSONExpressionParser:
			count := len(stage.Exprs) + len(stage.Labels)
			if count == 0 {
				return 0, false
			}
			labels += count
		case *logql.LineFilter:
		case *logql.LabelFilter:
			if _, ok := logql.UnparenLabelPredicate(stage.Pred).(*logql.LabelMatcher); !ok {
				return 0, false
			}
		default:
			return 0, false
		}
	}
	if labels > 8 {
		return 0, false
	}
	return labels, true
}

type parallelPipelineIterator struct {
	ctx      context.Context
	input    PipelineBatchIterator
	pipeline Processor
	slots    *semaphore.Weighted
	workers  int
	labels   int

	batch     []Entry
	processed bool
	budget    *readbudget.Budget
	reserved  int64
	batches   int
	rows      int
	degree    int
	err       error
	done      bool
}

func (i *parallelPipelineIterator) Next(e *Entry) bool {
	for !i.done {
		for len(i.batch) > 0 {
			*e, i.batch[0] = i.batch[0], Entry{}
			i.batch = i.batch[1:]
			if i.processed || i.process(e) {
				return true
			}
		}

		i.release()
		if i.err = i.ctx.Err(); i.err != nil {
			i.done = true
			break
		}
		batch, bytes, budget := i.input.NextPipelineBatch(pipelineBatchRows, pipelineBatchBytes)
		if len(batch) == 0 {
			i.done = true
			break
		}
		i.batch, i.processed = batch, false
		i.processBatch(bytes, budget)
	}
	return false
}

func (i *parallelPipelineIterator) processBatch(bytes int, budget *readbudget.Budget) {
	rows := len(i.batch)
	workers := min(i.workers, rows/32, max(rows/pipelineRowsPerJob, bytes/pipelineBytesPerJob))
	if workers < 2 {
		return
	}
	// The source already owns the entries. Allow for decoded strings (including overlapping
	// selectors), decoder scratch, and the added label values and map slots.
	reserved := int64(bytes)*int64(i.labels+2) + int64(rows)*int64(128*(i.labels+2))
	if err := budget.Reserve(reserved); err != nil {
		return
	}
	extra := workers - 1
	for extra > 0 && !i.slots.TryAcquire(int64(extra)) {
		extra--
	}
	if extra == 0 {
		budget.Release(reserved)
		return
	}
	defer i.slots.Release(int64(extra))
	workers = extra + 1
	i.budget, i.reserved = budget, reserved
	i.batches++
	i.rows += rows
	i.degree = max(i.degree, workers)

	// Give each worker a contiguous range and compact it locally. Include a per-row weight
	// so many short lines and a few large logs both contribute to splitting the work.
	var (
		wg      sync.WaitGroup
		results [maxPipelineWorkers][]Entry
		lo      int
		work    int
	)
	totalWork := bytes + rows*512
	for w := range workers - 1 {
		hi := lo
		target := totalWork * (w + 1) / workers
		for end := rows - (workers - w - 1); hi < end && (work < target || hi == lo); hi++ {
			work += len(i.batch[hi].Line) + 512
		}
		part := i.batch[lo:hi]
		wg.Go(func() {
			results[w] = i.filter(part)
		})
		lo = hi
	}
	results[workers-1] = i.filter(i.batch[lo:])
	wg.Wait()

	if i.err = i.ctx.Err(); i.err != nil {
		clear(i.batch)
		i.batch = nil
		i.release()
		i.done = true
		return
	}
	out := i.batch[:0]
	for _, part := range results[:workers] {
		out = append(out, part...)
	}
	clear(i.batch[len(out):])
	i.batch, i.processed = out, true
}

func (i *parallelPipelineIterator) filter(rows []Entry) []Entry {
	out := rows[:0]
	for j := range rows {
		if j%64 == 0 && i.ctx.Err() != nil {
			break
		}
		if i.process(&rows[j]) {
			out = append(out, rows[j])
		}
	}
	return out
}

func (i *parallelPipelineIterator) process(e *Entry) bool {
	var keep bool
	e.Line, keep = i.pipeline.Process(e.Timestamp, e.Line, e.Set)
	return keep
}

func (i *parallelPipelineIterator) release() {
	i.budget.Release(i.reserved)
	i.budget, i.reserved = nil, 0
}

func (i *parallelPipelineIterator) Err() error {
	if i.err != nil {
		return i.err
	}
	return i.input.Err()
}

func (i *parallelPipelineIterator) Close() error {
	clear(i.batch)
	i.batch, i.done = nil, true
	i.release()
	if i.batches != 0 {
		trace.SpanFromContext(i.ctx).AddEvent("logql.pipeline.parallel", trace.WithAttributes(
			attribute.Int("logql.pipeline.batches", i.batches),
			attribute.Int("logql.pipeline.rows", i.rows),
			attribute.Int("logql.pipeline.workers", i.degree),
		))
		i.batches = 0
	}
	return i.input.Close()
}
