package logqlengine

import (
	"context"
	"runtime"
	"strings"

	"github.com/go-faster/errors"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"

	"github.com/oteldb/storage/readbudget"

	"github.com/oteldb/oteldb/internal/iterators"
	"github.com/oteldb/oteldb/internal/logql"
	"github.com/oteldb/oteldb/internal/logql/logqlengine/logqlabels"
	"github.com/oteldb/oteldb/internal/logql/logqlengine/logqlmetric"
	"github.com/oteldb/oteldb/internal/otelstorage"
)

// evalColumnCount handles an instant count with zero or one grouping labels.
// Planning checks the entire pipeline so unsupported stages use the row iterator.
func evalColumnCount(ctx context.Context, input PipelineNode, params EvalParams, by []logql.Label) (_ StepIterator, used bool, _ error) {
	if len(by) > 1 || params.Start.IsZero() || params.End.IsZero() {
		return nil, false, nil
	}
	node, ok := input.(*ProcessorNode)
	if !ok {
		return nil, false, nil
	}
	labels, ok := node.pipelineLabelCount()
	if !ok {
		return nil, false, nil
	}
	source, ok := node.Input.(LogColumnSource)
	if !ok {
		return nil, false, nil
	}
	pipeline, err := BuildPipeline(node.Pipeline...)
	if err != nil {
		return nil, true, errors.Wrap(err, "build column pipeline")
	}
	stages, ok := columnStages(pipeline)
	if !ok {
		return nil, false, nil
	}

	count := columnCount{
		stages: stages, after: params.Start.UnixNano(), through: params.End.UnixNano(),
		labels: labels,
	}
	if len(by) == 1 {
		count.group = by[0]
	}

	err = source.ReadLogColumns(ctx, params, count.consume)
	if err != nil {
		count.total.release()
		return nil, true, err
	}
	trace.SpanFromContext(ctx).AddEvent("logql.pipeline.columns", trace.WithAttributes(
		attribute.Int("logql.pipeline.windows", count.windows),
		attribute.Int("logql.pipeline.rows", count.rows),
		attribute.Int("logql.pipeline.workers", count.workers),
	))
	step := logqlmetric.Step{
		Timestamp: otelstorage.NewTimestampFromTime(params.End),
		Samples:   make([]logqlmetric.Sample, 0, len(count.total.values)),
	}
	for key, n := range count.total.values {
		labels := logqlabels.EmptyAggregatedLabels()
		if key.present {
			labels = logqlabels.AggregatedLabelsFromMap(map[string]string{string(count.group): key.value})
		}
		step.Samples = append(step.Samples, logqlmetric.Sample{Data: float64(n), Set: labels})
	}
	return &columnCountStep{SliceIterator: iterators.Slice([]logqlmetric.Step{step}), counts: count.total}, true, nil
}

func columnStages(proc Processor) ([]columnProcessor, bool) {
	switch proc := proc.(type) {
	case *Pipeline:
		out := make([]columnProcessor, 0, len(proc.Stages))
		for _, stage := range proc.Stages {
			columns, ok := stage.(columnProcessor)
			if !ok {
				return nil, false
			}
			out = append(out, columns)
		}
		return out, true
	case columnProcessor:
		return []columnProcessor{proc}, true
	default:
		return nil, false
	}
}

type columnCountStep struct {
	*iterators.SliceIterator[logqlmetric.Step]
	counts columnCounts
}

func (s *columnCountStep) Close() error {
	s.Reset(nil)
	s.counts.release()
	return nil
}

type columnGroup struct {
	value   string
	present bool
}

type columnCounts struct {
	budget *readbudget.Budget
	values map[columnGroup]uint64
	held   int64
}

func (c *columnCounts) add(key columnGroup, n uint64) error {
	if count, ok := c.values[key]; ok {
		c.values[key] = count + n
		return nil
	}
	cost := int64(len(key.value)) + 192
	if err := c.budget.Reserve(cost); err != nil {
		return errors.Wrap(err, "retain log count group")
	}
	c.held += cost
	if c.values == nil {
		c.values = make(map[columnGroup]uint64)
	}
	key.value = strings.Clone(key.value)
	c.values[key] = n
	return nil
}

func (c *columnCounts) release() {
	c.values = nil
	c.budget.Release(c.held)
	c.held = 0
}

type columnCount struct {
	stages         []columnProcessor
	after, through int64
	group          logql.Label
	labels         int
	total          columnCounts
	windows        int
	rows           int
	workers        int
}

func (c *columnCount) consume(ctx context.Context, inputs []LogColumnInput) error {
	budget := readbudget.From(ctx)
	c.total.budget = budget
	rows := 0
	for _, input := range inputs {
		rows += len(input.Timestamps)
	}
	c.windows++
	c.rows += rows
	degree := min(runtime.GOMAXPROCS(0), maxPipelineWorkers, len(inputs), rows/pipelineRowsPerJob)
	// Disk and RPC batches are much smaller than a window. Assign ranges of
	// batches to workers, so even small frames can use the available cores.
	extra := max(0, degree-1)
	// With a tight budget, keep column evaluation serial and charge the actual batch.
	perWorker := c.workspace(pipelineBatchRows, pipelineBatchBytes)
	for extra > 0 {
		if (budget == nil || budget.Remaining()/int64(extra+1) >= perWorker) && pipelineSlots.TryAcquire(int64(extra)) {
			break
		}
		extra--
	}
	if extra == 0 {
		c.workers = max(c.workers, 1)
		return c.process(ctx, inputs, &c.total)
	}
	defer pipelineSlots.Release(int64(extra))
	workers := extra + 1
	c.workers = max(c.workers, workers)
	var counts [maxPipelineWorkers]columnCounts
	defer func() {
		for i := range workers {
			counts[i].release()
		}
	}()

	group, workerCtx := errgroup.WithContext(ctx)
	for i := range workers {
		shard := inputs[len(inputs)*i/workers : len(inputs)*(i+1)/workers]
		counts[i].budget = budget
		group.Go(func() error { return c.process(workerCtx, shard, &counts[i]) })
	}
	if err := group.Wait(); err != nil {
		return err
	}
	for _, partial := range counts[:workers] {
		for key, n := range partial.values {
			if err := c.total.add(key, n); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *columnCount) workspace(rows, bytes int) int64 {
	// Label values can contain overlapping copies of the input. Reserve those
	// strings, the decoder scratch, and the selection and label slots.
	return int64(bytes)*int64(c.labels+2) + int64(rows)*int64(128*(c.labels+2))
}

func (c *columnCount) process(ctx context.Context, inputs []LogColumnInput, counts *columnCounts) error {
	var b pipelineColumns
	var workspace int64
	defer func() { counts.budget.Release(workspace) }()
	for _, input := range inputs {
		var labels LogColumnLabels
		if input.NewLabels != nil {
			labels = input.NewLabels()
		}
		for lo := 0; lo < len(input.Timestamps); {
			if err := ctx.Err(); err != nil {
				return err
			}
			hi, bytes := lo, 0
			for end := min(lo+pipelineBatchRows, len(input.Timestamps)); hi < end; hi++ {
				size := 0
				if hi < len(input.Body) {
					size = len(input.Body[hi])
				}
				if lo < hi && size > pipelineBatchBytes-bytes {
					break
				}
				bytes += size
			}
			if needed := c.workspace(hi-lo, bytes); needed > workspace {
				if err := counts.budget.Reserve(needed - workspace); err != nil {
					return errors.Wrap(err, "process log columns")
				}
				workspace = needed
			}
			b.reset(input.Body, lo, hi, labels, c.after, c.through, input.Timestamps)
			for _, stage := range c.stages {
				if len(b.selection) == 0 {
					break
				}
				stage.ProcessColumns(&b)
			}
			if c.group == "" && len(b.selection) > 0 {
				if err := counts.add(columnGroup{}, uint64(len(b.selection))); err != nil {
					return err
				}
			}
			if c.group != "" {
				for _, row := range b.selection {
					value, present := b.label(row, c.group)
					if err := counts.add(columnGroup{value, present}, 1); err != nil {
						return err
					}
				}
			}
			lo = hi
		}
	}
	return nil
}
