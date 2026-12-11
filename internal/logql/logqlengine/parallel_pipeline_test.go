package logqlengine

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/go-faster/errors"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"golang.org/x/sync/semaphore"

	"github.com/oteldb/storage/readbudget"

	"github.com/oteldb/oteldb/internal/logql"
	"github.com/oteldb/oteldb/internal/logql/logqlengine/logqlabels"
	"github.com/oteldb/oteldb/internal/otelstorage"
)

const samplePipeline = `{job="archive"} |= "repo" | json repo="event.repo.name" | repo!=""`

func parsedStages(tb testing.TB, query string) []logql.PipelineStage {
	tb.Helper()
	expr, err := logql.Parse(query, logql.ParseOptions{})
	require.NoError(tb, err)
	return expr.(*logql.LogExpr).Pipeline
}

type batchTestInput struct {
	entries   []Entry
	budget    *readbudget.Budget
	batchSize int
	batches   int
	closed    bool
	err       error
}

func (i *batchTestInput) Next(e *Entry) bool {
	if len(i.entries) == 0 {
		return false
	}
	*e, i.entries = i.entries[0], i.entries[1:]
	return true
}

func (i *batchTestInput) NextPipelineBatch(maxRows, _ int) ([]Entry, int, *readbudget.Budget) {
	rows := min(len(i.entries), i.batchSize, maxRows)
	batch := i.entries[:rows:rows]
	i.entries = i.entries[rows:]
	bytes := 0
	for _, e := range batch {
		bytes += len(e.Line)
	}
	i.batches++
	return batch, bytes, i.budget
}

func (i *batchTestInput) Err() error {
	if len(i.entries) == 0 {
		return i.err
	}
	return nil
}

func (i *batchTestInput) Close() error {
	i.closed = true
	return nil
}

func newPipelineEntries(n, payloadRepeats int, descending bool) []Entry {
	rows := make([]Entry, n)
	payload := strings.Repeat("metadata ", payloadRepeats)
	for i := range rows {
		set := logqlabels.NewLabelSet()
		set.Set("job", pcommon.NewValueStr("archive"))
		line := fmt.Sprintf(`{"event":{"repo":{"name":"org/%d"}},"payload":%q}`, i%97, payload)
		switch i % 9 {
		case 0:
			// A missing JSON path must retain the stored field.
			line = `{"event":{"repo":{}}}`
			set.Set("repo", pcommon.NewValueStr("org/stored"))
		case 1:
			line = `{"event":{"repo":{}}}`
		case 2:
			line = `{"repo":`
			set.Set("repo", pcommon.NewValueStr("org/parse-error"))
		}
		ts := otelstorage.Timestamp(i / 3)
		if descending {
			ts = otelstorage.Timestamp((n - 1 - i) / 3)
		}
		rows[i] = Entry{Timestamp: ts, Line: line, Set: set}
	}
	return rows
}

func TestParallelPipeline(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name       string
		rows       int
		descending bool
		budget     int64
		slotCount  int64
		parallel   bool
	}{
		{name: "forward", rows: 4149, budget: 32 << 20, slotCount: 3, parallel: true},
		{name: "backward with ties", rows: 4149, descending: true, budget: 32 << 20, slotCount: 1, parallel: true},
		{name: "small", rows: 67, budget: 32 << 20, slotCount: 3},
		{name: "read budget denied", rows: 2195, budget: 1, slotCount: 3},
		{name: "worker slots busy", rows: 2195, budget: 32 << 20, slotCount: 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			pipeline, err := BuildPipeline(parsedStages(t, samplePipeline)...)
			require.NoError(t, err)
			sourceErr := errors.New("source error after the last row")
			serial := &entryIterator{
				iter:     &batchTestInput{entries: newPipelineEntries(tt.rows, 32, tt.descending), err: sourceErr},
				pipeline: pipeline, prefilter: NopProcessor,
			}
			budget := readbudget.New(tt.budget)
			slots := semaphore.NewWeighted(tt.slotCount)
			input := &batchTestInput{
				entries: newPipelineEntries(tt.rows, 32, tt.descending), batchSize: pipelineBatchRows,
				budget: budget, err: sourceErr,
			}
			parallel := &parallelPipelineIterator{
				ctx: t.Context(), input: input, pipeline: pipeline,
				slots: slots, workers: maxPipelineWorkers, labels: 1,
			}
			var want, got Entry
			for serial.Next(&want) {
				require.True(t, parallel.Next(&got))
				require.Equal(t, want.Timestamp, got.Timestamp)
				require.Equal(t, want.Line, got.Line)
				require.Equal(t, want.Set.AsMap(), got.Set.AsMap())
			}
			require.False(t, parallel.Next(&got))
			require.ErrorIs(t, parallel.Err(), sourceErr)
			require.Equal(t, tt.parallel, parallel.batches > 0)
			require.Equal(t, tt.budget, budget.Remaining())
			require.NoError(t, parallel.Close())
			require.True(t, input.closed)
			require.True(t, slots.TryAcquire(tt.slotCount))
			slots.Release(tt.slotCount)
		})
	}
}

func TestParallelPipelineCloseWithUnreadBatch(t *testing.T) {
	t.Parallel()
	pipeline, err := BuildPipeline(parsedStages(t, samplePipeline)...)
	require.NoError(t, err)
	const limit = 32 << 20
	budget := readbudget.New(limit)
	input := &batchTestInput{entries: newPipelineEntries(5000, 32, false), batchSize: pipelineBatchRows, budget: budget}
	it := &parallelPipelineIterator{
		ctx: t.Context(), input: input, pipeline: pipeline,
		slots: semaphore.NewWeighted(3), workers: 4, labels: 1,
	}
	var row Entry
	require.True(t, it.Next(&row))
	require.Positive(t, it.batches)
	require.Less(t, budget.Remaining(), int64(limit))
	require.Equal(t, 1, input.batches)
	require.NoError(t, it.Close())
	require.Equal(t, int64(limit), budget.Remaining())
	require.False(t, it.Next(&row))
	require.True(t, input.closed)
}

func TestParallelPipelineEligibility(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		pipeline string
		want     int
	}{
		{` | json repo="repo.name" | repo!=""`, 1},
		{` | json repo="repo.name", owner="repo.owner"`, 2},
		{` | json`, 0},
		{` |= "text"`, 0},
		{` | json repo="repo.name" | distinct repo`, 0},
		{` | json repo="repo.name" | line_format "{{.repo}}"`, 0},
		{` | json repo="repo.name" | repo > 1`, 0},
	} {
		node := &ProcessorNode{Pipeline: parsedStages(t, `{job="archive"}`+tt.pipeline)}
		require.Equal(t, tt.want, node.parallelPipelineLabels(), tt.pipeline)
	}
}

type cancelingProcessor struct {
	cancel context.CancelFunc
	rows   atomic.Int64
}

func (p *cancelingProcessor) Process(_ otelstorage.Timestamp, line string, _ logqlabels.LabelSet) (string, bool) {
	p.rows.Add(1)
	p.cancel()
	return line, true
}

func TestParallelPipelineCanceledBatch(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	proc := &cancelingProcessor{cancel: cancel}
	const limit = 32 << 20
	budget := readbudget.New(limit)
	input := &batchTestInput{entries: newPipelineEntries(3000, 32, false), batchSize: pipelineBatchRows, budget: budget}
	slots := semaphore.NewWeighted(3)
	it := &parallelPipelineIterator{ctx: ctx, input: input, pipeline: proc, slots: slots, workers: 4, labels: 1}
	var row Entry
	require.False(t, it.Next(&row))
	require.ErrorIs(t, it.Err(), context.Canceled)
	require.Positive(t, proc.rows.Load())
	require.LessOrEqual(t, proc.rows.Load(), int64(4*64))
	require.Equal(t, int64(limit), budget.Remaining())
	require.True(t, slots.TryAcquire(3))
	slots.Release(3)
	require.NoError(t, it.Close())
}

func BenchmarkPipelineJSON(b *testing.B) {
	pipeline, err := BuildPipeline(parsedStages(b, samplePipeline)...)
	require.NoError(b, err)
	for _, workload := range []struct {
		rows    int
		repeats int
	}{
		{rows: 64, repeats: 32},
		{rows: 1024, repeats: 32},
		{rows: 16384, repeats: 32},
		{rows: 16384, repeats: 256},
	} {
		rows := workload.rows
		for _, workers := range []int{1, 2, 4} {
			b.Run(fmt.Sprintf("rows=%d/payload=%d/workers=%d", rows, workload.repeats*len("metadata "), workers), func(b *testing.B) {
				data := newPipelineEntries(rows, workload.repeats, false)
				entries := make([]Entry, rows)
				budget := readbudget.New(32 << 20)
				slots := semaphore.NewWeighted(int64(workers - 1))
				b.ReportAllocs()
				for b.Loop() {
					b.StopTimer()
					copy(entries, data)
					for i := range entries {
						entries[i].Set.Delete(logql.ErrorLabel)
						entries[i].Set.Delete(logql.ErrorDetailsLabel)
						if i%9 != 0 && i%9 != 2 {
							entries[i].Set.Delete("repo")
						}
					}
					input := batchTestInput{entries: entries, batchSize: pipelineBatchRows, budget: budget}
					b.StartTimer()
					serial := entryIterator{iter: &input, pipeline: pipeline, prefilter: NopProcessor}
					var it EntryIterator = &serial
					if workers > 1 {
						it = &parallelPipelineIterator{
							ctx: b.Context(), input: &input, pipeline: pipeline, labels: 1,
							slots: slots, workers: workers,
						}
					}
					var row Entry
					for it.Next(&row) {
					}
					if err := it.Err(); err != nil {
						b.Fatal(err)
					}
					if err := it.Close(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
