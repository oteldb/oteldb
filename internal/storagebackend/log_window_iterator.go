package storagebackend

import (
	"context"
	"time"

	"github.com/go-faster/errors"
	"github.com/oteldb/storage/readbudget"

	"github.com/oteldb/oteldb/internal/logql/logqlengine"
)

const (
	initialLogWindow = 30 * time.Second
	maxLogWindow     = 5 * time.Minute
)

var (
	_ logqlengine.WindowedPipelineNode  = (*logStreamNode)(nil)
	_ logqlengine.PipelineBatchIterator = (*logWindowIterator)(nil)
)

// EvalWindowedPipeline implements [logqlengine.WindowedPipelineNode].
func (n *logStreamNode) EvalWindowedPipeline(ctx context.Context, params logqlengine.EvalParams) (logqlengine.EntryIterator, error) {
	if params.Start.IsZero() || params.End.IsZero() || params.End.Before(params.Start) {
		return n.EvalPipeline(ctx, params)
	}
	ctx = n.q.b.queryContext(ctx)
	return &logWindowIterator{
		windows: logWindows{remaining: params, width: initialLogWindow},
		fetch: func(window logqlengine.EvalParams) (*logEntries, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return n.evalEntries(ctx, window)
		},
	}, nil
}

type logWindowIterator struct {
	windows logWindows
	fetch   func(logqlengine.EvalParams) (*logEntries, error)
	current *logEntries
	err     error
}

func (i *logWindowIterator) Next(e *logqlengine.Entry) bool {
	return i.ready() && i.current.Next(e)
}

func (i *logWindowIterator) NextPipelineBatch(maxRows, maxBytes int) ([]logqlengine.Entry, int, *readbudget.Budget) {
	if !i.ready() {
		return nil, 0, nil
	}
	return i.current.NextPipelineBatch(maxRows, maxBytes)
}

func (i *logWindowIterator) ready() bool {
	for i.fetch != nil && i.err == nil {
		if i.current != nil && len(i.current.remaining) > 0 {
			return true
		}
		i.current = nil
		if i.windows.remaining.End.Before(i.windows.remaining.Start) {
			return false
		}
		i.current, i.err = nextLogWindow(&i.windows, i.fetch)
	}
	return false
}

type logWindows struct {
	remaining   logqlengine.EvalParams
	width       time.Duration
	growthDelay int
}

func nextLogWindow[T any](i *logWindows, fetch func(logqlengine.EvalParams) (T, error)) (T, error) {
	for {
		window := i.remaining
		// Bounds are inclusive. Keep all entries with a given timestamp in one window.
		delta := i.width - time.Nanosecond
		reverse := window.Direction == logqlengine.DirectionBackward
		if reverse {
			if lo := window.End.Add(-delta); lo.After(window.Start) {
				window.Start = lo
			}
		} else if hi := window.Start.Add(delta); hi.Before(window.End) {
			window.End = hi
		}

		iter, err := fetch(window)
		if err != nil {
			width := window.End.Sub(window.Start) + time.Nanosecond
			if !errors.Is(err, readbudget.ErrExceeded) || width == time.Nanosecond {
				return iter, err
			}
			// Retry from the same boundary. A failed fetch has not exposed any entries.
			i.width = width / 2
			// Give the smaller size a few reads before growing again.
			i.growthDelay = 3
			continue
		}

		if reverse {
			i.remaining.End = window.Start.Add(-time.Nanosecond)
		} else {
			i.remaining.Start = window.End.Add(time.Nanosecond)
		}
		if i.growthDelay > 0 {
			i.growthDelay--
		} else {
			i.width = min(2*i.width, maxLogWindow)
		}
		return iter, nil
	}
}

func (i *logWindowIterator) Err() error { return i.err }

func (i *logWindowIterator) Close() error {
	i.fetch = nil
	i.current = nil
	return nil
}
