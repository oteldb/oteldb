package ingest

import (
	"context"
	"flag"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-faster/errors"
)

var (
	errEventLimit = errors.New("event limit reached")
	errDuration   = errors.New("ingest duration elapsed")
)

type RunOptions struct {
	Duration              time.Duration
	Rate, ByteRate, Limit int64
	ReplayNow             bool
}

func (o *RunOptions) Flags(fs *flag.FlagSet) {
	fs.DurationVar(&o.Duration, "duration", 0, "wall-clock ingest duration (0 runs until input ends)")
	fs.Int64Var(&o.Rate, "rate", 0, "target events per second across all workers (0 is unlimited)")
	fs.Int64Var(&o.ByteRate, "bytes-per-second", 0, "target uncompressed JSON bytes per second across all workers (0 is unlimited)")
	fs.Int64Var(&o.Limit, "limit", 0, "maximum events to ingest across all workers (0 is unlimited)")
	fs.BoolVar(&o.ReplayNow, "replay-now", false, "stamp log records with the replay time, preserving the original JSON")
}

// Ingest opens one destination and shares the run limits across all batches.
func (o RunOptions) Ingest(
	ctx context.Context,
	dest Destination,
	limits Limits,
	run func(context.Context, func() *Batch) error,
) (err error) {
	if limits.Bytes == 0 {
		limits.Bytes = 8 << 20
		if dest.otlpEndpoint != "" {
			limits.Bytes = defaultOTLPBatchBytes
		}
	}
	if err := limits.Validate(); err != nil {
		return err
	}
	if o.Duration < 0 || o.Rate < 0 || o.ByteRate < 0 || o.Limit < 0 {
		return errors.New("duration, rate, bytes-per-second and limit must be nonnegative")
	}
	if o.Duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, o.Duration, errDuration)
		defer cancel()
	}
	write, closeStore, err := dest.Open(ctx)
	if err != nil {
		return err
	}
	defer func() { err = Shutdown(closeStore, err) }()

	var gate *writeGate
	if o.Limit > 0 || o.Rate > 0 || o.ByteRate > 0 {
		gate = &writeGate{options: o}
		gate.remaining.Store(o.Limit)
	}
	limits = o.batchLimits(limits)
	err = run(ctx, func() *Batch {
		batch := NewBatch(write, limits)
		batch.gate, batch.replayNow = gate, o.ReplayNow
		return batch
	})
	if errors.Is(err, errEventLimit) ||
		errors.Is(context.Cause(ctx), errDuration) && errors.Is(err, context.DeadlineExceeded) ||
		ctx.Err() == context.Canceled && errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

func (o RunOptions) batchLimits(limits Limits) Limits {
	// Dispatch about four batches per second at low rates instead of waiting for a full batch.
	if o.Rate > 0 {
		limits.Rows = int(min(int64(limits.Rows), max(1, o.Rate/4)))
	}
	if o.Limit > 0 {
		limits.Rows = int(min(int64(limits.Rows), o.Limit))
	}
	if o.ByteRate > 0 {
		limits.Bytes = int(min(int64(limits.Bytes), max(1, o.ByteRate/4)))
	}
	return limits
}

type writeGate struct {
	mu        sync.Mutex
	options   RunOptions
	remaining atomic.Int64
}

func (g *writeGate) flush(ctx context.Context, b *Batch, count int) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if g.options.Limit > 0 {
		remaining := g.remaining.Load()
		if remaining == 0 {
			return errEventLimit
		}
		count = int(min(int64(count), remaining))
	}
	delay := paceDelay(int64(count), g.options.Rate)
	if g.options.ByteRate > 0 {
		delay = max(delay, paceDelay(b.bodyBytes(count), g.options.ByteRate))
	}
	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := b.writePrefix(ctx, count); err != nil {
		return err
	}
	if g.options.Limit > 0 && g.remaining.Add(-int64(count)) == 0 {
		return errEventLimit
	}
	return nil
}

func paceDelay(count, perSecond int64) time.Duration {
	if perSecond <= 0 {
		return 0
	}
	ns := float64(count) / float64(perSecond) * float64(time.Second)
	if ns >= math.MaxInt64 {
		return math.MaxInt64
	}
	return time.Duration(math.Ceil(ns))
}
