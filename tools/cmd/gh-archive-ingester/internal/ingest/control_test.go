package ingest

import (
	"context"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/go-faster/errors"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/signal/log"
)

func TestGlobalEventLimit(t *testing.T) {
	t.Parallel()
	const workers, limit = 6, 11
	gate := &writeGate{options: RunOptions{Limit: limit}}
	gate.remaining.Store(limit)
	var accepted atomic.Int64
	write := func(ctx context.Context, batch log.Logs) (int64, error) {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		n := int64(len(batch.Resources[0].Scopes[0].Records))
		accepted.Add(n)
		return n, nil
	}
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for range workers {
		wg.Go(func() {
			batch := NewBatch(write, Limits{Rows: 3, Bytes: 1024})
			batch.gate = gate
			errs <- Load(t.Context(), strings.NewReader(first+"\n"+second+"\n"+third), batch, 1024)
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			require.ErrorIs(t, err, errEventLimit)
		}
	}
	require.EqualValues(t, limit, accepted.Load())
}

func TestEventLimitDoesNotWaitForEOF(t *testing.T) {
	t.Parallel()
	const limit = 3
	batch := NewBatch(func(ctx context.Context, batch log.Logs) (int64, error) {
		return int64(len(batch.Resources[0].Scopes[0].Records)), ctx.Err()
	}, Limits{Rows: 2, Bytes: 4096})
	batch.gate = &writeGate{options: RunOptions{Limit: limit}}
	batch.gate.remaining.Store(limit)
	input := io.MultiReader(strings.NewReader(first+"\n"+second+"\n"+third+"\n"), iotest.ErrReader(errors.New("unexpected read")))
	require.ErrorIs(t, Load(t.Context(), input, batch, 1024), errEventLimit)
	require.EqualValues(t, limit, batch.Rows)
}

func TestPacing(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		options RunOptions
		timeout time.Duration
		elapsed time.Duration
	}{
		{"events", RunOptions{Rate: 1}, 2 * time.Second, time.Second},
		{"bytes", RunOptions{ByteRate: int64(len(first))}, 2 * time.Second, time.Second},
		{"both", RunOptions{Rate: 4, ByteRate: int64(len(first))}, 2 * time.Second, time.Second},
		{"canceled", RunOptions{Rate: 1}, 100 * time.Millisecond, 100 * time.Millisecond},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), test.timeout)
				defer cancel()
				calls := 0
				batch := NewBatch(func(context.Context, log.Logs) (int64, error) {
					calls++
					return 1, nil
				}, Limits{Rows: 2, Bytes: 1024})
				batch.gate = &writeGate{options: test.options}
				start := time.Now()
				err := Load(ctx, strings.NewReader(first), batch, 1024)
				require.Equal(t, test.elapsed, time.Since(start))
				if errors.Is(err, context.DeadlineExceeded) {
					require.Less(t, test.timeout, time.Second)
					require.Zero(t, calls)
				} else {
					require.NoError(t, err)
					require.Equal(t, 1, calls)
				}
			})
		})
	}
}
