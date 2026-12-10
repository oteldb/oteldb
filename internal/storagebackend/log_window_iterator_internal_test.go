package storagebackend

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/oteldb/internal/iterators"
	"github.com/oteldb/oteldb/internal/logql/logqlengine"
	"github.com/oteldb/oteldb/internal/otelstorage"
)

func TestLogWindowIteratorBoundaries(t *testing.T) {
	t.Parallel()

	const start = 1_700_000_000_000_000_000
	for _, tc := range []struct {
		direction logqlengine.Direction
		bounds    [][2]int64
	}{
		{logqlengine.DirectionForward, [][2]int64{{0, 1}, {2, 4}}},
		{logqlengine.DirectionBackward, [][2]int64{{3, 4}, {0, 2}}},
	} {
		t.Run(string(tc.direction), func(t *testing.T) {
			want := []int64{0, 1, 1, 2, 3, 3, 4}
			if tc.direction == logqlengine.DirectionBackward {
				slices.Reverse(want)
			}

			var bounds [][2]int64
			i := logWindowIterator{
				remaining: logqlengine.EvalParams{
					Start: time.Unix(0, start), End: time.Unix(0, start+4), Direction: tc.direction, Limit: -1,
				},
				width: 2 * time.Nanosecond,
				fetch: func(p logqlengine.EvalParams) (logqlengine.EntryIterator, error) {
					lo, hi := p.Start.UnixNano()-start, p.End.UnixNano()-start
					bounds = append(bounds, [2]int64{lo, hi})
					var result []logqlengine.Entry
					for _, ts := range want {
						if lo <= ts && ts <= hi {
							result = append(result, logqlengine.Entry{Timestamp: otelstorage.Timestamp(start + ts)})
						}
					}
					return iterators.Slice(result), nil
				},
			}

			var got []int64
			require.NoError(t, iterators.ForEach(&i, func(e logqlengine.Entry) error {
				got = append(got, int64(e.Timestamp)-start)
				return nil
			}))
			require.NoError(t, i.Close())
			require.Equal(t, tc.bounds, bounds)
			require.Equal(t, want, got)
		})
	}
}
