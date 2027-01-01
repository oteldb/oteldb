package storagebackend

import (
	"context"
	"math"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/engine"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"

	"github.com/oteldb/oteldb/internal/iterators"
	"github.com/oteldb/oteldb/internal/logql/logqlengine"
	"github.com/oteldb/oteldb/internal/logql/logqlengine/logqlabels"
	"github.com/oteldb/oteldb/internal/logql/logqlengine/logqlmetric"
	"github.com/oteldb/oteldb/internal/otelstorage"
)

type logByteVolumeSource interface {
	LogByteVolume(context.Context, signal.TenantID, int64, int64, engine.WindowSpec, []fetch.Matcher) ([]engine.NamedWindowAgg, error)
}

func (n *bucketSamplingNode) tryByteVolume(
	ctx context.Context, start, end, step, window int64, numSteps int,
) (it logqlengine.StepIterator, used bool, err error) {
	tenant, err := n.src.q.b.tenantFor(ctx)
	if err != nil {
		return nil, true, err
	}
	src, ok := n.src.q.b.src.(logByteVolumeSource)
	if !ok || len(n.src.conditions) != 0 {
		return nil, false, nil
	}
	lo := int64(math.MinInt64)
	if start >= math.MinInt64+window {
		lo = start - window
	}
	matchers, conditions, fullyPushed := n.src.streamFilters(ctx, tenant, lo, end)
	if !fullyPushed || len(conditions) != 0 {
		return nil, false, nil
	}
	batches, err := src.LogByteVolume(ctx, tenant, start, end,
		engine.WindowSpec{Step: step, Window: window, Anchor: start}, matchers)
	if errors.Is(err, fetch.ErrLogByteVolumeUnsupported) {
		return nil, false, nil
	}
	if err != nil {
		return nil, true, err
	}

	// Sum across streams here; the split querier can apply the full typed stream matcher
	// before this point even when the owner received only its finite string hint.
	totals := make([]float64, numSteps)
	present := make([]bool, numSteps)
	for j := range batches {
		for _, w := range batches[j].Windows {
			delta := uint64(w.End) - uint64(start)
			if w.End < start || w.End > end || delta%uint64(step) != 0 || delta/uint64(step) >= uint64(numSteps) {
				return nil, true, errors.New("log byte volume returned a window outside the requested grid")
			}
			i := int(delta / uint64(step))
			totals[i] += w.Sum
			present[i] = present[i] || w.Rows > 0
		}
	}

	labelSet := logqlabels.AggregatedLabelsFromMap(nil)
	steps := make([]logqlmetric.Step, 0, numSteps)
	for i, total := range totals {
		if present[i] {
			steps = append(steps, logqlmetric.Step{
				Timestamp: otelstorage.Timestamp(start + int64(i)*step),
				Samples:   []logqlmetric.Sample{{Data: total, Set: labelSet}},
			})
		}
	}
	return iterators.Slice(steps), true, nil
}
