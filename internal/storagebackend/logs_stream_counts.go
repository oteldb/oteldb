package storagebackend

import (
	"context"
	"math"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage"
	"github.com/oteldb/storage/engine"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"go.opentelemetry.io/otel/attribute"

	"github.com/oteldb/oteldb/internal/iterators"
	"github.com/oteldb/oteldb/internal/logql"
	"github.com/oteldb/oteldb/internal/logql/logqlengine"
	"github.com/oteldb/oteldb/internal/logql/logqlengine/logqlabels"
	"github.com/oteldb/oteldb/internal/logql/logqlengine/logqlmetric"
	"github.com/oteldb/oteldb/internal/logstorage"
	"github.com/oteldb/oteldb/internal/otelstorage"
)

// tryStreamVolumes groups the per-stream row or byte totals returned by the volume RPC.
// The selector and grouping are evaluated once per stream, including synthetic service_name.
func (n *bucketSamplingNode) tryStreamVolumes(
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
	if !n.streamVolumeLabels(ctx, tenant, lo, end) {
		return nil, false, nil
	}

	ctx, span := n.src.q.b.tracer.Start(ctx, "storagebackend.logs.stream_counts")
	defer span.End()
	batches, err := src.LogByteVolume(ctx, tenant, start, end,
		engine.WindowSpec{Step: step, Window: window, Anchor: start}, nil)
	if errors.Is(err, fetch.ErrLogByteVolumeUnsupported) {
		return nil, false, nil
	}
	if err != nil {
		return nil, true, err
	}
	span.SetAttributes(attribute.Int("storage.streams", len(batches)))

	selector := n.src.selectorMatchers()
	steps := make([]logqlmetric.Step, numSteps)
	set := logqlabels.NewLabelSet()
	for _, batch := range batches {
		set.SetFromRecord(logstorage.Record{
			ResourceAttrs: otelAttrs(batch.Series.Resource.Attributes),
			ScopeAttrs:    otelAttrs(batch.Series.Scope.Attributes),
		})
		if !selector.match(set) {
			continue
		}
		group := make(map[string]string, len(n.by))
		for _, label := range n.by {
			if v, ok := set.GetString(label); ok {
				group[string(label)] = v
			}
		}
		labels := logqlabels.AggregatedLabelsFromMap(group)
		for _, w := range batch.Windows {
			delta := uint64(w.End) - uint64(start)
			if w.End < start || w.End > end || delta%uint64(step) != 0 || delta/uint64(step) >= uint64(numSteps) {
				return nil, true, errors.New("log stream count returned a window outside the requested grid")
			}
			if w.Rows > 0 {
				i := int(delta / uint64(step))
				value := float64(w.Rows)
				if n.op == bytesSampling {
					value = w.Sum
				}
				steps[i].Samples = append(steps[i].Samples, logqlmetric.Sample{Data: value, Set: labels})
			}
		}
	}
	populated := steps[:0]
	for i, s := range steps {
		if len(s.Samples) > 0 {
			s.Timestamp = otelstorage.Timestamp(start + int64(i)*step)
			populated = append(populated, s)
		}
	}
	return iterators.Slice(populated), true, nil
}

// streamVolumeLabels checks the normalized label names against the per-record key inventory.
func (n *bucketSamplingNode) streamVolumeLabels(ctx context.Context, tenant signal.TenantID, lo, hi int64) bool {
	wanted := make(map[logql.Label]struct{}, len(n.by)+len(n.src.selector))
	for _, label := range n.by {
		wanted[label] = struct{}{}
	}
	for _, matcher := range n.src.selector {
		wanted[matcher.Label] = struct{}{}
	}
	for label := range wanted {
		switch string(label) {
		case logstorage.LabelSeverity, logstorage.LabelDetectedLevel, logstorage.LabelTraceID, logstorage.LabelSpanID:
			return false
		}
	}

	keys, err := n.src.q.b.src.LogKeys(ctx, tenant, lo, hi)
	if err != nil {
		return false
	}
	for _, k := range keys {
		if k.Scope&storage.KeyScopeRecord != 0 {
			if _, ok := wanted[logql.Label(otelstorage.KeyToLabel(string(k.Key)))]; ok {
				return false
			}
		}
	}
	return true
}
