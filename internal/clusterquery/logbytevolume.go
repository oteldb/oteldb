package clusterquery

import (
	"context"

	"github.com/oteldb/storage/engine"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

// LogByteVolume reads overlapping byte-volume windows from each log shard.
func (s *Source) LogByteVolume(
	ctx context.Context, tenant signal.TenantID, start, end int64, spec engine.WindowSpec, matchers []fetch.Matcher,
) ([]engine.NamedWindowAgg, error) {
	return gatherShards(ctx, s, tenant, func(ctx context.Context, sk signal.TenantID) ([]engine.NamedWindowAgg, error) {
		return s.rt.LogByteVolume(ctx, sk, start, end, spec, matchers)
	})
}
