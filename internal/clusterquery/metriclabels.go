package clusterquery

import (
	"context"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

// metricLabels gathers sorted prefixes from one complete owner of each shard.
// Matchers that cannot cross the wire still need the identity-based path.
func (s *Source) metricLabels(ctx context.Context, tenant signal.TenantID, r fetch.Request, name []byte) ([]string, error) {
	eq := fetch.EqualitySpecs(r.Matchers)
	if r.LabelLimit <= 0 || len(eq) != len(r.Matchers) {
		return nil, fetch.ErrLabelsUnsupported
	}
	req := cluster.LabelsRequest{
		Signal: signal.Metric, Start: r.Start, End: r.End, Name: name, Equal: eq, Limit: r.LabelLimit,
	}
	var all []string
	for _, sk := range s.shardKeys(tenant) {
		got, err := s.rt.Labels(ctx, req, sk)
		if err != nil {
			return nil, errors.Wrapf(err, "list metric labels of shard %q", sk)
		}
		all = append(all, fetch.LimitLabels(got, r.LabelLimit)...)
	}
	slices.Sort(all)
	return fetch.LimitLabels(slices.Compact(all), r.LabelLimit), nil
}
