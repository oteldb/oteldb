package clusterquery

import (
	"context"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/signal"
)

// HasLogSeverity reports whether any shard of the log tenant has a severity in the window.
func (s *Source) HasLogSeverity(ctx context.Context, tenant signal.TenantID, start, end int64) (bool, error) {
	for _, sk := range s.shardKeys(tenant) {
		present, err := s.rt.HasLogSeverity(ctx, sk, start, end)
		if err != nil {
			return false, errors.Wrapf(err, "check log severity of shard %q", sk)
		}
		if present {
			return true, nil
		}
	}
	return false, nil
}
