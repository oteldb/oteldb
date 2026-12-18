// Package ingest batches GitHub events for native oteldb and OTLP.
package ingest

import (
	"context"
	"flag"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-faster/errors"
	"github.com/oteldb/storage"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/cluster/router"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/signal/log"
)

type (
	WriteLogs func(context.Context, log.Logs) (int64, error)
	Close     func(context.Context) error
)

type Destination struct {
	dir, etcd, root, tenant string
	rf, shards              int
	otlpEndpoint            string
	otlpProtocol            string
}

func (d *Destination) Flags(fs *flag.FlagSet) {
	fs.StringVar(&d.dir, "dir", "", "local oteldb data directory (offline, exclusive access)")
	fs.StringVar(&d.etcd, "etcd", "", "comma-separated etcd endpoints for native cluster writes")
	fs.StringVar(&d.root, "cluster-root", "", "cluster's etcd key prefix")
	fs.IntVar(&d.rf, "cluster-rf", 0, "cluster's replication factor (0 uses storage default)")
	fs.IntVar(&d.shards, "cluster-shards", 0, "cluster's shards per tenant (0 uses storage default)")
	fs.StringVar(&d.tenant, "tenant", "default", "destination tenant")
	fs.StringVar(&d.otlpEndpoint, "otlp-endpoint", "", "OTLP endpoint URL (HTTP base or full /v1/logs URL; gRPC URL or host:port)")
	fs.StringVar(&d.otlpProtocol, "otlp-protocol", "http/protobuf", "OTLP transport: http/protobuf or grpc")
}

func (d Destination) Open(ctx context.Context) (WriteLogs, Close, error) {
	if d.otlpEndpoint != "" {
		if d.etcd != "" || d.dir != "" || d.root != "" || d.rf != 0 || d.shards != 0 || d.tenant != "default" && d.tenant != "" {
			return nil, nil, errors.New("OTLP endpoint cannot be combined with native destination options")
		}
		return openOTLP(d.otlpEndpoint, d.otlpProtocol)
	}
	if (d.dir == "") == (d.etcd == "") {
		return nil, nil, errors.New("specify exactly one of -dir, -etcd or -otlp-endpoint")
	}
	if d.tenant == "" || d.rf < 0 || d.shards < 0 {
		return nil, nil, errors.New("tenant must be nonempty and cluster counts must be nonnegative")
	}
	tenantOf := func(signal.Resource, signal.Scope) signal.TenantID {
		return signal.TenantID(d.tenant)
	}
	if d.dir != "" {
		if d.root != "" || d.rf != 0 || d.shards != 0 {
			return nil, nil, errors.New("cluster settings require -etcd")
		}
		return openLocal(ctx, d.dir, tenantOf)
	}

	endpoints := strings.Split(d.etcd, ",")
	for i, endpoint := range endpoints {
		endpoints[i] = strings.TrimSpace(endpoint)
		if endpoints[i] == "" {
			return nil, nil, errors.New("empty etcd endpoint")
		}
	}
	r, err := router.Open(ctx, router.Config{
		Etcd: endpoints, Root: d.root, RF: d.rf, ShardsPerTenant: d.shards,
	})
	if err != nil {
		return nil, nil, errors.Wrap(err, "open native cluster router")
	}
	return func(ctx context.Context, batch log.Logs) (int64, error) {
		written, err := r.WriteLogs(ctx, batch, tenantOf)
		if err != nil {
			// The router cannot attribute accepted rows on an ambiguous RPC failure.
			return 0, err
		}
		if written.Rejected.Total() != 0 {
			return int64(written.Accepted), errors.Errorf("cluster rejected %d records (out of order %d, cardinality %d, in flight %d, retention %d)",
				written.Rejected.Total(), written.Rejected.OOO, written.Rejected.Cardinality, written.Rejected.InFlight, written.Rejected.Retention)
		}
		return int64(written.Accepted), nil
	}, r.Close, nil
}

func openLocal(ctx context.Context, dir string, tenantOf func(signal.Resource, signal.Scope) signal.TenantID) (WriteLogs, Close, error) {
	fb, err := file.New(filepath.Join(dir, "parts"))
	if err != nil {
		return nil, nil, errors.Wrap(err, "open file backend")
	}
	s, err := storage.Open(ctx, storage.Options{
		Backend: fb, WALDir: filepath.Join(dir, "wal"),
		Tenant: tenantOf,
		// Archive partitions can overlap and workers finish in any order.
		OOOWindow: -1,
	})
	if err != nil {
		return nil, nil, errors.Wrap(err, "open local storage")
	}
	return func(ctx context.Context, batch log.Logs) (int64, error) {
		written, err := s.WriteLogs(ctx, batch)
		if err != nil {
			return written.Accepted, err
		}
		if written.Rejected != 0 {
			return written.Accepted, errors.Errorf("local storage rejected %d records (%s)", written.Rejected, written.RejectedReason)
		}
		return written.Accepted, nil
	}, s.Close, nil
}

// Shutdown gives storage a fresh context to persist the accepted tail after cancellation.
func Shutdown(closeStore Close, runErr error) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	return errors.Join(runErr, closeStore(ctx))
}
