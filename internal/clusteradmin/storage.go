package clusteradmin

import (
	"cmp"
	"context"
	"maps"
	"slices"

	"github.com/oteldb/oteldb/internal/adminapi"
)

// GetStorage implements getStorage operation.
//
// Every counter is the sum over the nodes that answered, so replicated data is counted once per
// replica — these are per-node schemas and there is nothing in them to deduplicate by.
// /api/v1/cluster/storage is the view that separates the two readings.
//
// A request naming a node is that node's own report, forwarded unchanged.
func (a *Aggregator) GetStorage(ctx context.Context, params adminapi.GetStorageParams) (*adminapi.StorageStats, error) {
	if node, ok := params.Node.Get(); ok {
		return forward(ctx, a, "storage", node, func(ctx context.Context, p Peer) (*adminapi.StorageStats, error) {
			return p.Client.GetStorage(ctx, adminapi.GetStorageParams{})
		})
	}

	answers, err := fanout(ctx, a, "storage",
		func(ctx context.Context, p Peer) (*adminapi.StorageStats, error) {
			return p.Client.GetStorage(ctx, adminapi.GetStorageParams{})
		},
	)
	if err != nil {
		return nil, err
	}

	stats := &adminapi.StorageStats{NodeReports: storageNodeReports(answers)}
	engine := adminapi.EngineStats{Tenants: []adminapi.TenantStats{}}

	tenants := map[string]*adminapi.TenantStats{}
	var order []string
	var haveEngine bool
	var admission retentionAdmissionState

	for _, r := range answers {
		if !r.ok() {
			continue
		}

		stats.StorageEnabled = stats.StorageEnabled || r.Value.StorageEnabled
		stats.ClickhouseEnabled = stats.ClickhouseEnabled || r.Value.ClickhouseEnabled

		e, ok := r.Value.Engine.Get()
		if !ok {
			continue
		}
		haveEngine = true
		admission.add(e.RejectOutOfRetention)

		addCaches(&engine.Caches, e.Caches)
		addMaintenance(&engine.Maintenance, e.Maintenance)

		if c, ok := e.Cluster.Get(); ok {
			mergeClusterStats(&engine.Cluster, c)
		}

		for _, t := range e.Tenants {
			into, seen := tenants[t.Tenant]
			if !seen {
				into = &adminapi.TenantStats{Tenant: t.Tenant, Signals: []adminapi.EngineSignalStats{}}
				tenants[t.Tenant] = into
				order = append(order, t.Tenant)
			}
			addTenantStats(into, t)
		}
	}

	if !haveEngine {
		return stats, nil
	}

	slices.Sort(order)
	for _, name := range order {
		engine.Tenants = append(engine.Tenants, *tenants[name])
	}
	engine.RejectOutOfRetention = admission.result()
	stats.Engine = adminapi.NewOptEngineStats(engine)

	return stats, nil
}

func addCaches(into *adminapi.CacheStats, from adminapi.CacheStats) {
	into.DecodeCache.Hits += from.DecodeCache.Hits
	into.DecodeCache.Misses += from.DecodeCache.Misses
	into.DecodeCache.Bytes += from.DecodeCache.Bytes
	into.DecodeCache.Items += from.DecodeCache.Items
	addReadCache(&into.ObjectRead, from.ObjectRead)
	addReadCache(&into.RecordDecode, from.RecordDecode)
	if postings, ok := from.Postings.Get(); ok {
		sum, _ := into.Postings.Get()
		sum.Hits += postings.Hits
		sum.Builds += postings.Builds
		sum.Joins += postings.Joins
		sum.Skipped += postings.Skipped
		sum.ChunksVisited += postings.ChunksVisited
		sum.ChunksAvoided += postings.ChunksAvoided
		sum.Evictions += postings.Evictions
		sum.Bytes += postings.Bytes
		sum.Items += postings.Items
		into.Postings.SetTo(sum)
	}
	if symbols, ok := from.ProfileSymbols.Get(); ok {
		sum, _ := into.ProfileSymbols.Get()
		sum.Hits += symbols.Hits
		sum.Misses += symbols.Misses
		sum.Bytes += symbols.Bytes
		sum.Items += symbols.Items
		into.ProfileSymbols.SetTo(sum)
	}
}

func addReadCache(into *adminapi.OptObjectReadCacheStats, from adminapi.OptObjectReadCacheStats) {
	read, ok := from.Get()
	if !ok {
		return
	}
	sum, _ := into.Get()
	sum.Hits += read.Hits
	sum.Misses += read.Misses
	sum.Evictions += read.Evictions
	sum.Bytes += read.Bytes
	sum.Items += read.Items
	into.SetTo(sum)
}

// addMaintenance sums the cycle counters and keeps the most recent cycle, which is the one an
// operator is asking about when the page says a merge just ran.
func addMaintenance(into *adminapi.MaintenanceStats, from adminapi.MaintenanceStats) {
	into.Cycles += from.Cycles
	into.LastCycleTasks += from.LastCycleTasks

	start, ok := from.LastCycleStart.Get()
	if !ok {
		return
	}
	if cur, had := into.LastCycleStart.Get(); had && !start.After(cur) {
		return
	}

	into.LastCycleStart = adminapi.NewOptDateTime(start)
	into.LastCycleDurationSeconds = from.LastCycleDurationSeconds
}

// mergeClusterStats folds a node's cluster view into the aggregate. Membership is a cluster-level
// observation and is taken from the first node that reports it; the part-sync and erasure-coding counters
// are per-node tallies of cluster work and are summed. Self stays empty: the aggregator is not a
// ring member, and naming one node there would read as the cluster having a single identity.
func mergeClusterStats(into *adminapi.OptClusterStats, from adminapi.ClusterStats) {
	cur, ok := into.Get()
	if !ok {
		cur = adminapi.ClusterStats{Members: from.Members, Owned: []string{}}
	}

	owned := map[string]struct{}{}
	for _, s := range cur.Owned {
		owned[s] = struct{}{}
	}
	for _, s := range from.Owned {
		owned[s] = struct{}{}
	}

	cur.Owned = slices.Sorted(maps.Keys(owned))

	if ps, ok := from.PartSync.Get(); ok {
		acc, _ := cur.PartSync.Get()
		acc.Passes += ps.Passes
		acc.Mirrored += ps.Mirrored
		acc.Copied += ps.Copied
		acc.CopiedBytes += ps.CopiedBytes
		acc.Pruned += ps.Pruned
		acc.Errors += ps.Errors
		if last, ok := ps.LastSync.Get(); ok {
			if prev, had := acc.LastSync.Get(); !had || last.After(prev) {
				acc.LastSync = adminapi.NewOptDateTime(last)
			}
		}
		cur.PartSync = adminapi.NewOptPartSyncStats(acc)
	}

	if ec, ok := from.Ec.Get(); ok {
		acc, _ := cur.Ec.Get()
		acc.Converted += ec.Converted
		acc.ConvertErrors += ec.ConvertErrors
		acc.RepairedSlots += ec.RepairedSlots
		acc.RepairErrors += ec.RepairErrors
		acc.PrunedStagedParts += ec.PrunedStagedParts
		acc.Reconstructs += ec.Reconstructs
		acc.ReconstructErrors += ec.ReconstructErrors
		cur.Ec = adminapi.NewOptECStats(acc)
	}

	*into = adminapi.NewOptClusterStats(cur)
}

func addTenantStats(into *adminapi.TenantStats, from adminapi.TenantStats) {
	into.TotalSeries += from.TotalSeries
	into.TotalParts += from.TotalParts

	into.Admission.Accepted += from.Admission.Accepted
	into.Admission.RejectedOoo += from.Admission.RejectedOoo
	into.Admission.RejectedRate += from.Admission.RejectedRate
	into.Admission.RejectedCardinality += from.Admission.RejectedCardinality
	into.Admission.RejectedInFlight += from.Admission.RejectedInFlight
	if n, known := from.Admission.RejectedRetention.Get(); known {
		into.Admission.RejectedRetention = adminapi.NewOptInt64(into.Admission.RejectedRetention.Or(0) + n)
	}
	into.Admission.SampledDropped += from.Admission.SampledDropped
	into.Admission.Overflowed += from.Admission.Overflowed

	for _, s := range from.Signals {
		clearNodeSignalState(&s)
		if !s.RetainFrom.IsSet() {
			s.RetentionLagSeconds.Reset()
			if s.RetentionBoundBy.IsSet() {
				s.RetentionBoundBy = adminapi.NewOptRetentionBound(adminapi.RetentionBoundNone)
			}
		}
		i, found := slices.BinarySearchFunc(into.Signals, s.Signal,
			func(e adminapi.EngineSignalStats, want adminapi.Signal) int { return cmp.Compare(e.Signal, want) },
		)
		if found {
			addSignalStats(&into.Signals[i], s)

			continue
		}
		into.Signals = slices.Insert(into.Signals, i, s)
	}
}

func addSignalStats(into *adminapi.EngineSignalStats, from adminapi.EngineSignalStats) {
	addRetentionStats(into, from)
	into.Series += from.Series
	into.HeadItems += from.HeadItems
	into.HeadBytes += from.HeadBytes
	into.Parts += from.Parts
	into.SealedParts += from.SealedParts
	into.MergeBacklog += from.MergeBacklog
	into.MergeCandidates += from.MergeCandidates
	into.WalSegments += from.WalSegments
	into.WalBytes += from.WalBytes
	into.MergeRunning = into.MergeRunning || from.MergeRunning
	into.Wal = into.Wal || from.Wal

	if from.MergeCapBytes > into.MergeCapBytes {
		into.MergeCapBytes = from.MergeCapBytes
	}
	if t, ok := from.MinTime.Get(); ok {
		if cur, had := into.MinTime.Get(); !had || t.Before(cur) {
			into.MinTime = adminapi.NewOptDateTime(t)
		}
	}
	if t, ok := from.MaxTime.Get(); ok {
		if cur, had := into.MaxTime.Get(); !had || t.After(cur) {
			into.MaxTime = adminapi.NewOptDateTime(t)
		}
	}
}
