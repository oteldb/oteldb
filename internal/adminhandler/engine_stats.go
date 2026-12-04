package adminhandler

import (
	"time"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage"
	"github.com/oteldb/storage/signal"

	"github.com/oteldb/oteldb/internal/adminapi"
)

// mapEngineStats converts an embedded-storage snapshot into the admin API representation.
func mapEngineStats(s storage.StoreStats) adminapi.EngineStats {
	postings := s.Caches.Postings
	symbols := s.Caches.ProfileSymbols
	out := adminapi.EngineStats{
		Tenants: make([]adminapi.TenantStats, 0, len(s.Tenants)),
		Caches: adminapi.CacheStats{
			DecodeCache: adminapi.DecodeCacheStats{
				Hits:   s.Caches.Decode.Hits,
				Misses: s.Caches.Decode.Misses,
				Bytes:  s.Caches.Decode.Bytes,
				Items:  int64(s.Caches.Decode.Items),
			},
			Postings: adminapi.NewOptPostingCacheStats(adminapi.PostingCacheStats{
				Hits:          postings.Hits,
				Builds:        postings.Builds,
				Joins:         postings.Joins,
				Skipped:       postings.Skipped,
				ChunksVisited: postings.ChunksVisited,
				ChunksAvoided: postings.ChunksAvoided,
				Evictions:     postings.Evictions,
				Bytes:         postings.Bytes,
				Items:         int64(postings.Items),
			}),
			ProfileSymbols: adminapi.NewOptProfileSymbolCacheStats(adminapi.ProfileSymbolCacheStats{
				Hits:   symbols.Hits,
				Misses: symbols.Misses,
				Bytes:  symbols.Bytes,
				Items:  int64(symbols.Items),
			}),
		},
		Maintenance: mapMaintenanceStats(s.Maintenance),
	}
	if read := s.Caches.ObjectRead; read != nil {
		out.Caches.ObjectRead.SetTo(adminapi.ObjectReadCacheStats{
			Hits:      read.Hits,
			Misses:    read.Misses,
			Evictions: read.Evictions,
			Bytes:     read.Bytes,
			Items:     int64(read.Items),
		})
	}
	if cache := s.Caches.RecordDecode; cache != nil {
		out.Caches.RecordDecode.SetTo(adminapi.ObjectReadCacheStats{
			Hits: cache.Hits, Misses: cache.Misses, Evictions: cache.Evictions,
			Bytes: cache.Bytes, Items: int64(cache.Items),
		})
	}
	for _, t := range s.Tenants {
		out.Tenants = append(out.Tenants, mapTenantStats(t))
	}
	if c := s.Cluster; c != nil {
		out.Cluster = adminapi.NewOptClusterStats(mapClusterStats(*c))
	}
	return out
}

func mapMaintenanceStats(m storage.MaintenanceStats) adminapi.MaintenanceStats {
	ms := adminapi.MaintenanceStats{
		Cycles:                   m.Cycles,
		LastCycleDurationSeconds: time.Duration(m.LastCycleDurationNano).Seconds(),
		LastCycleTasks:           m.LastCycleTasks,
	}
	if m.LastCycleStartUnixNano > 0 {
		ms.LastCycleStart = adminapi.NewOptDateTime(time.Unix(0, m.LastCycleStartUnixNano).UTC())
	}
	return ms
}

func mapTenantStats(t storage.TenantStats) adminapi.TenantStats {
	ts := adminapi.TenantStats{
		Tenant: string(t.Tenant),
		Admission: adminapi.AdmissionStats{
			Accepted:            t.Admission.Accepted,
			RejectedOoo:         t.Admission.RejectedOOO,
			RejectedRate:        t.Admission.RejectedRate,
			RejectedCardinality: t.Admission.RejectedCardinality,
			RejectedInFlight:    t.Admission.RejectedInFlight,
			RejectedRetention:   adminapi.NewOptInt64(t.Admission.RejectedRetention),
			SampledDropped:      t.Admission.SampledDropped,
			Overflowed:          t.Admission.Overflowed,
		},
		Signals: make([]adminapi.EngineSignalStats, 0, len(t.Signals)),
	}
	complete := true
	for _, s := range t.Signals {
		complete = complete && s.SeriesComplete
		ts.TotalSeries += s.Series
		ts.TotalParts += int64(s.Parts)
		ts.Signals = append(ts.Signals, mapSignalStats(s))
	}
	ts.TotalSeriesComplete = adminapi.NewOptBool(complete)
	return ts
}

func mapSignalStats(s storage.SignalStats) adminapi.EngineSignalStats {
	es := adminapi.EngineSignalStats{
		Signal:          mapSignal(s.Signal),
		Series:          s.Series,
		HeadItems:       s.HeadItems,
		HeadBytes:       s.HeadBytes,
		Parts:           int64(s.Parts),
		SealedParts:     int64(s.SealedParts),
		MergeRunning:    s.MergeRunning,
		MergeBacklog:    int64(s.MergeBacklog),
		MergeCandidates: int64(s.MergeCandidates),
		MergeCapBytes:   s.MergeCapBytes,
		Wal:             s.WAL,
		WalSegments:     int64(s.WALSegments),
		WalBytes:        s.WALBytes,
	}
	es.SeriesComplete = adminapi.NewOptBool(s.SeriesComplete)
	es.HasReadGap = adminapi.NewOptBool(s.HasReadGap)
	es.OutOfSpace = adminapi.NewOptBool(s.OutOfSpace)
	es.WantedParts = adminapi.NewOptInt64(int64(s.WantedParts))
	es.Holes = adminapi.NewOptInt64(int64(s.Holes))
	es.LostParts = adminapi.NewOptUint64(s.LostParts)
	es.IndexFenced = adminapi.NewOptBool(s.IndexFenced)
	es.IndexLoadError = adminapi.NewOptString(s.IndexLoadError)
	es.TenureUnestablished = adminapi.NewOptBool(s.TenureUnestablished)
	if s.HasReadGap {
		es.ReadGapAfterUnixNano = adminapi.NewOptInt64(s.ReadGapAfterUnixNano)
	}
	es.RetentionBoundBy = adminapi.NewOptRetentionBound(adminapi.RetentionBound(s.RetentionBoundBy.String()))
	if s.RetainFromUnixNano > 0 {
		es.RetainFrom = adminapi.NewOptDateTime(time.Unix(0, s.RetainFromUnixNano).UTC())
		lag := 0.0
		if s.Parts > 0 && s.MinTimeUnixNano < s.RetainFromUnixNano {
			lag = float64(s.RetainFromUnixNano)/1e9 - float64(s.MinTimeUnixNano)/1e9
		}
		es.RetentionLagSeconds = adminapi.NewOptFloat64(lag)
	}
	if s.MinTimeUnixNano > 0 {
		es.MinTime = adminapi.NewOptDateTime(time.Unix(0, s.MinTimeUnixNano).UTC())
	}
	if s.MaxTimeUnixNano > 0 {
		es.MaxTime = adminapi.NewOptDateTime(time.Unix(0, s.MaxTimeUnixNano).UTC())
	}
	return es
}

func mapClusterStats(c storage.ClusterStats) adminapi.ClusterStats {
	cs := adminapi.ClusterStats{
		Self:                  c.Self,
		Owned:                 c.Owned,
		Members:               make([]adminapi.ClusterMember, 0, len(c.Members)),
		PrivateBackend:        adminapi.NewOptBool(c.PrivateBackend),
		SelfAbsent:            adminapi.NewOptBool(c.SelfAbsent),
		Fenced:                adminapi.NewOptBool(c.Fenced),
		Rejoins:               adminapi.NewOptInt64(c.Rejoins),
		FenceDeadlineUnixNano: adminapi.NewOptInt64(c.FenceDeadlineUnixNano),
		LastRebalance:         make([]adminapi.ClusterRebalanceMove, 0, len(c.LastRebalance)),
		Placements:            make([]adminapi.ShardPlacement, 0, len(c.Placements)),
	}
	if cs.Owned == nil {
		cs.Owned = []string{}
	}
	for _, m := range c.Members {
		cm := adminapi.ClusterMember{ID: m.ID}
		if m.Zone != "" {
			cm.Zone = adminapi.NewOptString(m.Zone)
		}
		if m.Addr != "" {
			cm.Addr = adminapi.NewOptString(m.Addr)
		}
		cs.Members = append(cs.Members, cm)
	}
	for _, move := range c.LastRebalance {
		cs.LastRebalance = append(cs.LastRebalance, adminapi.ClusterRebalanceMove{
			Shard: move.Shard, Added: append([]string{}, move.Added...), Removed: append([]string{}, move.Removed...),
		})
	}
	for _, placement := range c.Placements {
		cs.Placements = append(cs.Placements, adminapi.ShardPlacement{
			Shard: placement.Shard, Owners: append([]string{}, placement.Owners...),
		})
	}
	if ps := c.PartSync; ps != nil {
		cs.PartSync = adminapi.NewOptPartSyncStats(mapPartSyncStats(*ps))
	}
	if ec := c.EC; ec != nil {
		cs.Ec = adminapi.NewOptECStats(mapECStats(*ec))
	}
	return cs
}

func mapPartSyncStats(ps storage.PartSyncStats) adminapi.PartSyncStats {
	out := adminapi.PartSyncStats{
		Passes:      ps.Passes,
		Mirrored:    ps.Mirrored,
		Copied:      ps.Copied,
		CopiedBytes: ps.CopiedBytes,
		Pruned:      ps.Pruned,
		Errors:      ps.Errors,
	}
	if ps.LastSyncUnixNano > 0 {
		out.LastSync = adminapi.NewOptDateTime(time.Unix(0, ps.LastSyncUnixNano).UTC())
	}
	return out
}

func mapECStats(ec storage.ECStats) adminapi.ECStats {
	return adminapi.ECStats{
		Converted:         ec.Converted,
		ConvertErrors:     ec.ConvertErrors,
		RepairedSlots:     ec.RepairedSlots,
		RepairErrors:      ec.RepairErrors,
		PrunedStagedParts: ec.PrunedStagedParts,
		Reconstructs:      ec.Reconstructs,
		ReconstructErrors: ec.ReconstructErrors,
	}
}

func mapTenantEfficiency(t storage.TenantEfficiency) adminapi.TenantEfficiency {
	te := adminapi.TenantEfficiency{
		Tenant:  string(t.Tenant),
		Signals: make([]adminapi.SignalEfficiency, 0, len(t.Signals)),
	}
	for _, s := range t.Signals {
		se := adminapi.SignalEfficiency{
			Signal:        mapSignal(s.Signal),
			Series:        s.Series,
			Parts:         int64(s.Parts),
			Points:        s.Points,
			StoredBytes:   s.StoredBytes,
			BytesPerPoint: s.BytesPerPoint,
		}
		if s.LogicalBytes > 0 {
			se.LogicalBytes = adminapi.NewOptInt64(s.LogicalBytes)
		}
		if s.CompressionRatio > 0 {
			se.CompressionRatio = adminapi.NewOptFloat64(s.CompressionRatio)
		}
		te.Signals = append(te.Signals, se)
	}
	return te
}

func mapParts(parts []storage.PartDetail) []adminapi.PartEfficiency {
	out := make([]adminapi.PartEfficiency, 0, len(parts))
	for _, p := range parts {
		out = append(out, adminapi.PartEfficiency{
			ID:         p.ID,
			Bytes:      p.Bytes,
			Rows:       p.Rows,
			Series:     int64(p.Series),
			Columns:    mapPartColumns(p.Columns),
			OtherBytes: mapOtherBytes(p.OtherBytes),
		})
	}
	return out
}

func mapPartColumns(columns []storage.ColumnInfo) []adminapi.PartColumn {
	if len(columns) == 0 {
		return nil
	}
	out := make([]adminapi.PartColumn, 0, len(columns))
	for _, c := range columns {
		pc := adminapi.PartColumn{
			Name:     c.Name,
			Kind:     c.Kind,
			Codec:    c.Codec,
			Compress: c.Compress,
			Bytes:    c.Bytes,
		}
		if c.Level != 0 {
			pc.Level = adminapi.NewOptInt(c.Level)
		}
		out = append(out, pc)
	}
	return out
}

func mapOtherBytes(other map[string]int64) adminapi.OptPartEfficiencyOtherBytes {
	if len(other) == 0 {
		return adminapi.OptPartEfficiencyOtherBytes{}
	}
	return adminapi.NewOptPartEfficiencyOtherBytes(other)
}

// engineSignal is the inverse of [mapSignal].
func engineSignal(s adminapi.Signal) (signal.Signal, error) {
	switch s {
	case adminapi.SignalMetrics:
		return signal.Metric, nil
	case adminapi.SignalLogs:
		return signal.Log, nil
	case adminapi.SignalTraces:
		return signal.Trace, nil
	case adminapi.SignalProfiles:
		return signal.Profile, nil
	case adminapi.SignalExemplars:
		return signal.Exemplar, nil
	default:
		return 0, errors.Errorf("unknown signal %q", s)
	}
}

// mapSignal maps a storage signal (singular names) onto the admin API signal enum (plural names).
func mapSignal(s signal.Signal) adminapi.Signal {
	switch s {
	case signal.Metric:
		return adminapi.SignalMetrics
	case signal.Log:
		return adminapi.SignalLogs
	case signal.Trace:
		return adminapi.SignalTraces
	case signal.Profile:
		return adminapi.SignalProfiles
	case signal.Exemplar:
		return adminapi.SignalExemplars
	default:
		return adminapi.Signal(s.String())
	}
}
