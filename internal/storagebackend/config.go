package storagebackend

import (
	"time"

	"github.com/go-faster/errors"
	"github.com/go-faster/yaml"
	"github.com/oteldb/storage"
	"github.com/oteldb/storage/signal"

	"github.com/oteldb/oteldb/internal/xbytes"
)

// Config configures the embedded storage engine (used when
// a signal is served by the embedded engine).
type Config struct {
	// RejectOutOfRetention rejects expired writes through admission. False preserves backfill.
	RejectOutOfRetention bool `json:"reject_out_of_retention" yaml:"reject_out_of_retention"`
	// Backend is the engine backend: "memory" (default, ephemeral), "file", or "s3".
	Backend string `json:"backend" yaml:"backend"`
	// Dir is the base data directory for the file backend: parts live in <dir>/parts and the
	// write-ahead log in <dir>/wal. A directory from before the parts subdirectory is refused at
	// open; migrate it by stopping the node, creating <dir>/parts and moving every top-level entry
	// except wal into it.
	Dir string `json:"dir" yaml:"dir"`
	// WALDir overrides where the write-ahead log lives. Empty ⇒ <dir>/wal for the file backend, and
	// no WAL for the stateless "s3" backend (recent, unflushed writes are then lost on an unclean
	// restart). It must not overlap the parts directory. Keep it on the same volume as the parts: the
	// WAL holds what the parts do not yet, so the two are only consistent when kept, snapshotted and
	// restored together.
	WALDir string `json:"wal_dir" yaml:"wal_dir"`
	// WALSync selects "none" (default), "always", "interval", or "off".
	// With "off", a crash can lose accepted writes that have yet to reach durable parts.
	WALSync string `json:"wal_sync" yaml:"wal_sync"`
	// S3 configures the "s3" object-store backend. Required (with a non-empty Bucket) when Backend is
	// "s3"; ignored otherwise.
	S3 *S3Config `json:"s3" yaml:"s3"`
	// FlushInterval sets the periodic flush and maintenance cadence on durable backends.
	// A positive duration overrides the default of one minute.
	FlushInterval time.Duration `json:"flush_interval" yaml:"flush_interval"`
	// FlushThresholdBytes triggers a flush when buffered samples reach this size.
	// Zero uses the engine default. Ignored for the ephemeral memory backend.
	FlushThresholdBytes xbytes.Bytes `json:"flush_threshold_bytes" yaml:"flush_threshold_bytes"`
	// LogQueryParallelism enables concurrent materialization of LogQL query results across up to
	// this many workers. Zero or one (default) keeps the sequential path. Opt-in.
	LogQueryParallelism int `json:"log_query_parallelism" yaml:"log_query_parallelism"`
	// ReadCacheBytes sizes the in-memory LRU object cache over the backend (the object-store read
	// cache for the cold tier). The storage library keeps this opt-in; oteldb flips the polarity and
	// enables it by default, sized from available RAM. Set to 0 to disable. No effect for the
	// ephemeral memory backend.
	ReadCacheBytes *xbytes.Bytes `json:"read_cache_bytes" yaml:"read_cache_bytes"`
	// DecodeCacheBytes sizes the per-tenant LRU cache of decoded column blocks and parsed directories.
	// Unset uses one eighth of the detected memory budget with a 64 MiB floor. Set to 0 to disable.
	DecodeCacheBytes *xbytes.Bytes `json:"decode_cache_bytes" yaml:"decode_cache_bytes"`
	// RecordDecodeCacheBytes bounds the shared record query decode cache. Zero disables it.
	RecordDecodeCacheBytes *xbytes.Bytes `json:"record_decode_cache_bytes" yaml:"record_decode_cache_bytes"`
	// NativeQueryCacheBytes bounds completed native metric results. Unset uses 64 MiB; zero disables.
	NativeQueryCacheBytes *xbytes.Bytes `json:"native_query_cache_bytes" yaml:"native_query_cache_bytes"`
	// NativeQuerySharing deduplicates overlapping native metric reads. Unset enables it.
	NativeQuerySharing *bool `json:"native_query_sharing" yaml:"native_query_sharing"`
	// DecodeMemoryBytes caps the total in-flight decoded column bytes across concurrent metric
	// queries (decode admission control, shared across tenants): a query reserves its estimated
	// decode footprint before reading parts and blocks while the budget is exhausted, so query
	// concurrency cannot drive the live heap past the process memory limit. Enabled by default,
	// fitted to the detected memory limit minus the caches and headroom; set to 0 to disable.
	DecodeMemoryBytes *xbytes.Bytes `json:"decode_memory_bytes" yaml:"decode_memory_bytes"`
	// MaxQueryBytes caps what a single query may hold before it is refused. It is the bound
	// DecodeMemoryBytes leaves open: that budget queues concurrent metric queries behind a shared
	// ceiling but admits an over-budget query alone rather than refusing it, and the record engines
	// (logs, traces, profiles) were not covered by it at all — so one unselective read had nothing
	// between it and the process memory. Unset ⇒ the library default (a share of the detected
	// process budget); 0 ⇒ unbounded, restoring the pre-0.43.0 behavior.
	//
	// It covers record fetches. The enumeration reads (tag values, series and key lookups) are not
	// admitted, because a distinct set's size is not predictable from part metadata.
	MaxQueryBytes *xbytes.Bytes `json:"max_query_bytes" yaml:"max_query_bytes"`
	// MergeMemoryBytes caps the memory all concurrent merges together may hold, and through that the
	// size a merged part reaches before it is sealed. It is the write-side counterpart of
	// DecodeMemoryBytes: on a backend that takes objects whole a merge holds its output part encoded
	// in RAM, so free space alone cannot bound it. Unset ⇒ the library default (a share of the Go
	// memory limit). The library also takes a negative as "unbounded", but a size cannot be written
	// negative, so that opt-out is not expressible here.
	//
	// Unlike the caches this is a pass-through: oteldb adds no default of its own, because the
	// library already derives one from the same memory limit oteldb would read.
	MergeMemoryBytes *xbytes.Bytes `json:"merge_memory_bytes" yaml:"merge_memory_bytes"`
	// MergeConcurrency limits background compaction across engines. Zero uses the storage default.
	MergeConcurrency int `json:"merge_concurrency" yaml:"merge_concurrency"`
	// MetricCompactionDuplicatePolicy controls raw duplicate precedence on standalone file stores.
	MetricCompactionDuplicatePolicy storage.MetricCompactionDuplicatePolicy `json:"metric_compaction_duplicate_policy" yaml:"metric_compaction_duplicate_policy"`
	// LogMerge tunes the output of horizontal log compaction.
	LogMerge LogMergeConfig `json:"log_merge,omitzero" yaml:"log_merge,omitempty"`
	// RecordVerticalMergeSignals selects log, trace, and exemplar compaction on file backends.
	// An omitted list enables traces and honors the legacy log switch. An empty list disables it.
	RecordVerticalMergeSignals []string `json:"record_vertical_merge_signals" yaml:"record_vertical_merge_signals"`
	// RecordVerticalMerge is the legacy log switch for an omitted signal list.
	RecordVerticalMerge bool `json:"record_vertical_merge" yaml:"record_vertical_merge"`
	// RemovedTraceMergeOptOut rejects the old key so an upgrade cannot silently re-enable trace compaction.
	RemovedTraceMergeOptOut removedTraceMergeOptOut `json:"disable_trace_vertical_merge,omitempty" yaml:"disable_trace_vertical_merge,omitempty"`
	// BuildMemoryBytes overrides total build admission without enlarging merge or flush jobs.
	BuildMemoryBytes *xbytes.Bytes `json:"build_memory_bytes" yaml:"build_memory_bytes"`
	// MetricFlushMemoryBytes overrides the metric flush workspace target.
	MetricFlushMemoryBytes *xbytes.Bytes `json:"metric_flush_memory_bytes" yaml:"metric_flush_memory_bytes"`
	// MetricPressureGenerations bounds frozen generations on standalone disk engines with overlapping
	// flushes. Zero defaults to two.
	MetricPressureGenerations int `json:"metric_pressure_generations" yaml:"metric_pressure_generations"`
	// MetricResidentHeadBytes sets a resident metric head target per engine.
	// Unset uses 128 MiB standalone or a share of the node's head budget in a cluster.
	MetricResidentHeadBytes *xbytes.Bytes `json:"metric_resident_head_bytes" yaml:"metric_resident_head_bytes"`
	// MetricHeadRotationBytes sets the active generation target independently of the resident limit.
	MetricHeadRotationBytes *xbytes.Bytes `json:"metric_head_rotation_bytes" yaml:"metric_head_rotation_bytes"`
	// MetricCompactSeriesReferences uses compact dictionary references while retaining canonical metric series IDs.
	MetricCompactSeriesReferences bool `json:"metric_compact_series_references" yaml:"metric_compact_series_references"`
	// RemovedMetric64BitSeriesIDs points older configs to the build tag.
	RemovedMetric64BitSeriesIDs removedMetric64BitSeriesIDs `json:"metric_64bit_series_ids,omitempty" yaml:"metric_64bit_series_ids,omitempty"`
	// MetricSeriesCacheBytes bounds historical ID/watermark cache memory per metric engine.
	// Unset budgets one twelfth of detected memory per tenant, divided across its configured
	// shards, up to 512 MiB per engine. Cache memory is allocated on demand.
	MetricSeriesCacheBytes *xbytes.Bytes `json:"metric_series_cache_bytes" yaml:"metric_series_cache_bytes"`
	// AggregateStats writes a per-series aggregate sidecar (count/sum/min/max) alongside each
	// metric part so range-covering aggregates — and the *_over_time pushdown — can be answered
	// without decoding. Enabled by default; set to false to disable.
	AggregateStats *bool `json:"aggregate_stats" yaml:"aggregate_stats"`
	// Policy is the fallback storage policy for tenants without an override.
	// Empty uses the library default (unlimited, lossless, no rollup).
	Policy *PolicyConfig `json:"policy" yaml:"policy"`
	// Tenants overrides whole policy blocks by normalized tenant ID. Unset blocks inherit Policy.
	Tenants map[string]*PolicyConfig `json:"tenants" yaml:"tenants"`
	// ReadOnly opens the engine for reading only: no WAL (so no recovery of an unflushed head, and
	// no checkpoint that discards segments), no maintenance loop (so no flush, merge or retention),
	// and no cluster membership. It is set by a tool, never by a config file, which is why it has no
	// serialized name: odbbackup opens the data directory this way so that reading a node's data
	// does not write to it.
	ReadOnly bool `json:"-" yaml:"-"`
	// Cluster, when set with a non-empty Etcd endpoint list, joins this node to a storage cluster:
	// nodes coordinate through etcd, form a rendezvous-hash ring, and replicate writes across each
	// other's local backends. Unset (or empty Etcd) ⇒ a single-node engine.
	Cluster *ClusterConfig `json:"cluster" yaml:"cluster"`
}

// ClusterConfig configures the embedded storage engine's distribution layer (the shared-
// nothing cluster: each node keeps its shards on its own local backend and replicates them to RF
// peers). It maps onto storage's cluster.Config.
type ClusterConfig struct {
	// Etcd is the etcd endpoint list used for membership coordination. Enables cluster mode.
	Etcd []string `json:"etcd" yaml:"etcd"`
	// ID is this node's stable ring identity. Empty ⇒ the OS hostname.
	ID string `json:"id" yaml:"id"`
	// Zone is this node's failure domain (replicas are spread across zones). Optional.
	Zone string `json:"zone" yaml:"zone"`
	// Addr is the host:port peers use to reach this node's replication server. Empty ⇒
	// "<ID or hostname>:<Port>".
	Addr string `json:"addr" yaml:"addr"`
	// Port is the replication-server port used when Addr is derived from the hostname. Zero ⇒ 7946.
	Port int `json:"port" yaml:"port"`
	// RF is the replication factor (replicas per write). Zero ⇒ the storage default (3).
	RF int `json:"rf" yaml:"rf"`
	// ShardsPerTenant splits each tenant's metric series across this many independently-placed
	// shards. Zero or one ⇒ a single shard per tenant.
	ShardsPerTenant int `json:"shards_per_tenant" yaml:"shards_per_tenant"`
	// Root is the etcd key prefix for this cluster's state. Empty ⇒ "/oteldb".
	Root string `json:"root" yaml:"root"`
	// PrivateBackend declares this node's backend private to it (a local disk, not a shared object
	// store), so peers cannot read the parts it flushes. The cluster then replicates flushed parts
	// node-to-node: replicas mirror their owner's objects over the parts endpoints instead of
	// loading them from a shared store, and an owner backfills from its peers before compacting.
	// False (the default) keeps the shared-store model. Not inferable from the backend type — an
	// S3 bucket shared by every node and a per-node local disk are both legal backends.
	PrivateBackend bool `json:"private_backend" yaml:"private_backend"`
}

// S3Config configures the embedded storage engine's "s3" backend: an S3-compatible object
// store as the durable, stateless tier (the read path is reconstructed from objects). It maps onto
// storage's backend/s3.
type S3Config struct {
	// Bucket is the S3 bucket holding the data. Required for the s3 backend.
	Bucket string `json:"bucket" yaml:"bucket"`
	// Prefix is an optional root key prefix (e.g. "oteldb/") so several datasets can share one
	// bucket. Empty ⇒ keys live at the bucket root.
	Prefix string `json:"prefix" yaml:"prefix"`
	// Region is the AWS region. Empty ⇒ resolved from the environment/credential chain.
	Region string `json:"region" yaml:"region"`
	// Endpoint overrides the S3 endpoint URL for S3-compatible stores (e.g. MinIO,
	// "http://minio:9000"). Empty ⇒ the AWS default endpoint for the region.
	Endpoint string `json:"endpoint" yaml:"endpoint"`
	// ForcePathStyle addresses objects as endpoint/bucket/key instead of the virtual-host style.
	// Required by most S3-compatible stores (MinIO, Ceph).
	ForcePathStyle bool `json:"force_path_style" yaml:"force_path_style"`
	// AccessKeyID and SecretAccessKey are static credentials. When both are empty, the default AWS
	// credential chain (environment, shared config, IAM role) is used instead.
	AccessKeyID     string `json:"access_key_id" yaml:"access_key_id"`
	SecretAccessKey string `json:"secret_access_key" yaml:"secret_access_key"`
	// SessionToken is an optional token for temporary static credentials.
	SessionToken string `json:"session_token" yaml:"session_token"`
	// Retry selects the resilience profile for an unreliable endpoint (per-attempt timeouts, bounded
	// retries, hedged GETs): "" or "none" (the AWS SDK's own retryer only), "default", or "lossy".
	Retry string `json:"retry" yaml:"retry"`
}

func walSyncMode(value string) (storage.WALSyncMode, bool) {
	switch value {
	case "", "none":
		return storage.WALSyncNone, true
	case "always":
		return storage.WALSyncAlways, true
	case "interval":
		return storage.WALSyncInterval, true
	case "off":
		return storage.WALNone, true
	default:
		return storage.WALSyncNone, false
	}
}

func parseRecordVerticalMergeSignals(names []string) ([]signal.Signal, error) {
	if names == nil {
		return nil, nil
	}
	signals := make([]signal.Signal, 0, len(names))
	for _, name := range names {
		sig, err := signal.ParseSignal(name)
		if err != nil {
			return nil, errors.Wrap(err, "record_vertical_merge_signals")
		}
		signals = append(signals, sig)
	}
	return signals, nil
}

type removedTraceMergeOptOut []byte

func removedTraceMergeOptOutError() error {
	return errors.New("disable_trace_vertical_merge was removed; set record_vertical_merge_signals explicitly to omit trace")
}

// UnmarshalYAML rejects the removed config key.
func (*removedTraceMergeOptOut) UnmarshalYAML(*yaml.Node) error {
	return removedTraceMergeOptOutError()
}

// UnmarshalJSON rejects the removed config key.
func (*removedTraceMergeOptOut) UnmarshalJSON([]byte) error { return removedTraceMergeOptOutError() }

type removedMetric64BitSeriesIDs []byte

func removedMetric64BitSeriesIDsError() error {
	return errors.New("metric_64bit_series_ids moved to the oteldb_metric_series_ids_64 build tag")
}

// UnmarshalYAML rejects the removed config key.
func (*removedMetric64BitSeriesIDs) UnmarshalYAML(*yaml.Node) error {
	return removedMetric64BitSeriesIDsError()
}

// UnmarshalJSON rejects the removed config key.
func (*removedMetric64BitSeriesIDs) UnmarshalJSON([]byte) error {
	return removedMetric64BitSeriesIDsError()
}

// validate reports a byte setting that arrived negative. Every one of these reads a negative as
// "off" — no cache, no admission control, no bound — so one would silently remove the bound it
// names, decode_memory_bytes most sharply: losing it removes the ceiling that keeps query
// concurrency from driving the heap past GOMEMLIMIT.
// Use the oteldb default even when built against a storage revision with an older default.
func (cfg *Config) flushInterval() time.Duration {
	if cfg.FlushInterval > 0 {
		return cfg.FlushInterval
	}
	return time.Minute
}

func (cfg *Config) validate() error {
	if _, ok := walSyncMode(cfg.WALSync); !ok {
		return errors.Errorf("wal_sync: expected none, always, interval, or off, got %q", cfg.WALSync)
	}
	if cfg.MergeConcurrency < 0 {
		return errors.New("merge_concurrency must not be negative")
	}
	if cfg.MetricCompactSeriesReferences && !cfg.ReadOnly && cfg.Backend != "file" && cfg.Backend != "s3" {
		return errors.New("metric_compact_series_references requires a durable file or S3 backend")
	}
	if signal.MetricSeriesIDBits == 64 && cfg.MetricCompactSeriesReferences && !cfg.ReadOnly {
		return errors.New("metric_compact_series_references is incompatible with the 64-bit metric ID build")
	}
	switch cfg.MetricCompactionDuplicatePolicy {
	case "", storage.MetricCompactionDuplicateAny, storage.MetricCompactionDuplicateLastWriteWins:
	default:
		return errors.Errorf("metric_compaction_duplicate_policy: expected any or last_write_wins, got %q", cfg.MetricCompactionDuplicatePolicy)
	}
	if cfg.MetricPressureGenerations < 0 || cfg.MetricPressureGenerations > 2 {
		return errors.New("metric_pressure_generations must be zero, one or two")
	}
	if err := checkBytes(
		optionalBytes("read_cache_bytes", cfg.ReadCacheBytes),
		optionalBytes("decode_cache_bytes", cfg.DecodeCacheBytes),
		optionalBytes("record_decode_cache_bytes", cfg.RecordDecodeCacheBytes),
		optionalBytes("native_query_cache_bytes", cfg.NativeQueryCacheBytes),
		optionalBytes("decode_memory_bytes", cfg.DecodeMemoryBytes),
		optionalBytes("max_query_bytes", cfg.MaxQueryBytes),
		optionalBytes("merge_memory_bytes", cfg.MergeMemoryBytes),
		optionalBytes("build_memory_bytes", cfg.BuildMemoryBytes),
		optionalBytes("metric_flush_memory_bytes", cfg.MetricFlushMemoryBytes),
		optionalBytes("metric_resident_head_bytes", cfg.MetricResidentHeadBytes),
		optionalBytes("metric_head_rotation_bytes", cfg.MetricHeadRotationBytes),
		optionalBytes("metric_series_cache_bytes", cfg.MetricSeriesCacheBytes),
	); err != nil {
		return err
	}
	if cfg.MetricResidentHeadBytes != nil && *cfg.MetricResidentHeadBytes == 0 {
		return errors.New("metric_resident_head_bytes: must be positive")
	}
	if cfg.MetricHeadRotationBytes != nil {
		resident := xbytes.Bytes(128 << 20)
		if cfg.MetricResidentHeadBytes != nil {
			resident = *cfg.MetricResidentHeadBytes
		}
		autoCluster := cfg.Cluster != nil && len(cfg.Cluster.Etcd) != 0 && !cfg.ReadOnly &&
			(cfg.Backend == "file" || cfg.Backend == "s3") && cfg.MetricResidentHeadBytes == nil
		if cfg.MetricPressureGenerations == 1 || *cfg.MetricHeadRotationBytes == 0 ||
			!autoCluster && *cfg.MetricHeadRotationBytes > resident/2 {
			return errors.New("metric_head_rotation_bytes requires two generations and a positive size at most half the resident limit")
		}
	}

	if cfg.MetricSeriesCacheBytes != nil && *cfg.MetricSeriesCacheBytes == 0 {
		return errors.New("metric_series_cache_bytes: must be positive")
	}
	return nil
}

// SetDefaults fills in the defaults for unset fields.
func (cfg *Config) SetDefaults() {
	if cfg.Backend == "" {
		cfg.Backend = "memory"
	}
}
