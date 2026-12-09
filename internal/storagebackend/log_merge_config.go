package storagebackend

import (
	"math"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage"
	"github.com/oteldb/storage/recordengine"
	"github.com/oteldb/storage/signal"

	"github.com/oteldb/oteldb/internal/xbytes"
)

// LogMergeConfig tunes horizontal log compaction. An omitted tier uses the storage defaults.
type LogMergeConfig struct {
	// Tenant scopes this layout to one tenant. Empty applies it to every tenant.
	Tenant signal.TenantID `json:"tenant,omitempty" yaml:"tenant,omitempty"`
	// Small applies to runs with up to 64 MiB of stored columns. Large applies to larger runs.
	Small LogMergeTierConfig `json:"small,omitzero" yaml:"small,omitempty"`
	Large LogMergeTierConfig `json:"large,omitzero" yaml:"large,omitempty"`
}

// LogMergeTierConfig configures the physical output of a horizontal log merge.
type LogMergeTierConfig struct {
	OutputBytes            xbytes.Bytes `json:"output_bytes,omitempty" yaml:"output_bytes,omitempty"`
	BodyChunkBytes         xbytes.Bytes `json:"body_chunk_bytes,omitempty" yaml:"body_chunk_bytes,omitempty"`
	BodyBloom              string       `json:"body_bloom,omitempty" yaml:"body_bloom,omitempty"`
	BloomBudgetPercent     int          `json:"bloom_budget_percent,omitempty" yaml:"bloom_budget_percent,omitempty"`
	BloomFalsePositiveRate float64      `json:"bloom_false_positive_rate,omitempty" yaml:"bloom_false_positive_rate,omitempty"`
}

func (cfg LogMergeConfig) option() (storage.Option, error) {
	small, err := cfg.Small.tier()
	if err != nil {
		return nil, errors.Wrap(err, "small")
	}
	large, err := cfg.Large.tier()
	if err != nil {
		return nil, errors.Wrap(err, "large")
	}
	return func(o *storage.Options) {
		o.LogMergeTenant = cfg.Tenant
		o.LogMerge = recordengine.LogMergeConfig{Small: small, Large: large}
	}, nil
}

func (cfg LogMergeTierConfig) tier() (recordengine.LogMergeTier, error) {
	if cfg.OutputBytes < 0 {
		return recordengine.LogMergeTier{}, errors.New("output_bytes must not be negative")
	}
	if cfg.BodyChunkBytes < 0 || cfg.BodyChunkBytes > math.MaxInt {
		return recordengine.LogMergeTier{}, errors.New("body_chunk_bytes must fit a non-negative int")
	}
	if cfg.BloomBudgetPercent < 0 || cfg.BloomBudgetPercent > 100 {
		return recordengine.LogMergeTier{}, errors.New("bloom_budget_percent must be in [0, 100]")
	}
	if rate := cfg.BloomFalsePositiveRate; rate != 0 && !(rate > 0 && rate < 1) {
		return recordengine.LogMergeTier{}, errors.New("bloom_false_positive_rate must be zero or between 0 and 1")
	}

	var mode recordengine.BodyBloomMode
	switch cfg.BodyBloom {
	case "", "legacy":
		mode = recordengine.BodyBloomLegacy
	case "part_only":
		mode = recordengine.BodyBloomPartOnly
	case "paged":
		mode = recordengine.BodyBloomPaged
	default:
		return recordengine.LogMergeTier{}, errors.Errorf("body_bloom: expected legacy, part_only, or paged, got %q", cfg.BodyBloom)
	}
	return recordengine.LogMergeTier{
		OutputBytes:            int64(cfg.OutputBytes),
		BodyChunkBytes:         int(cfg.BodyChunkBytes),
		BodyBloom:              mode,
		BloomBudgetPercent:     cfg.BloomBudgetPercent,
		BloomFalsePositiveRate: cfg.BloomFalsePositiveRate,
	}, nil
}
