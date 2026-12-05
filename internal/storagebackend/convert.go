package storagebackend

import (
	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/oteldb/storage/otlp/pdatavalue"
	"github.com/oteldb/storage/signal"

	"github.com/oteldb/oteldb/internal/otelstorage"
)

// otelAttrs projects storage [signal.Attributes] back into an [otelstorage.Attrs] (a
// pcommon.Map), the representation oteldb's query layer consumes. It is the inverse of the
// pdataconv ingest converter.
func otelAttrs(attrs signal.Attributes) otelstorage.Attrs {
	m := pcommon.NewMap()
	fillOtelAttrs(m, attrs)
	return otelstorage.Attrs(m)
}

// fillOtelAttrs writes storage [signal.Attributes] into an existing pcommon.Map. The caller owns the
// map, so it can be reused across rows (Clear between uses) to avoid a per-row map allocation.
func fillOtelAttrs(m pcommon.Map, attrs signal.Attributes) {
	for _, kv := range attrs {
		pdatavalue.Put(m.PutEmpty(string(kv.Key)), kv.Value)
	}
}

// labelValueString uses the same OTLP string rendering as the materialized label set.
func labelValueString(v signal.Value) string {
	return pdatavalue.String(v)
}

// otelTraceID converts a raw 16-byte trace id into an [otelstorage.TraceID]; a short or empty id
// yields the zero (empty) id.
func otelTraceID(b []byte) otelstorage.TraceID {
	var id otelstorage.TraceID
	if len(b) == len(id) {
		copy(id[:], b)
	}
	return id
}

// otelSpanID converts a raw 8-byte span id into an [otelstorage.SpanID]; a short or empty id
// yields the zero (empty) id.
func otelSpanID(b []byte) otelstorage.SpanID {
	var id otelstorage.SpanID
	if len(b) == len(id) {
		copy(id[:], b)
	}
	return id
}
