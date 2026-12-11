package storagebackend

import (
	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/oteldb/storage/otlp/pdatavalue"
	"github.com/oteldb/storage/signal"
	siglog "github.com/oteldb/storage/signal/log"

	"github.com/oteldb/oteldb/internal/logql"
	"github.com/oteldb/oteldb/internal/logql/logqlengine/logqlabels"
	"github.com/oteldb/oteldb/internal/logstorage"
	"github.com/oteldb/oteldb/internal/otelstorage"
)

// logLabelProjection contains the normalized labels needed by the consumer and the selector.
// Nil preserves the original label set.
type logLabelProjection map[logql.Label]struct{}

func (n *logStreamNode) logLabelProjection(names []logql.Label) logLabelProjection {
	if names == nil {
		return nil
	}
	p := make(logLabelProjection, len(names)+len(n.selector))
	for _, name := range names {
		p[name] = struct{}{}
	}
	for _, matcher := range n.selector {
		p[matcher.Label] = struct{}{}
	}
	return p
}

func (p logLabelProjection) readColumns(body bool) []string {
	// In the existing format all per-record attributes share one physical column.
	columns := []string{siglog.ColAttrs}
	if body {
		columns = append(columns, siglog.ColBody)
	}
	if p == nil || p.has(logstorage.LabelSeverity) || p.has(logstorage.LabelDetectedLevel) {
		columns = append(columns, siglog.ColSeverity, siglog.ColSeverityText)
	}
	if p == nil || p.has(logstorage.LabelTraceID) {
		columns = append(columns, siglog.ColTraceID)
	}
	if p == nil || p.has(logstorage.LabelSpanID) {
		columns = append(columns, siglog.ColSpanID)
	}
	return columns
}

func (p logLabelProjection) has(name logql.Label) bool {
	_, ok := p[name]
	return ok
}

func (p logLabelProjection) streamAttrs(attrs signal.Attributes) otelstorage.Attrs {
	if p == nil {
		return otelAttrs(attrs)
	}
	if len(attrs) == 0 {
		return otelstorage.Attrs{}
	}
	m := pcommon.NewMap()
	p.fillAttrs(m, attrs)
	return otelstorage.Attrs(m)
}

func (p logLabelProjection) fillAttrs(m pcommon.Map, attrs signal.Attributes) {
	if p == nil {
		fillOtelAttrs(m, attrs)
		return
	}
	var scratch [64]byte
	for _, kv := range attrs {
		normalized := otelstorage.AppendKeyToLabel(scratch[:0], string(kv.Key))
		if _, ok := p[logql.Label(normalized)]; ok {
			pdatavalue.Put(m.PutEmpty(string(kv.Key)), kv.Value)
		}
	}
}

func (p logLabelProjection) coveredByStream(scope, resource otelstorage.Attrs) bool {
	stream := logqlabels.NewLabelSet()
	stream.SetAttrs(scope, resource)
	for label := range p {
		if _, ok := stream.Get(label); !ok {
			return false
		}
	}
	return true
}
