package ingest

import (
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/signal/log"
)

func encodeOTLPLogs(batch log.Logs) plog.Logs {
	out := plog.NewLogs()
	for i := range batch.Resources {
		resource := &batch.Resources[i]
		rl := out.ResourceLogs().AppendEmpty()
		rl.SetSchemaUrl(string(resource.Resource.SchemaURL))
		putAttributes(rl.Resource().Attributes(), resource.Resource.Attributes)
		for j := range resource.Scopes {
			scope := &resource.Scopes[j]
			sl := rl.ScopeLogs().AppendEmpty()
			sl.SetSchemaUrl(string(scope.Scope.SchemaURL))
			sl.Scope().SetName(string(scope.Scope.Name))
			sl.Scope().SetVersion(string(scope.Scope.Version))
			putAttributes(sl.Scope().Attributes(), scope.Scope.Attributes)
			records := sl.LogRecords()
			records.EnsureCapacity(len(scope.Records))
			for k := range scope.Records {
				src := &scope.Records[k]
				dst := records.AppendEmpty()
				dst.SetTimestamp(pcommon.Timestamp(src.Timestamp))
				dst.SetObservedTimestamp(pcommon.Timestamp(src.ObservedTimestamp))
				dst.Body().SetStr(string(src.Body))
				dst.SetSeverityNumber(plog.SeverityNumber(src.SeverityNumber))
				dst.SetSeverityText(string(src.SeverityText))
				dst.SetFlags(plog.LogRecordFlags(src.Flags))
				dst.SetDroppedAttributesCount(src.Dropped)
				if len(src.TraceID) == 16 {
					dst.SetTraceID(pcommon.TraceID(src.TraceID))
				}
				if len(src.SpanID) == 8 {
					dst.SetSpanID(pcommon.SpanID(src.SpanID))
				}
				putAttributes(dst.Attributes(), src.Attributes)
			}
		}
	}
	return out
}

func putAttributes(dst pcommon.Map, attributes signal.Attributes) {
	dst.EnsureCapacity(len(attributes))
	for _, kv := range attributes {
		putValue(dst.PutEmpty(string(kv.Key)), kv.Value)
	}
}

func putValue(dst pcommon.Value, src signal.Value) {
	switch src.Kind() {
	case signal.KindStr:
		dst.SetStr(string(src.Str()))
	case signal.KindBool:
		dst.SetBool(src.Bool())
	case signal.KindInt:
		dst.SetInt(src.Int())
	case signal.KindDouble:
		dst.SetDouble(src.Double())
	case signal.KindBytes:
		dst.SetEmptyBytes().FromRaw(src.Bytes())
	case signal.KindSlice:
		values := src.Slice()
		slice := dst.SetEmptySlice()
		slice.EnsureCapacity(len(values))
		for _, value := range values {
			putValue(slice.AppendEmpty(), value)
		}
	case signal.KindMap:
		putAttributes(dst.SetEmptyMap(), src.Map())
	}
}
