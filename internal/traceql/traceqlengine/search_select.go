package traceqlengine

import (
	"slices"

	"github.com/oteldb/oteldb/internal/tempoapi"
	"github.com/oteldb/oteldb/internal/traceql"
	"github.com/oteldb/oteldb/internal/tracestorage"
)

type searchField struct {
	attr traceql.Attribute
	name string
	eval Evaluater
}

func buildSearchSelect(selectOp *traceql.SelectOperation) ([]searchField, error) {
	fields := make([]searchField, 0, len(selectOp.Args))
	for _, arg := range selectOp.Args {
		attr, ok := arg.(*traceql.Attribute)
		if !ok {
			return nil, &UnsupportedError{Msg: "select() requires attribute arguments"}
		}
		f := searchField{attr: *attr, name: attr.String()}
		switch attr.Prop {
		case traceql.SpanName, traceql.SpanDuration, traceql.SpanID, traceql.TraceID,
			traceql.RootServiceName, traceql.RootSpanName, traceql.TraceDuration:
			// The search response already has dedicated fields for these values.
			continue
		case traceql.NestedSetLeft, traceql.NestedSetRight, traceql.NestedSetParent:
			// Resolved against the full trace during search result projection.
		default:
			if attr.Prop == traceql.SpanAttribute {
				f.name = attr.Name
			}
			var err error
			f.eval, err = buildEvaluater(attr)
			if err != nil {
				return nil, err
			}
		}
		fields = append(fields, f)
	}
	return fields, nil
}

func selectedSearchFields(expr traceql.Expr, dst []searchField) ([]searchField, error) {
	switch expr := expr.(type) {
	case *traceql.SpansetPipeline:
		for _, stage := range expr.Pipeline {
			op, ok := stage.(*traceql.SelectOperation)
			if !ok {
				continue
			}
			fields, err := buildSearchSelect(op)
			if err != nil {
				return nil, err
			}
			for _, field := range fields {
				if !slices.ContainsFunc(dst, func(f searchField) bool { return f.attr == field.attr }) {
					dst = append(dst, field)
				}
			}
		}
	case *traceql.BinaryExpr:
		dst, err := selectedSearchFields(expr.Left, dst)
		if err != nil {
			return nil, err
		}
		return selectedSearchFields(expr.Right, dst)
	}
	return dst, nil
}

func (f searchField) value(span tracestorage.Span, ctx EvaluateCtx) (value traceql.Static) {
	if f.eval != nil {
		return f.eval.Eval(span, ctx)
	}
	left, right, parent := ctx.Set.tree.bounds(span.SpanID)
	switch f.attr.Prop {
	case traceql.NestedSetLeft:
		value.SetInt(int64(left))
	case traceql.NestedSetRight:
		value.SetInt(int64(right))
	case traceql.NestedSetParent:
		value.SetInt(int64(parent))
	}
	return value
}

func projectSearchSpan(span tracestorage.Span, ctx EvaluateCtx, allowed map[string]struct{}, fields []searchField) tempoapi.TempoSpan {
	out := span.AsTempoSpanFiltered(allowed)
	for _, field := range fields {
		value, ok := tempoScalarValue(field.value(span, ctx))
		if !ok {
			continue
		}
		kv := tempoapi.KeyValue{Key: field.name, Value: value}
		if i := slices.IndexFunc(out.Attributes, func(a tempoapi.KeyValue) bool { return a.Key == kv.Key }); i >= 0 {
			out.Attributes[i] = kv
		} else {
			out.Attributes = append(out.Attributes, kv)
		}
	}
	return out
}
