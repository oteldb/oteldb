package logqlengine

import (
	"bytes"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/oteldb/oteldb/internal/logql"
	"github.com/oteldb/oteldb/internal/logql/logqlengine/jsonexpr"
)

func (e *JSONExtractor) ProcessColumns(b *pipelineColumns) {
	for _, row := range b.selection {
		b.decoder.ResetBytes(b.line(row))
		var err error
		if !e.paths.IsEmpty() {
			err = jsonexpr.Extract(&b.decoder, e.paths, func(name logql.Label, value string) {
				b.set(row, name, value)
			})
		} else {
			err = extractSelected(&b.decoder, e.labels, func(name logql.Label, value pcommon.Value) {
				b.set(row, name, value.AsString())
			})
		}
		if err != nil {
			b.setParseError(row, err)
		}
	}
	b.decoder.ResetBytes(nil)
}

func (lf *LabelMatcher) ProcessColumns(b *pipelineColumns) {
	b.keep(func(row int) bool {
		value, _ := b.label(row, lf.name)
		return lf.matcher.Match(value)
	})
}

func (lf *LineFilter) ProcessColumns(b *pipelineColumns) {
	b.keep(func(row int) bool {
		return matchLineBytes(lf.matcher, b.line(row))
	})
}

func (lf *OrLineFilter) ProcessColumns(b *pipelineColumns) {
	b.keep(func(row int) bool {
		line := b.line(row)
		for _, matcher := range lf.matchers {
			if matchLineBytes(matcher, line) {
				return !lf.negate
			}
		}
		return lf.negate
	})
}

func matchLineBytes(m StringMatcher, line []byte) bool {
	switch m := m.(type) {
	case ContainsMatcher:
		return bytes.Contains(line, []byte(m.Value))
	case NotMatcher[string, ContainsMatcher]:
		return !bytes.Contains(line, []byte(m.Next.Value))
	case RegexpMatcher:
		return m.Re.Match(line)
	case NotMatcher[string, RegexpMatcher]:
		return !m.Next.Re.Match(line)
	default:
		return m.Match(string(line))
	}
}
