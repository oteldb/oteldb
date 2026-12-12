package traceqlengine

import (
	"fmt"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/oteldb/oteldb/internal/otelstorage"
	"github.com/oteldb/oteldb/internal/traceql"
	"github.com/oteldb/oteldb/internal/tracestorage"
)

type spanIDs struct {
	id     uint64
	parent uint64
}

var testTraceID = uuid.MustParse(`af622963-b3f5-4efd-9f08-ea539f9fd70d`)

func generateSpans(ids []spanIDs, group string) []tracestorage.Span {
	result := make([]tracestorage.Span, 0, len(ids))

	attrs := pcommon.NewMap()
	attrs.PutStr("group", group)

	resAttrs := pcommon.NewMap()
	resAttrs.PutStr("service.name", "test.service")

	for _, span := range ids {
		result = append(result, tracestorage.Span{
			TraceID:       otelstorage.TraceID(testTraceID),
			SpanID:        otelstorage.SpanIDFromUint64(span.id),
			ParentSpanID:  otelstorage.SpanIDFromUint64(span.parent),
			Name:          fmt.Sprintf("Span #%d", span.id),
			Attrs:         otelstorage.Attrs(attrs),
			ResourceAttrs: otelstorage.Attrs(resAttrs),
			Start:         1700000001_000000000,
			End:           1700000003_000000000,
		})
	}
	return result
}

func TestBuildSpansetOpEmptySide(t *testing.T) {
	// A structural operator must return an empty result, rather than panic or
	// error, when either side matches nothing.
	ops := []traceql.SpansetOp{
		traceql.SpansetOpChild,
		traceql.SpansetOpSibling,
		traceql.SpansetOpDescendant,
		traceql.SpansetOpUnionDescendant,
		traceql.SpansetOpAnd,
		traceql.SpansetOpUnion,
	}
	nonEmpty := []Spanset{{Spans: generateSpans([]spanIDs{{id: 1}, {id: 2, parent: 1}}, "set")}}

	tests := []struct {
		name string
		a, b []Spanset
	}{
		{"BothEmpty", nil, nil},
		{"LeftEmpty", nil, nonEmpty},
		{"RightEmpty", nonEmpty, nil},
	}
	for _, op := range ops {
		t.Run(op.String(), func(t *testing.T) {
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					fn, err := buildSpansetOp(op)
					require.NoError(t, err)

					result, err := fn(Spanset{}, tt.a, tt.b)
					require.NoError(t, err)
					if op == traceql.SpansetOpUnion && (len(tt.a) > 0 || len(tt.b) > 0) {
						// Union keeps whatever the non-empty side has.
						require.NotEmpty(t, result)
						return
					}
					require.Empty(t, result)
				})
			}
		})
	}
}

func TestBuildSpansetOpMultipleSpansets(t *testing.T) {
	// Structural operators can't join multiple spansets at once.
	ops := []traceql.SpansetOp{
		traceql.SpansetOpChild,
		traceql.SpansetOpSibling,
		traceql.SpansetOpDescendant,
		traceql.SpansetOpUnionDescendant,
	}
	one := []Spanset{{Spans: generateSpans([]spanIDs{{id: 1}}, "set")}}
	two := append(slices.Clone(one), Spanset{Spans: generateSpans([]spanIDs{{id: 2}}, "set")})

	for _, op := range ops {
		t.Run(op.String(), func(t *testing.T) {
			fn, err := buildSpansetOp(op)
			require.NoError(t, err)

			for _, tt := range []struct {
				name string
				a, b []Spanset
			}{
				{"Left", two, one},
				{"Right", one, two},
				{"Both", two, two},
			} {
				t.Run(tt.name, func(t *testing.T) {
					_, err := fn(Spanset{}, tt.a, tt.b)
					require.Error(t, err)
				})
			}
		})
	}
}

func TestChildSpans(t *testing.T) {
	tests := []struct {
		left, right []spanIDs
		wantResult  []uint64
	}{
		{
			nil,
			nil,
			nil,
		},
		{
			[]spanIDs{
				{id: 1},
				{id: 2},
				{id: 3},
			},
			[]spanIDs{
				{id: 1},
				{id: 4, parent: 2},
				{id: 5, parent: 3},
				{id: 6, parent: 4},
				{id: 7, parent: 3},
			},
			[]uint64{
				4, 5, 7,
			},
		},
		{
			[]spanIDs{
				{id: 1},
				{id: 2},
				{id: 3},
			},
			[]spanIDs{
				{id: 4, parent: 11},
				{id: 5, parent: 12},
				{id: 6, parent: 13},
			},
			nil,
		},
	}
	for i, tt := range tests {
		t.Run(fmt.Sprintf("Test%d", i+1), func(t *testing.T) {
			result := childSpans(
				Spanset{
					Spans: generateSpans(tt.left, "left"),
				},
				Spanset{
					Spans: generateSpans(tt.right, "right"),
				},
			)

			var got []uint64
			for _, span := range result {
				got = append(got, span.SpanID.AsUint64())
			}
			slices.Sort(got)
			require.Equal(t, tt.wantResult, got)
		})
	}
}

func TestDescendantSpans(t *testing.T) {
	tests := []struct {
		left, right []spanIDs
		wantResult  []uint64
	}{
		{
			nil,
			nil,
			nil,
		},
		// Transitive: grandchildren count too. 6's parent (4) is not in left, but 4
		// descends from 2, so 6 is a descendant of 2 — unlike `>` (childSpans), which
		// would omit 6.
		{
			[]spanIDs{
				{id: 1},
				{id: 2},
				{id: 3},
			},
			[]spanIDs{
				{id: 1},
				{id: 4, parent: 2},
				{id: 5, parent: 3},
				{id: 6, parent: 4},
				{id: 7, parent: 3},
			},
			[]uint64{
				4, 5, 6, 7,
			},
		},
		// A deep chain whose intermediate spans live only in right: every link descends
		// from the single left ancestor.
		{
			[]spanIDs{
				{id: 1},
			},
			[]spanIDs{
				{id: 2, parent: 1},
				{id: 3, parent: 2},
				{id: 4, parent: 3},
			},
			[]uint64{
				2, 3, 4,
			},
		},
		// No span descends from any left span.
		{
			[]spanIDs{
				{id: 1},
				{id: 2},
				{id: 3},
			},
			[]spanIDs{
				{id: 4, parent: 11},
				{id: 5, parent: 12},
				{id: 6, parent: 13},
			},
			nil,
		},
	}
	for i, tt := range tests {
		t.Run(fmt.Sprintf("Test%d", i+1), func(t *testing.T) {
			left := generateSpans(tt.left, "left")
			right := generateSpans(tt.right, "right")
			tree := spanTree{spans: append(slices.Clone(left), right...)}
			result := tree.descendantSpans(left, right, false)

			var got []uint64
			for _, span := range result {
				got = append(got, span.SpanID.AsUint64())
			}
			slices.Sort(got)
			require.Equal(t, tt.wantResult, got)
		})
	}
}

func TestDescendantSpansThroughUnselectedSpans(t *testing.T) {
	t.Parallel()
	all := generateSpans([]spanIDs{
		{id: 1},
		{id: 2, parent: 1},
		{id: 3, parent: 2},
		{id: 4, parent: 3},
		{id: 5},
		{id: 6, parent: 5},
		{id: 7, parent: 8},
		{id: 8, parent: 7},
	}, "trace")
	tree := spanTree{spans: all}
	left := []tracestorage.Span{all[0], all[2], all[4], all[6]}
	right := []tracestorage.Span{all[2], all[3], all[4], all[7]}
	// Two ancestors participate, and the span matched by both sides appears once.
	require.ElementsMatch(t, []tracestorage.Span{all[2], all[3]}, tree.descendantSpans(left, right, false))
	require.ElementsMatch(t, []tracestorage.Span{all[0], all[2], all[3]}, tree.descendantSpans(left, right, true))
}

func TestSiblingSpans(t *testing.T) {
	tests := []struct {
		left, right []spanIDs
		wantResult  []uint64
	}{
		{
			nil,
			nil,
			nil,
		},
		{
			[]spanIDs{
				{id: 1, parent: 11},
				{id: 2, parent: 12},
				{id: 3, parent: 13},
				{id: 10},
			},
			[]spanIDs{
				{id: 4, parent: 11},
				{id: 5, parent: 12},
				{id: 6, parent: 13},
				{id: 7, parent: 14},
				{id: 8, parent: 11},
				{id: 9}, // matches id = 10, since they both have no parent.
			},
			[]uint64{
				4, 5, 6, 8, 9,
			},
		},
		// Have no common parents.
		{
			[]spanIDs{
				{id: 1, parent: 11},
				{id: 2, parent: 12},
				{id: 3, parent: 13},
			},
			[]spanIDs{
				{id: 4, parent: 21},
				{id: 5, parent: 22},
				{id: 6, parent: 23},
			},
			nil,
		},
		// Parent spans are not sibling spans.
		{
			[]spanIDs{
				{id: 1, parent: 11},
				{id: 2, parent: 12},
				{id: 3, parent: 13},
			},
			[]spanIDs{
				{id: 4, parent: 1},
				{id: 5, parent: 2},
				{id: 6, parent: 3},
			},
			nil,
		},
		// Do not match root span and non-root span.
		{
			[]spanIDs{
				{id: 1},
			},
			[]spanIDs{
				{id: 2, parent: 11},
			},
			nil,
		},
		// Duplcate spans.
		{
			[]spanIDs{
				{id: 1, parent: 11},
				{id: 2, parent: 12},
				{id: 3, parent: 13},
			},
			[]spanIDs{
				{id: 2, parent: 12},
				{id: 4, parent: 13},
				{id: 2, parent: 12},
				{id: 5, parent: 14},
			},
			[]uint64{2, 4},
		},
	}
	for i, tt := range tests {
		t.Run(fmt.Sprintf("Test%d", i+1), func(t *testing.T) {
			result := siblingSpans(
				Spanset{
					Spans: generateSpans(tt.left, "left"),
				},
				Spanset{
					Spans: generateSpans(tt.right, "right"),
				},
			)

			var got []uint64
			for _, span := range result {
				got = append(got, span.SpanID.AsUint64())
			}
			slices.Sort(got)
			require.Equal(t, tt.wantResult, got)
		})
	}
}

func TestBuildSpansetOpUnsupported(t *testing.T) {
	// Parsed by the frontend, but the engine has no implementation yet.
	ops := []traceql.SpansetOp{
		traceql.SpansetOpParent,
		traceql.SpansetOpAncestor,
		traceql.SpansetOpNotChild,
		traceql.SpansetOpNotParent,
		traceql.SpansetOpNotDescendant,
		traceql.SpansetOpNotAncestor,
		traceql.SpansetOpNotSibling,
		traceql.SpansetOpUnionChild,
		traceql.SpansetOpUnionParent,
		traceql.SpansetOpUnionAncestor,
		traceql.SpansetOpUnionSibling,
	}
	for _, op := range ops {
		t.Run(op.String(), func(t *testing.T) {
			fn, err := buildSpansetOp(op)
			require.ErrorContains(t, err, "not supported yet")
			require.Nil(t, fn)
		})
	}
}
