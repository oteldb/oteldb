package traceql

import (
	"testing"

	"github.com/stretchr/testify/require"
)

var rootComparisonTests = []struct {
	name, query, canonical string
}{
	{"drilldown conjunction", `{nestedSetParent < 0 && true}`, `{span:parentID = nil && true}`},
	{"reversed", `{0 > nestedSetParent}`, `{span:parentID = nil}`},
	{"sentinel", `{nestedSetParent = -1}`, `{span:parentID = nil}`},
	{"unary sentinel", `{nestedSetParent = - 1}`, `{span:parentID = nil}`},
	{"inclusive sentinel", `{nestedSetParent <= -1}`, `{span:parentID = nil}`},
	{"non-root", `{nestedSetParent >= 0}`, `{span:parentID != nil}`},
	{"non-root sentinel", `{nestedSetParent != -1}`, `{span:parentID != nil}`},
	{"parent index comparison", `{nestedSetParent > 0}`, `{nestedSetParent > 0}`},
	{"ordinary span attribute", `{.nestedSetParent < 0}`, `{.nestedSetParent < 0}`},
}

func TestNestedSetParentRootComparisons(t *testing.T) {
	t.Parallel()
	for _, tt := range rootComparisonTests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Parse(tt.query)
			require.NoError(t, err)
			want, err := Parse(tt.canonical)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

func TestNestedSetParentAutocomplete(t *testing.T) {
	t.Parallel()
	for _, query := range []string{`{nestedSetParent < 0}`, `{nestedSetParent = -1 && resource.service.name = }`} {
		t.Run(query, func(t *testing.T) {
			got := ParseAutocomplete(query)
			require.Equal(t, []SpanMatcher{{Attribute: Attribute{Prop: ParentID}, Op: OpEq, Static: Static{Type: TypeNil}}}, got.Matchers)
		})
	}
}
