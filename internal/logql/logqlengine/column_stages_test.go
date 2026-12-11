package logqlengine

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/oteldb/oteldb/internal/logql"
	"github.com/oteldb/oteldb/internal/logql/logqlengine/logqlabels"
)

func TestColumnPipelineParity(t *testing.T) {
	t.Parallel()
	for _, query := range []string{
		`{} | json repo="repo.name"`,
		`{} |= "repo" | json repo="repo.name" | repo!="" | __error__=""`,
		`{} |~ "repo|invalid" | json repo="repo.name" | repo=~"^(parsed|stored)$"`,
		`{} | json repo="repo.name" | json repo="other" | __error_details__!=""`,
		`{} |= "repo" or "invalid" | json repo="repo.name"`,
	} {
		t.Run(query, func(t *testing.T) {
			checkColumnPipeline(t, query, []string{
				`{"repo":{"name":"parsed"}}`, `{}`, `{"repo":{"name":null}}`,
				`{"repo":{"name":""}}`, `{"repo":{"name":true}}`, `{"repo":`,
				`{"repo":{"name":"parsed"},"bad":`, `invalid`, `{"other":"second"}`,
				`{"repo":{"name":"first"},"other":"last"}`,
			})
		})
	}
}

func checkColumnPipeline(t *testing.T, query string, bodies []string) {
	t.Helper()
	stages, err := BuildPipeline(parsedStages(t, query)...)
	require.NoError(t, err)
	columns, ok := columnStages(stages)
	require.True(t, ok)

	times := make([]int64, len(bodies))
	buf := make([][]byte, len(bodies))
	for row, body := range bodies {
		buf[row] = []byte(body)
		times[row] = int64(row)
	}
	names := []logql.Label{"repo", logql.ErrorLabel, logql.ErrorDetailsLabel}
	stored := LogColumnLabels{Lookup: func(row int, name logql.Label) (string, bool) {
		switch {
		case row%2 == 0 && name == "repo":
			return "stored", true
		case row%3 == 2 && name == logql.ErrorLabel:
			return "", true
		case row%3 == 2 && name == logql.ErrorDetailsLabel:
			return "stored error details", true
		}
		return "", false
	}}
	var b pipelineColumns
	// Process the same input again with a shorter slice to exercise slot reuse.
	for _, end := range []int{len(bodies), len(bodies) / 2} {
		b.reset(buf, 0, end, stored, -1, int64(len(bodies)), times)
		for _, stage := range columns {
			stage.ProcessColumns(&b)
		}
		for row, body := range bodies[:end] {
			set := logqlabels.NewLabelSet()
			for _, name := range names {
				if value, ok := stored.Lookup(row, name); ok {
					set.Set(name, pcommon.NewValueStr(value))
				}
			}
			_, keep := stages.Process(0, body, set)
			require.Equal(t, keep, slices.Contains(b.selection, row), "row %d", row)
			if keep {
				for _, name := range names {
					want, wantPresent := set.GetString(name)
					got, present := b.label(row, name)
					require.Equal(t, wantPresent, present, "row %d label %s", row, name)
					require.Equal(t, want, got, "row %d label %s", row, name)
				}
			}
		}
	}
}

func FuzzColumnJSONParity(f *testing.F) {
	f.Add(`{"repo":{"name":null}}`, `{"repo":`)
	f.Add(`{"repo":{"name":"x"}}`, `{"repo":{"name":"\uD83C\uDF08"}}`)
	f.Add(`{"repo":{"name":{"x":"value"}}}`, `{"repo":{"name":[1,2]}}`)
	f.Fuzz(func(t *testing.T, first, second string) {
		if len(first)+len(second) > 1024 {
			t.Skip()
		}
		checkColumnPipeline(t, `{} | json repo="repo.name"`, []string{first, second})
	})
}
