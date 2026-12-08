package logqlengine

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/oteldb/oteldb/internal/logql"
	"github.com/oteldb/oteldb/internal/logql/logqlengine/logqlabels"
)

func TestJSONExtractor(t *testing.T) {
	tests := []struct {
		input         string
		labels        []logql.Label
		exprs         []logql.LabelExtractionExpr
		expectLabels  map[logql.Label]pcommon.Value
		wantFilterErr bool
	}{
		{`{}`, nil, nil, nil, false},
		{`{}`, []logql.Label{"foo"}, nil, nil, false},
		{`{"foo": null}`, nil, nil, nil, false},
		{`{"foo": null}`, []logql.Label{"foo"}, nil, nil, false},
		{`{"bar": 10}`, []logql.Label{"foo"}, nil, nil, false},
		{
			`{"foo": "extract", "bar": "not extract"}`,
			[]logql.Label{"foo"},
			nil,
			map[logql.Label]pcommon.Value{
				"foo": pcommon.NewValueStr("extract"),
			},
			false,
		},
		{
			`{
				"str":"str",
				"int":10,
				"double": 3.14,
				"skip": null,
				"bool": true,
				"array": [{"skip": true}],
				"object": {"sub.key": 1, "deep": {"value": "x"}, "empty": {}}
			}`,
			nil,
			nil,
			map[logql.Label]pcommon.Value{
				"str":               pcommon.NewValueStr("str"),
				"int":               pcommon.NewValueInt(10),
				"double":            pcommon.NewValueDouble(3.14),
				"bool":              pcommon.NewValueBool(true),
				"object_sub_key":    pcommon.NewValueInt(1),
				"object_deep_value": pcommon.NewValueStr("x"),
			},
			false,
		},
		{
			`{"foo": {"sub_foo": "extract"}, "bar": "extract_too"}`,
			[]logql.Label{"bar"},
			[]logql.LabelExtractionExpr{
				{Label: "foo", Expr: "foo.sub_foo"},
			},
			map[logql.Label]pcommon.Value{
				"foo": pcommon.NewValueStr("extract"),
				"bar": pcommon.NewValueStr("extract_too"),
			},
			false,
		},

		{
			`{"items":[{"name":"first"},{"name":"second"}]}`,
			nil,
			[]logql.LabelExtractionExpr{
				{Label: "first", Expr: "items[0].name"},
				{Label: "items", Expr: "items"},
			},
			map[logql.Label]pcommon.Value{
				"first": pcommon.NewValueStr("first"),
				"items": pcommon.NewValueStr(`[{"name":"first"},{"name":"second"}]`),
			},
			false,
		},
		{`{"label": "foo}`, nil, nil, nil, true},
		{`{"actor":{"login":"tdakkota"}, "array": [true,]}`, nil, nil, nil, true},
		{`{"label": "foo}`, []logql.Label{"label"}, nil, nil, true},
	}
	for i, tt := range tests {
		t.Run(fmt.Sprintf("Test%d", i+1), func(t *testing.T) {
			e, err := buildJSONExtractor(&logql.JSONExpressionParser{
				Labels: tt.labels,
				Exprs:  tt.exprs,
			})
			require.NoError(t, err)

			set := logqlabels.NewLabelSet()
			newLine, ok := e.Process(0, tt.input, set)
			// Ensure that extractor does not change the line.
			require.Equal(t, tt.input, newLine)
			require.True(t, ok)

			if tt.wantFilterErr {
				_, ok = set.GetError()
				require.True(t, ok)
				return
			}
			errMsg, ok := set.GetError()
			require.False(t, ok, "got error: %s", errMsg)

			require.Equal(t, len(tt.expectLabels), set.Len())
			for k, expect := range tt.expectLabels {
				got, ok := set.Get(k)
				require.Truef(t, ok, "key %q", k)
				require.Equal(t, expect, got)
			}
		})
	}
}

func FuzzJSONExtractorNested(f *testing.F) {
	f.Add("tdakkota")
	f.Add("a\"b\nc\\d")
	f.Fuzz(func(t *testing.T, login string) {
		value, err := json.Marshal(login)
		require.NoError(t, err)
		var want string
		require.NoError(t, json.Unmarshal(value, &want))
		line := `{"actor":{"login":` + string(value) + `},"array":[{"login":` + string(value) + `}]}`

		set := logqlabels.NewLabelSet()
		require.NoError(t, extractAll(line, set))
		require.Equal(t, map[string]string{"actor_login": want}, set.AsMap())
	})
}

func BenchmarkJSONExtractor(b *testing.B) {
	const benchdata = `{
		"protocol": "HTTP/2.0",
		"servers": ["129.0.1.1","10.2.1.3"],
		"request": {
			"time": "6.032",
			"method": "GET",
			"host": "foo.grafana.net",
			"size": "55",
			"headers": {
			  "Accept": "*/*",
			  "User-Agent": "curl/7.68.0"
			}
		},
		"response": {
			"status": 401,
			"size": "228",
			"latency_seconds": "6.031"
		}
	}`

	benchs := []struct {
		name string
		expr *logql.JSONExpressionParser
		line string
	}{
		{
			`All`,
			&logql.JSONExpressionParser{},
			benchdata,
		},
		{
			`Flat`,
			&logql.JSONExpressionParser{},
			`{"method":"GET","path":"/health","status":200,"ok":true,"duration":0.125}`,
		},
		{
			`OneLabel`,
			&logql.JSONExpressionParser{
				Labels: []logql.Label{`protocol`},
			},
			benchdata,
		},
		{
			`JMESPaths`,
			&logql.JSONExpressionParser{
				Exprs: []logql.LabelExtractionExpr{
					{
						Label: "user_agent",
						Expr:  `request.headers["User-Agent"]`,
					},
					{
						Label: "status",
						Expr:  `response.status`,
					},
				},
			},
			benchdata,
		},
	}

	for _, bb := range benchs {
		b.Run(bb.name, func(b *testing.B) {
			p, err := buildJSONExtractor(bb.expr)
			require.NoError(b, err)

			set := logqlabels.NewLabelSet()
			var (
				line string
				ok   bool
			)
			b.ReportAllocs()
			b.SetBytes(int64(len(bb.line)))
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				set.Reset()
				line, ok = p.Process(10, bb.line, set)
			}

			if !ok {
				b.Fatal(line)
			}
		})
	}
}
