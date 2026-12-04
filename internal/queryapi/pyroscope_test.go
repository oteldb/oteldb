package queryapi_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/grafana/pyroscope/api/gen/proto/go/querier/v1/querierv1connect"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/oteldb/internal/profilestorage"
	"github.com/oteldb/oteldb/internal/queryapi"
)

type labelNamesQuerier struct {
	profilestorage.Querier
}

func (labelNamesQuerier) LabelNames(context.Context, profilestorage.LabelNamesOptions) ([]string, error) {
	return []string{"service.name"}, nil
}

func TestPyroscopeConnectResponseCompression(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name, encoding string
		disabled       bool
	}{
		{name: "negotiated", encoding: "gzip"},
		{name: "disabled", disabled: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server, mount, err := queryapi.NewPyroscope(queryapi.PyroscopeOptions{
				Querier:            labelNamesQuerier{},
				DisableCompression: tt.disabled,
				TracerProvider:     (testMetrics{}).TracerProvider(),
				MeterProvider:      (testMetrics{}).MeterProvider(),
			})
			require.NoError(t, err)

			var body bytes.Buffer
			gz := gzip.NewWriter(&body)
			_, err = io.WriteString(gz, "{}")
			require.NoError(t, err)
			require.NoError(t, gz.Close())

			req := httptest.NewRequest(http.MethodPost, querierv1connect.QuerierServiceLabelNamesProcedure, &body)
			req.Header.Set("Connect-Protocol-Version", "1")
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Content-Encoding", "gzip")
			req.Header.Set("Accept-Encoding", "gzip")
			rec := httptest.NewRecorder()
			mount(server).ServeHTTP(rec, req)

			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.Equal(t, tt.encoding, rec.Header().Get("Content-Encoding"))
			var r io.Reader = rec.Body
			if !tt.disabled {
				decoded, err := gzip.NewReader(r)
				require.NoError(t, err)
				defer decoded.Close()
				r = decoded
			}
			data, err := io.ReadAll(r)
			require.NoError(t, err)
			assert.JSONEq(t, `{"names":["service.name"]}`, string(data))
		})
	}
}
