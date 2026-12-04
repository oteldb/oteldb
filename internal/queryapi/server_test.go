package queryapi_test

import (
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/zap"

	"github.com/oteldb/oteldb/internal/httpmiddleware"
	"github.com/oteldb/oteldb/internal/queryapi"
)

type testMetrics struct{}

func (testMetrics) TracerProvider() trace.TracerProvider { return tracenoop.NewTracerProvider() }
func (testMetrics) MeterProvider() metric.MeterProvider  { return metricnoop.NewMeterProvider() }

func (testMetrics) TextMapPropagator() propagation.TextMapPropagator {
	return propagation.TraceContext{}
}

type testRoute struct{}

func (testRoute) Name() string        { return "test" }
func (testRoute) OperationID() string { return "test" }

type testServer struct {
	handler http.Handler
}

func (testServer) FindPath(string, *url.URL) (testRoute, bool) { return testRoute{}, true }

func (s testServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.handler != nil {
		s.handler.ServeHTTP(w, r)
		return
	}
	w.WriteHeader(http.StatusTeapot)
}

// TestHTTPServer checks that the standard middleware stack is applied and that extra middlewares
// keep the order they are given in, since authentication relies on running before anything else.
func TestHTTPServer(t *testing.T) {
	t.Parallel()

	var order []string
	mark := func(name string) httpmiddleware.Middleware {
		return func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				order = append(order, name)
				next.ServeHTTP(w, r)
			})
		}
	}

	srv := queryapi.HTTPServer(queryapi.ServerOptions{
		Name:    "test",
		Addr:    "127.0.0.1:0",
		Logger:  zap.NewNop(),
		Metrics: testMetrics{},
	}, testServer{}, mark("first"), mark("second"))

	require.Equal(t, "127.0.0.1:0", srv.Addr)
	require.Equal(t, 15*time.Second, srv.ReadHeaderTimeout)

	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/query", http.NoBody))

	assert.Equal(t, http.StatusTeapot, rec.Code)
	assert.Equal(t, []string{"first", "second"}, order)
}

func TestHTTPServerReadHeaderTimeout(t *testing.T) {
	t.Parallel()

	srv := queryapi.HTTPServer(queryapi.ServerOptions{
		Name:              "test",
		Logger:            zap.NewNop(),
		Metrics:           testMetrics{},
		ReadHeaderTimeout: time.Second,
	}, testServer{})

	require.Equal(t, time.Second, srv.ReadHeaderTimeout)
}

func TestHTTPServerCompression(t *testing.T) {
	t.Parallel()

	large := `{"result":"` + strings.Repeat("log line ", 2048) + `"}`
	for _, tt := range []struct {
		name, accept, existing, wantEncoding, body string
		disabled                                   bool
	}{
		{name: "gzip", accept: "gzip", wantEncoding: "gzip", body: large},
		{name: "zstd", accept: "zstd", wantEncoding: "zstd", body: large},
		{name: "quality preference", accept: "gzip;q=1, zstd;q=0.5", wantEncoding: "gzip", body: large},
		{name: "no negotiation", body: large},
		{name: "unacceptable", accept: "gzip;q=0, zstd;q=0", body: large},
		{name: "disabled", accept: "gzip, zstd", disabled: true, body: large},
		{name: "small response", accept: "gzip", body: "{}"},
		{name: "already encoded", accept: "gzip", existing: "br", wantEncoding: "br", body: large},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			handler := testServer{handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Length", strconv.Itoa(len(tt.body)))
				if tt.existing != "" {
					w.Header().Set("Content-Encoding", tt.existing)
				}
				_, err := io.WriteString(w, tt.body)
				assert.NoError(t, err)
			})}
			srv := queryapi.HTTPServer(queryapi.ServerOptions{
				Name:               "test",
				Logger:             zap.NewNop(),
				Metrics:            testMetrics{},
				DisableCompression: tt.disabled,
			}, handler)
			req := httptest.NewRequest(http.MethodGet, "/query", http.NoBody)
			if tt.accept != "" {
				req.Header.Set("Accept-Encoding", tt.accept)
			}
			rec := httptest.NewRecorder()
			srv.Handler.ServeHTTP(rec, req)

			require.Equal(t, http.StatusOK, rec.Code)
			require.Equal(t, tt.wantEncoding, rec.Header().Get("Content-Encoding"))
			if tt.disabled {
				assert.Empty(t, rec.Header().Get("Vary"))
			} else {
				assert.Contains(t, rec.Header().Values("Vary"), "Accept-Encoding")
			}
			switch tt.wantEncoding {
			case "gzip":
				assert.Empty(t, rec.Header().Get("Content-Length"))
				assert.Less(t, rec.Body.Len(), len(tt.body))
				r, err := gzip.NewReader(rec.Body)
				require.NoError(t, err)
				defer r.Close()
				data, err := io.ReadAll(r)
				require.NoError(t, err)
				assert.Equal(t, tt.body, string(data))
			case "zstd":
				assert.Empty(t, rec.Header().Get("Content-Length"))
				assert.Less(t, rec.Body.Len(), len(tt.body))
				d, err := zstd.NewReader(nil)
				require.NoError(t, err)
				defer d.Close()
				data, err := d.DecodeAll(rec.Body.Bytes(), nil)
				require.NoError(t, err)
				assert.Equal(t, tt.body, string(data))
			default:
				assert.Equal(t, strconv.Itoa(len(tt.body)), rec.Header().Get("Content-Length"))
				assert.Equal(t, tt.body, rec.Body.String())
			}
		})
	}
}
