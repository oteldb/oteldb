package ingest

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

func TestLoadOTLP(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "authorization=Bearer%20generic")
	t.Setenv("OTEL_EXPORTER_OTLP_LOGS_HEADERS", "authorization=Bearer%20test%2Ctoken")
	for _, protocol := range []string{"http/protobuf", "grpc"} {
		t.Run(protocol, func(t *testing.T) {
			received := make(chan otlpRequest, 1)
			endpoint := startOTLPReceiver(t, protocol, 0, received)
			dest := Destination{otlpEndpoint: endpoint, otlpProtocol: protocol}
			write, closeStore, err := dest.Open(t.Context())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, Shutdown(closeStore, nil)) })
			batch := NewBatch(write, Limits{Rows: 10, Bytes: 4096})

			require.NoError(t, Load(t.Context(), strings.NewReader(first+"\n"+second), batch, 1024))
			require.EqualValues(t, 2, batch.Rows)
			request := <-received
			require.Equal(t, "Bearer test,token", request.authorization)
			require.Equal(t, 2, request.logs.Logs().LogRecordCount())
			rl := request.logs.Logs().ResourceLogs().At(0)
			service, ok := rl.Resource().Attributes().Get("service.name")
			require.True(t, ok)
			require.Equal(t, "gh-archive", service.Str())
			records := rl.ScopeLogs().At(0).LogRecords()
			for i, body := range []string{first, second} {
				record := records.At(i)
				id, ok := record.Attributes().Get("github.event.id")
				require.True(t, ok)
				require.EqualValues(t, 42+i, id.Int())
				require.Equal(t, body, record.Body().Str())
				require.EqualValues(t, 1704067200+int64(i), record.Timestamp().AsTime().Unix())
			}
		})
	}
}

func TestOTLPPartialSuccess(t *testing.T) {
	t.Parallel()
	received := make(chan otlpRequest, 2)
	endpoint := startOTLPReceiver(t, "http/protobuf", 1, received)
	dest := Destination{otlpEndpoint: endpoint, otlpProtocol: "http/protobuf"}
	write, closeStore, err := dest.Open(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, Shutdown(closeStore, nil)) })
	batch := NewBatch(write, Limits{Rows: 10, Bytes: 4096})

	require.ErrorContains(t, Load(t.Context(), strings.NewReader(first+"\n"+second), batch, 1024), "rejected 1 records")
	require.EqualValues(t, 1, batch.Rows)
	require.Len(t, received, 1)
}

type otlpRequest struct {
	logs          plogotlp.ExportRequest
	authorization string
}

type testOTLPServer struct {
	plogotlp.UnimplementedGRPCServer

	received chan<- otlpRequest
	rejected int64
}

func (s *testOTLPServer) Export(ctx context.Context, req plogotlp.ExportRequest) (plogotlp.ExportResponse, error) {
	s.received <- otlpRequest{logs: req, authorization: strings.Join(metadata.ValueFromIncomingContext(ctx, "authorization"), "")}
	return s.response(), nil
}

func (s *testOTLPServer) response() plogotlp.ExportResponse {
	resp := plogotlp.NewExportResponse()
	if s.rejected > 0 {
		resp.PartialSuccess().SetRejectedLogRecords(s.rejected)
		resp.PartialSuccess().SetErrorMessage("test rejection")
	}
	return resp
}

func (s *testOTLPServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != "/v1/logs" || r.Header.Get("Content-Type") != "application/x-protobuf" {
		http.Error(w, "invalid OTLP request", http.StatusBadRequest)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	req := plogotlp.NewExportRequest()
	if err := req.UnmarshalProto(body); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.received <- otlpRequest{logs: req, authorization: r.Header.Get("Authorization")}
	reply, err := s.response().MarshalProto()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	_, _ = w.Write(reply)
}

func startOTLPReceiver(t *testing.T, protocol string, rejected int64, received chan<- otlpRequest) string {
	t.Helper()
	handler := &testOTLPServer{rejected: rejected, received: received}
	if protocol != "grpc" {
		server := httptest.NewServer(handler)
		t.Cleanup(server.Close)
		return server.URL
	}
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	plogotlp.RegisterGRPCServer(server, handler)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		require.NoError(t, <-done)
	})
	return "http://" + listener.Addr().String()
}

func TestParseOTLPEndpoint(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, protocol, endpoint, want string
	}{
		{"http base", "http/protobuf", "http://localhost:4318", "http://localhost:4318/v1/logs"},
		{"http prefix", "http/protobuf", "https://example.test/otlp", "https://example.test/otlp/v1/logs"},
		{"http logs", "http/protobuf", "https://example.test/v1/logs", "https://example.test/v1/logs"},
		{"grpc secure", "grpc", "localhost:4317", "https://localhost:4317"},
		{"grpc insecure", "grpc", "http://localhost:4317", "http://localhost:4317"},
		{"grpc rejects path", "grpc", "http://localhost:4317/v1/logs", ""},
		{"reject inline credentials", "http/protobuf", "https://user:pass@example.test", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := parseOTLPEndpoint(test.endpoint, test.protocol)
			if test.want == "" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.want, got.String())
		})
	}
}
