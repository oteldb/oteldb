package ingest

import (
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/go-faster/errors"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"golang.org/x/net/http/httpguts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/oteldb/storage/signal/log"
)

const (
	defaultOTLPBatchBytes = 2 << 20
	otlpTimeout           = 30 * time.Second
	maxOTLPResponseBytes  = 4 << 20
)

type exportLogs func(context.Context, plogotlp.ExportRequest) (plogotlp.ExportResponse, error)

func openOTLP(endpoint, protocol string) (WriteLogs, Close, error) {
	address, err := parseOTLPEndpoint(endpoint, protocol)
	if err != nil {
		return nil, nil, err
	}
	headers, err := otlpHeaders(os.Getenv("OTEL_EXPORTER_OTLP_HEADERS"), os.Getenv("OTEL_EXPORTER_OTLP_LOGS_HEADERS"))
	if err != nil {
		return nil, nil, err
	}
	var send exportLogs
	var closeTransport Close
	switch protocol {
	case "grpc":
		send, closeTransport, err = openOTLPGRPC(address, headers)
	case "http/protobuf":
		send, closeTransport = openOTLPHTTP(address, headers)
	default:
		return nil, nil, errors.New("otlp-protocol must be grpc or http/protobuf")
	}
	if err != nil {
		return nil, nil, err
	}
	return func(ctx context.Context, batch log.Logs) (int64, error) {
		logs := encodeOTLPLogs(batch)
		ctx, cancel := context.WithTimeout(ctx, otlpTimeout)
		defer cancel()
		reply, err := send(ctx, plogotlp.NewExportRequestFromLogs(logs))
		if err != nil {
			if ctx.Err() != nil {
				err = ctx.Err()
			}
			return 0, errors.Wrap(err, "export OTLP logs")
		}
		total := int64(logs.LogRecordCount())
		partial := reply.PartialSuccess()
		switch rejected := partial.RejectedLogRecords(); {
		case rejected < 0 || rejected > total:
			return 0, errors.Errorf("invalid OTLP rejection count %d for %d records", rejected, total)
		case rejected > 0:
			return total - rejected, errors.Errorf("OTLP receiver rejected %d records: %s", rejected, partial.ErrorMessage())
		default:
			if message := partial.ErrorMessage(); message != "" {
				slog.WarnContext(ctx, "OTLP receiver warning", "message", message)
			}
			return total, nil
		}
	}, closeTransport, nil
}

func parseOTLPEndpoint(endpoint, protocol string) (*url.URL, error) {
	if protocol == "grpc" && !strings.Contains(endpoint, "://") {
		endpoint = "https://" + endpoint
	}
	address, err := url.Parse(endpoint)
	if err != nil || address.Hostname() == "" || address.User != nil || address.Fragment != "" ||
		(address.Scheme != "http" && address.Scheme != "https") {
		return nil, errors.New("OTLP endpoint must be an HTTP or HTTPS URL without user info or fragment")
	}
	switch protocol {
	case "grpc":
		if (address.Path != "" && address.Path != "/") || address.RawQuery != "" {
			return nil, errors.New("gRPC endpoint must not contain a path or query")
		}
	case "http/protobuf":
		if !strings.HasSuffix(address.Path, "/v1/logs") {
			address = address.JoinPath("v1", "logs")
		}
	}
	return address, nil
}

func openOTLPGRPC(address *url.URL, headers http.Header) (exportLogs, Close, error) {
	port := address.Port()
	if port == "" {
		port = "4317"
	}
	transport := credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	if address.Scheme == "http" {
		transport = insecure.NewCredentials()
	}
	conn, err := grpc.NewClient(net.JoinHostPort(address.Hostname(), port), grpc.WithTransportCredentials(transport))
	if err != nil {
		return nil, nil, errors.Wrap(err, "open OTLP gRPC client")
	}
	client := plogotlp.NewGRPCClient(conn)
	md := make(metadata.MD, len(headers))
	for key, values := range headers {
		md.Set(key, values...)
	}
	return func(ctx context.Context, req plogotlp.ExportRequest) (plogotlp.ExportResponse, error) {
		return client.Export(metadata.NewOutgoingContext(ctx, md), req)
	}, func(context.Context) error { return conn.Close() }, nil
}

func openOTLPHTTP(address *url.URL, headers http.Header) (exportLogs, Close) {
	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	headers.Set("Content-Type", "application/x-protobuf")
	return func(ctx context.Context, req plogotlp.ExportRequest) (plogotlp.ExportResponse, error) {
			reply := plogotlp.NewExportResponse()
			data, err := req.MarshalProto()
			if err != nil {
				return reply, err
			}
			post, err := http.NewRequestWithContext(ctx, http.MethodPost, address.String(), bytes.NewReader(data))
			if err != nil {
				return reply, err
			}
			post.Header = headers.Clone()
			res, err := client.Do(post)
			if err != nil {
				return reply, err
			}
			defer func() { _ = res.Body.Close() }()
			if res.StatusCode != http.StatusOK {
				return reply, errors.Errorf("OTLP HTTP receiver returned %s", res.Status)
			}
			body, err := io.ReadAll(io.LimitReader(res.Body, maxOTLPResponseBytes+1))
			if err != nil {
				return reply, err
			}
			if len(body) > maxOTLPResponseBytes {
				return reply, errors.New("OTLP HTTP response exceeds 4 MiB")
			}
			return reply, reply.UnmarshalProto(body)
		}, func(context.Context) error {
			client.CloseIdleConnections()
			return nil
		}
}

func otlpHeaders(values ...string) (http.Header, error) {
	headers := make(http.Header)
	for _, value := range values {
		for pair := range strings.SplitSeq(value, ",") {
			pair = strings.TrimSpace(pair)
			if pair == "" {
				continue
			}
			name, encoded, ok := strings.Cut(pair, "=")
			decoded, err := url.PathUnescape(strings.TrimSpace(encoded))
			name = strings.TrimSpace(name)
			if !ok || err != nil || !httpguts.ValidHeaderFieldName(name) || !httpguts.ValidHeaderFieldValue(decoded) {
				return nil, errors.New("invalid OTLP headers, expected comma-separated key=value pairs")
			}
			headers.Set(name, decoded)
		}
	}
	return headers, nil
}
