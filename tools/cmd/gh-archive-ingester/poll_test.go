package main

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/oteldb/storage/signal/log"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/oteldb/tools/cmd/gh-archive-ingester/internal/gh"
	"github.com/oteldb/oteldb/tools/cmd/gh-archive-ingester/internal/ingest"
)

type httpFunc func(*http.Request) (*http.Response, error)

func (f httpFunc) Do(r *http.Request) (*http.Response, error) { return f(r) }

func TestPollWritesNewEventsAndTracksETag(t *testing.T) {
	const (
		first  = `{"id":"42","created_at":"2024-01-01T00:00:00Z"}`
		second = `{"id":"43","created_at":"2024-01-01T00:00:01Z"}`
		third  = `{"id":"44","created_at":"2024-01-01T00:00:02Z"}`
	)
	polls := []struct {
		etag, nextTag, body string
		status              int
	}{
		{"", `"v1"`, "[" + second + "," + first + "]", http.StatusOK},
		{`"v1"`, `"v2"`, "[" + third + "," + second + "]", http.StatusOK},
		{`"v2"`, "", "", http.StatusNotModified},
	}
	attempts := 0
	client := gh.NewClient(httpFunc(func(req *http.Request) (*http.Response, error) {
		require.Less(t, attempts, len(polls))
		current := polls[attempts]
		attempts++
		require.Equal(t, current.etag, req.Header.Get("If-None-Match"))
		require.Equal(t, "1", req.URL.Query().Get("page"))
		return &http.Response{
			StatusCode: current.status,
			Header: http.Header{
				"Etag": {current.nextTag}, "X-Poll-Interval": {"90"},
				"X-Ratelimit-Limit": {"60"}, "X-Ratelimit-Remaining": {"59"},
				"X-Ratelimit-Used": {"1"}, "X-Ratelimit-Reset": {"0"},
			},
			Body: io.NopCloser(strings.NewReader(current.body)),
		}, nil
	}), "")

	var got []string
	write := func(_ context.Context, batch log.Logs) (int64, error) {
		rows := batch.Resources[0].Scopes[0].Records
		for _, row := range rows {
			got = append(got, string(row.Body))
		}
		return int64(len(rows)), nil
	}
	p := poller{client: client, batch: ingest.NewBatch(write, ingest.Limits{Rows: 4, Bytes: 1024})}
	for range polls {
		delay, err := p.poll(t.Context())
		require.NoError(t, err)
		require.Equal(t, 90*time.Second, delay)
	}
	require.Equal(t, []string{first, second, third}, got)
}
