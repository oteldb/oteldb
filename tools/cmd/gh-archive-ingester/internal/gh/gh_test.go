package gh

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestEventParse(t *testing.T) {
	for _, tt := range []struct {
		name, raw string
		valid     bool
	}{
		{"string ID", `{"id":"42","created_at":"2024-01-01T00:00:00Z","payload":{"nested":[1,null]}}`, true},
		{"numeric ID", `{"id":42,"created_at":"2024-01-01T00:00:00Z"} `, true},
		{"missing ID", `{"created_at":"2024-01-01T00:00:00Z"}`, false},
		{"missing timestamp", `{"id":42}`, false},
		{"timestamp overflow", `{"id":42,"created_at":"2500-01-01T00:00:00Z"}`, false},
		{"trailing JSON", `{"id":42,"created_at":"2024-01-01T00:00:00Z"}{}`, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := Event{Raw: []byte(tt.raw)}
			err := e.Parse()
			if !tt.valid {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, int64(42), e.ID)
			require.Equal(t, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), e.CreatedAt)
		})
	}
}

func FuzzEventParse(f *testing.F) {
	f.Add([]byte(`{"id":"42","created_at":"2024-01-01T00:00:00Z"}`))
	f.Add([]byte(`{"id":42,"created_at":"2024-01-01T00:00:00Z"}`))
	f.Add([]byte(`{"id":42}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		e := Event{Raw: raw}
		if e.Parse() == nil {
			require.Positive(t, e.ID)
			require.Positive(t, e.CreatedAt.UnixNano())
		}
	})
}

type httpFunc func(*http.Request) (*http.Response, error)

func (f httpFunc) Do(r *http.Request) (*http.Response, error) { return f(r) }

func TestConditionalPoll(t *testing.T) {
	c := NewClient(httpFunc(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, `"old-tag"`, req.Header.Get("If-None-Match"))
		require.Equal(t, "100", req.URL.Query().Get("per_page"))
		return &http.Response{
			StatusCode: http.StatusNotModified,
			Header:     http.Header{"X-Poll-Interval": {"120"}},
			Body:       io.NopCloser(strings.NewReader("")),
		}, nil
	}), "")
	got, err := c.Events(t.Context(), Params{Page: 1, PerPage: 100, Etag: `"old-tag"`})
	require.NoError(t, err)
	require.True(t, got.NotModified)
	require.Equal(t, 2*time.Minute, got.PollInterval)
}
