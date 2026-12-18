// Package gh is GitHub client.
package gh

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-faster/errors"
	"github.com/go-faster/jx"
)

type HTTPClient interface {
	Do(req *http.Request) (*http.Response, error)
}

type Client struct {
	http   HTTPClient
	tokens []string
	next   atomic.Uint64
}

func NewClient(client HTTPClient, tok string) *Client {
	var tokens []string
	for v := range strings.SplitSeq(tok, ",") {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		tokens = append(tokens, v)
	}
	return &Client{
		http:   client,
		tokens: tokens,
	}
}

type Params struct {
	Etag    string
	PerPage int
	Page    int
}

type Result[T any] struct {
	Data T

	Etag          string
	NotModified   bool
	Unprocessable bool
	PollInterval  time.Duration
	RetryAfter    time.Duration
	RateLimit     RateLimit
}

type RateLimit struct {
	Limit     int
	Remaining int
	Reset     time.Time
	Used      int
}

func (r *RateLimit) Parse(v http.Header) error {
	var err error

	if r.Limit, err = strconv.Atoi(v.Get("X-RateLimit-Limit")); err != nil {
		return errors.Wrap(err, "limit")
	}
	if r.Remaining, err = strconv.Atoi(v.Get("X-RateLimit-Remaining")); err != nil {
		return errors.Wrap(err, "remaining")
	}
	if r.Used, err = strconv.Atoi(v.Get("X-RateLimit-Used")); err != nil {
		return errors.Wrap(err, "used")
	}
	resetUnix, err := strconv.ParseInt(v.Get("X-RateLimit-Reset"), 10, 64)
	if err != nil {
		return errors.Wrap(err, "reset")
	}
	r.Reset = time.Unix(resetUnix, 0)

	return nil
}

type Event struct {
	Raw       jx.Raw
	CreatedAt time.Time
	ID        int64
}

func (e *Event) Parse() error {
	e.ID = 0
	e.CreatedAt = time.Time{}
	d := jx.DecodeBytes(e.Raw)
	if err := d.ObjBytes(func(d *jx.Decoder, key []byte) error {
		switch string(key) {
		case "created_at":
			t, err := d.StrBytes()
			if err != nil {
				return err
			}
			e.CreatedAt, err = time.Parse(time.RFC3339, string(t))
			return err
		case "id":
			var err error
			if d.Next() == jx.String {
				id, readErr := d.StrBytes()
				if readErr != nil {
					return readErr
				}
				e.ID, err = strconv.ParseInt(string(id), 10, 64)
			} else {
				e.ID, err = d.Int64()
			}
			return err
		default:
			return d.Skip()
		}
	}); err != nil {
		return err
	}
	if err := d.Skip(); err != io.EOF {
		return errors.New("unexpected content after event")
	}
	if e.ID <= 0 {
		return errors.New("missing or invalid event id")
	}
	if e.CreatedAt.Before(time.Unix(0, 1)) || e.CreatedAt.After(time.Unix(0, 1<<63-1)) {
		return errors.New("missing or invalid created_at")
	}
	return nil
}

func (c *Client) Events(ctx context.Context, p Params) (*Result[[]Event], error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.github.com/events", http.NoBody)
	if err != nil {
		return nil, err
	}
	if len(c.tokens) > 0 {
		req.Header.Add("Authorization", "token "+c.tokens[(c.next.Add(1)-1)%uint64(len(c.tokens))])
	}
	if p.Etag != "" {
		req.Header.Add("If-None-Match", p.Etag)
	}
	req.Header.Add("User-Agent", "https://github.com/oteldb/gh-archive-oteldb")
	req.Header.Add("Accept", "application/vnd.github+json")

	q := req.URL.Query()
	if p.PerPage > 0 {
		q.Set("per_page", fmt.Sprintf("%d", p.PerPage))
	}
	if p.Page > 0 {
		q.Set("page", fmt.Sprintf("%d", p.Page))
	}
	req.URL.RawQuery = q.Encode()
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	pollInterval := secondsHeader(resp.Header, "X-Poll-Interval")
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotModified:
		return &Result[[]Event]{NotModified: true, PollInterval: pollInterval}, nil
	case http.StatusUnprocessableEntity:
		return &Result[[]Event]{Unprocessable: true, PollInterval: pollInterval}, nil
	case http.StatusForbidden, http.StatusTooManyRequests:
		retry := secondsHeader(resp.Header, "Retry-After")
		if resp.Header.Get("X-RateLimit-Remaining") == "0" {
			reset, _ := strconv.ParseInt(resp.Header.Get("X-RateLimit-Reset"), 10, 64)
			retry = max(retry, time.Until(time.Unix(reset, 0)))
		}
		if retry > 0 {
			return &Result[[]Event]{RetryAfter: retry, PollInterval: pollInterval}, nil
		}
		fallthrough
	default:
		return nil, errors.Errorf("unexpected status code: %d", resp.StatusCode)
	}

	var events []Event
	if err := jx.Decode(resp.Body, 1024).Arr(func(d *jx.Decoder) error {
		raw, err := d.RawAppend(nil)
		if err != nil {
			return errors.Wrap(err, "extract raw event")
		}
		ev := Event{Raw: raw}
		if err := ev.Parse(); err != nil {
			return errors.Wrap(err, "parse event")
		}
		events = append(events, ev)
		return nil
	}); err != nil {
		return nil, err
	}

	var rateLimit RateLimit
	if err := rateLimit.Parse(resp.Header); err != nil {
		return nil, err
	}

	return &Result[[]Event]{
		Data:         events,
		Etag:         resp.Header.Get("etag"),
		RateLimit:    rateLimit,
		PollInterval: pollInterval,
	}, nil
}

func secondsHeader(h http.Header, key string) time.Duration {
	v, err := strconv.ParseUint(h.Get(key), 10, 32)
	if err != nil {
		return 0
	}
	return time.Duration(v) * time.Second
}
