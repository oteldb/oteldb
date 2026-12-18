package main

import (
	"cmp"
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"time"

	"github.com/go-faster/errors"

	"github.com/oteldb/oteldb/tools/cmd/gh-archive-ingester/internal/gh"
	"github.com/oteldb/oteldb/tools/cmd/gh-archive-ingester/internal/ingest"
)

type poller struct {
	client *gh.Client
	batch  *ingest.Batch
	etag   string
	last   map[int64]struct{}
}

func (p *poller) poll(ctx context.Context) (time.Duration, error) {
	const (
		pageSize = 100
		maxPages = 3 // GitHub exposes at most 300 public events.
	)
	delay := time.Minute
	var etag string
	next := make(map[int64]struct{}, pageSize*maxPages)
	var events []gh.Event
	for page := 1; page <= maxPages; page++ {
		params := gh.Params{Page: page, PerPage: pageSize}
		if page == 1 {
			params.Etag = p.etag
		}
		res, err := p.client.Events(ctx, params)
		if err != nil {
			return 0, err
		}
		delay = max(delay, res.PollInterval)
		if res.RetryAfter > 0 || res.NotModified {
			return max(delay, res.RetryAfter), nil
		}
		if res.Unprocessable {
			slog.Warn("GitHub events page unavailable", "page", page)
			break
		}
		if remaining := res.RateLimit.Remaining; remaining > 0 {
			delay = max(delay, time.Until(res.RateLimit.Reset)/time.Duration(remaining))
		} else {
			delay = max(delay, time.Until(res.RateLimit.Reset)+time.Second)
		}
		if page == 1 {
			etag = res.Etag
		}
		overlap := false
		for _, event := range res.Data {
			if _, ok := next[event.ID]; ok {
				continue
			}
			next[event.ID] = struct{}{}
			if _, ok := p.last[event.ID]; ok {
				overlap = true
				continue
			}
			events = append(events, event)
		}
		if overlap || len(res.Data) < pageSize || res.RateLimit.Remaining == 0 {
			break
		}
	}
	if len(next) == pageSize*maxPages && len(next) == len(events) && p.last != nil {
		slog.Warn("No overlap with previous GitHub poll; events may have been missed")
	}
	// Event timestamps need not match GitHub's page order.
	slices.SortStableFunc(events, func(a, b gh.Event) int {
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.ID, b.ID))
	})
	for _, event := range events {
		if err := p.batch.Add(ctx, event); err != nil {
			return 0, err
		}
	}
	if err := p.batch.Flush(ctx); err != nil {
		return 0, err
	}
	if len(next) > 0 {
		p.etag, p.last = etag, next
	}
	slog.Info("Polled GitHub events", "events", len(events), "next_poll_in", delay)
	return delay, nil
}

func runPoll(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("gh-archive-ingester poll", flag.ContinueOnError)
	var dest ingest.Destination
	var limits ingest.Limits
	var run ingest.RunOptions
	dest.Flags(fs)
	limits.Flags(fs)
	run.Flags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	return run.Ingest(ctx, dest, limits, func(ctx context.Context, newBatch func() *ingest.Batch) error {
		client := &http.Client{Timeout: time.Minute}
		defer client.CloseIdleConnections()
		p := poller{
			client: gh.NewClient(client, os.Getenv("GITHUB_TOKEN")),
			batch:  newBatch(),
		}
		return p.follow(ctx)
	})
}

func (p *poller) follow(ctx context.Context) error {
	for {
		delay, err := p.poll(ctx)
		if err != nil {
			return errors.Wrap(err, "poll GitHub events")
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
