package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/go-faster/errors"
	"golang.org/x/sync/errgroup"

	"github.com/oteldb/oteldb/tools/cmd/gh-archive-ingester/internal/ingest"
)

const hourLayout = "2006-01-02T15"

func runLoad(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("gh-archive-ingester load", flag.ContinueOnError)
	from := fs.String("from", "", "first GH Archive hour in UTC, format "+hourLayout)
	to := fs.String("to", "", "exclusive end hour in UTC, format "+hourLayout)
	jobs := fs.Int("jobs", 1, "concurrent archive downloads")
	maxEvent := fs.Int("b", 16<<20, "maximum event line size in bytes")
	var dest ingest.Destination
	var limits ingest.Limits
	var run ingest.RunOptions
	dest.Flags(fs)
	limits.Flags(fs)
	run.Flags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *jobs <= 0 || *maxEvent <= 0 {
		return errors.New("jobs and maximum event line size must be positive")
	}

	files := fs.Args()
	var start, end time.Time
	if len(files) == 0 {
		var err error
		if start, err = time.Parse(hourLayout, *from); err != nil {
			return errors.Wrap(err, "parse -from")
		}
		if end, err = time.Parse(hourLayout, *to); err != nil {
			return errors.Wrap(err, "parse -to")
		}
		if start.Before(time.Date(2015, 1, 1, 0, 0, 0, 0, time.UTC)) || !start.Before(end) {
			return errors.New("require 2015-01-01T00 <= from < to")
		}
	} else if *from != "" || *to != "" {
		return errors.New("specify local files or an hour range")
	}
	for _, path := range files {
		if path == "-" && len(files) != 1 {
			return errors.New("stdin must be the only input")
		}
	}

	return run.Ingest(ctx, dest, limits, func(ctx context.Context, newBatch func() *ingest.Batch) error {
		if len(files) > 0 {
			return loadFiles(ctx, files, newBatch(), *maxEvent)
		}
		return loadHours(ctx, *jobs, start, end, newBatch, *maxEvent)
	})
}

func loadFiles(ctx context.Context, files []string, batch *ingest.Batch, maxEvent int) error {
	for _, path := range files {
		if err := loadFile(ctx, path, batch, maxEvent); err != nil {
			return errors.Wrapf(err, "load %s", path)
		}
		slog.Info("Loaded file", "path", path, "total_events", batch.Rows, "total_json_bytes", batch.Bytes)
	}
	return nil
}

func loadHours(ctx context.Context, jobs int, start, end time.Time, newBatch func() *ingest.Batch, maxEvent int) error {
	g, ctx := errgroup.WithContext(ctx)
	tasks := make(chan time.Time)
	client := &http.Client{Timeout: 30 * time.Minute}
	defer client.CloseIdleConnections()
	g.Go(func() error {
		defer close(tasks)
		for hour := start; hour.Before(end); hour = hour.Add(time.Hour) {
			select {
			case tasks <- hour:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	for range jobs {
		g.Go(func() error {
			batch := newBatch()
			for hour := range tasks {
				rows, bytes := batch.Rows, batch.Bytes
				if err := loadHour(ctx, client, hour, batch, maxEvent); err != nil {
					return errors.Wrapf(err, "load hour %s", hour.Format(hourLayout))
				}
				slog.Info("Loaded hour", "hour", hour, "events", batch.Rows-rows, "json_bytes", batch.Bytes-bytes)
			}
			return nil
		})
	}
	return g.Wait()
}

func loadFile(ctx context.Context, path string, batch *ingest.Batch, maxEvent int) error {
	if path == "-" {
		stop := context.AfterFunc(ctx, func() { _ = os.Stdin.Close() })
		defer stop()
		return ingest.Load(ctx, os.Stdin, batch, maxEvent)
	}
	f, err := os.Open(path) //nolint:gosec // The input path is a CLI argument.
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return ingest.Load(ctx, f, batch, maxEvent)
}

func loadHour(ctx context.Context, client *http.Client, hour time.Time, batch *ingest.Batch, maxEvent int) error {
	url := fmt.Sprintf("https://data.gharchive.org/%s-%d.json.gz", hour.Format("2006-01-02"), hour.Hour())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return err
	}
	// Preserve the gzip stream for the same loader used with local archives.
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return errors.Errorf("GET %s: %s", url, resp.Status)
	}
	return ingest.Load(ctx, resp.Body, batch, maxEvent)
}
