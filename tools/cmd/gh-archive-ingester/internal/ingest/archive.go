package ingest

import (
	"bufio"
	"context"
	"io"

	"github.com/go-faster/errors"
	"github.com/klauspost/compress/gzip"

	"github.com/oteldb/oteldb/tools/cmd/gh-archive-ingester/internal/gh"
)

// Load reads newline-delimited GitHub events, with optional gzip compression.
func Load(ctx context.Context, input io.Reader, batch *Batch, maxEvent int) error {
	br := bufio.NewReader(input)
	var src io.Reader = br
	magic, _ := br.Peek(2)
	if len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b {
		r, err := gzip.NewReader(br)
		if err != nil {
			return errors.Wrap(err, "open gzip archive")
		}
		defer func() { _ = r.Close() }()
		src = r
	}

	s := bufio.NewScanner(src)
	s.Buffer(make([]byte, min(maxEvent, 64<<10)), maxEvent)
	line := 0
	for s.Scan() {
		line++
		if err := ctx.Err(); err != nil {
			return err
		}
		event := gh.Event{Raw: s.Bytes()}
		if err := event.Parse(); err != nil {
			return errors.Wrapf(err, "parse event at line %d", line)
		}
		if err := batch.Add(ctx, event); err != nil {
			return errors.Wrapf(err, "enqueue event at line %d", line)
		}
	}
	if err := s.Err(); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.Wrapf(err, "read archive after line %d", line)
	}
	return batch.Flush(ctx)
}
