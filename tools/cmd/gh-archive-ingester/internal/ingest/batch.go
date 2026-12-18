package ingest

import (
	"context"
	"flag"
	"time"

	"github.com/go-faster/errors"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/signal/log"

	"github.com/oteldb/oteldb/tools/cmd/gh-archive-ingester/internal/gh"
)

var (
	eventIDKey = []byte("github.event.id")
	resource   = signal.Resource{Attributes: signal.NewAttributes(signal.KeyValue{
		Key: []byte("service.name"), Value: signal.StringValue([]byte("gh-archive")),
	})}
)

type Limits struct {
	Rows, Bytes int
}

func (l *Limits) Flags(fs *flag.FlagSet) {
	fs.IntVar(&l.Rows, "batch-size", 4096, "maximum events per write")
	fs.IntVar(&l.Bytes, "batch-bytes", 0, "target JSON bytes per write (0 uses 8 MiB for native writes or 2 MiB for OTLP)")
}

func (l Limits) Validate() error {
	if l.Rows <= 0 || l.Bytes <= 0 {
		return errors.New("batch-size and batch-bytes must be positive")
	}
	return nil
}

// Batch owns the JSON bytes until its synchronous writer has finished consuming them.
type Batch struct {
	write WriteLogs
	logs  log.Logs
	scope *log.ScopeLogs
	ids   []signal.KeyValue
	arena []byte

	gate      *writeGate
	replayNow bool

	Rows, Bytes int64
}

func NewBatch(write WriteLogs, limits Limits) *Batch {
	b := &Batch{
		write: write,
		ids:   make([]signal.KeyValue, limits.Rows),
		arena: make([]byte, 0, limits.Bytes),
	}
	r := b.logs.AddResource()
	r.Resource = resource
	b.scope = r.AddScope()
	b.scope.Records = make([]log.Record, 0, limits.Rows)
	return b
}

func (b *Batch) Add(ctx context.Context, event gh.Event) error {
	if len(b.scope.Records) == cap(b.scope.Records) || len(event.Raw) > cap(b.arena)-len(b.arena) {
		if err := b.Flush(ctx); err != nil {
			return err
		}
	}

	body := event.Raw
	if len(body) <= cap(b.arena) {
		off := len(b.arena)
		b.arena = append(b.arena, body...)
		body = b.arena[off:]
	}
	i := len(b.scope.Records)
	b.ids[i] = signal.KeyValue{Key: eventIDKey, Value: signal.IntValue(event.ID)}
	if b.replayNow {
		event.CreatedAt = time.Now()
	}
	*b.scope.AddRecord() = log.Record{
		Timestamp:  event.CreatedAt.UnixNano(),
		Body:       body,
		Attributes: b.ids[i : i+1 : i+1],
	}
	n := len(b.scope.Records)
	// Flush promptly when a live input fills a batch or supplies the final allowed event.
	// Oversized records borrow the input only for this synchronous write.
	if n == cap(b.scope.Records) || len(b.arena) == cap(b.arena) || len(body) > cap(b.arena) ||
		b.gate != nil && b.gate.options.Limit > 0 && int64(n) >= b.gate.remaining.Load() {
		return b.Flush(ctx)
	}
	return nil
}

func (b *Batch) Flush(ctx context.Context) error {
	n := len(b.scope.Records)
	if n == 0 {
		return nil
	}
	if b.gate != nil {
		return b.gate.flush(ctx, b, n)
	}
	return b.writePrefix(ctx, n)
}

func (b *Batch) bodyBytes(n int) int64 {
	var bytes int64
	for i := range n {
		bytes += int64(len(b.scope.Records[i].Body))
	}
	return bytes
}

func (b *Batch) writePrefix(ctx context.Context, n int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	bytes := b.bodyBytes(n)
	records := b.scope.Records
	b.scope.Records = records[:n]
	accepted, err := b.write(ctx, b.logs)
	b.Rows += accepted
	clear(records)
	b.scope.Records = records[:0]
	b.arena = b.arena[:0]
	if err != nil {
		return errors.Wrapf(err, "write batch of %d events (%d confirmed accepted)", n, accepted)
	}
	if accepted != int64(n) {
		return errors.Errorf("batch accepted %d of %d events", accepted, n)
	}
	b.Bytes += bytes
	return nil
}
