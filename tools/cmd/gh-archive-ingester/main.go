// Command gh-archive-ingester imports GitHub events into an OTLP receiver or oteldb.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/go-faster/errors"
)

func run(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		fmt.Fprintln(os.Stderr, "Usage: gh-archive-ingester <load|poll> [options]")
		fmt.Fprintln(os.Stderr, "  load  Import archive hours, local files, or stdin.")
		fmt.Fprintln(os.Stderr, "  poll  Follow GitHub's recent public events.")
		return nil
	}
	switch args[0] {
	case "load":
		return runLoad(ctx, args[1:])
	case "poll":
		return runPoll(ctx, args[1:])
	default:
		return errors.Errorf("unknown command %q", args[0])
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		slog.Error("Ingestion stopped", "error", err)
		os.Exit(1)
	}
}
