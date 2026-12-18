# GH Archive ingester

Import [GH Archive](https://www.gharchive.org/) into an OTLP logs receiver or
native oteldb storage. The ingester preserves each event's JSON body and adds
the numeric record attribute `github.event.id` and resource attribute
`service.name=gh-archive`. This is a port of
[gh-archive-clickhouse](https://github.com/go-faster/gh-archive-clickhouse).

## Build

```sh
go build -o gh-archive-ingester ./tools/cmd/gh-archive-ingester
```

## Send to an OTLP receiver

```sh
# OTLP HTTP using binary Protobuf. The ingester appends /v1/logs to a base URL.
./gh-archive-ingester load -otlp-endpoint http://receiver.example:4318 \
  -limit 20000 -duration 5m -bytes-per-second 1048576 -replay-now 2024-01-01-0.json.gz

# OTLP gRPC over TLS. Use http:// for plaintext gRPC to a local receiver.
./gh-archive-ingester load -otlp-protocol grpc -otlp-endpoint https://receiver.example:4317 \
  -from 2024-01-01T00 -to 2024-01-01T02 -jobs 2 -rate 5000
```

Use `OTEL_EXPORTER_OTLP_HEADERS` for authentication headers and
`OTEL_EXPORTER_OTLP_LOGS_HEADERS` for log-specific overrides. Both accept
comma-separated `key=value` pairs with percent-encoded values.
The OTLP receiver selects the tenant.

## Write to native oteldb

```sh
./gh-archive-ingester load -etcd http://etcd:2379 -tenant github \
  -from 2024-01-01T00 -to 2024-01-01T02 -jobs 2
./gh-archive-ingester load -dir ./archive-data 2024-01-01-0.json.gz
```

Cluster writes use native log frames. The loader needs access to etcd and the
storage nodes' advertised RPC endpoints. Match `-cluster-root`, `-cluster-rf`,
and `-cluster-shards` to the cluster settings. With `-dir`, give the loader
exclusive access to the data directory until it closes.

## Inputs and limits

- `load` accepts UTC hour ranges, gzip or plain newline-delimited files, or
  stdin as `-`. The end hour is exclusive.
- `poll` follows GitHub's recent public Events API and reads `GITHUB_TOKEN`
  from the environment. This feed is bounded. Use archives for backfill.
- `-duration` stops ingestion after the configured wall-clock time.
  `-limit` caps the total number of events across all workers.
- `-rate` paces events per second and `-bytes-per-second` paces uncompressed
  JSON bytes per second. These limits apply across all workers. Set either
  or both. Zero leaves the corresponding limit unset.
- `-batch-size` and `-batch-bytes` tune write batches. A single event larger
  than the batch byte target is sent on its own. The receiver still enforces
  its request size limit.

Query `{service_name="gh-archive"} | json` in Grafana over the event dates.
With `-replay-now`, use the ingestion time range. Re-running an import can
create duplicates. The tool reports partial OTLP rejections and stops the
import when a write fails.
