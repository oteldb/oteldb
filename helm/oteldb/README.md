# oteldb Helm chart

This chart installs one oteldb node with a 50 GiB persistent volume. For a cluster, use the
[operator](https://github.com/oteldb/operator) and an `OtelDBCluster` resource.

```sh
helm upgrade --install oteldb oci://ghcr.io/oteldb/charts/oteldb \
  --version 0.24.0 --namespace telemetry --create-namespace --wait
```

For local development, replace the OCI reference and version with `./helm/oteldb`.
The chart uses `ghcr.io/oteldb/oteldb:v0.56.0` by default. Set `image.tag` to override it.
Check the [release notes](https://github.com/oteldb/oteldb/releases) before upgrading an
existing data directory. Back it up before changing the storage version.

## Grafana

Enable the ConfigMaps with `--set dashboards.enabled=true`. Configure the Grafana dashboard
sidecar to watch the release namespace and select `grafana_dashboard=1`. Override the label
and folder annotations through `dashboards.labels` and `dashboards.annotations`.
Install one copy per Grafana instance because the dashboards have stable UIDs.

The **Storage engine health** dashboard uses the Prometheus datasource selected in Grafana.
Scrape the chart's `metrics` Service port (9464) at `/metrics`, or enable
`telemetry.serviceMonitor.enabled` with Prometheus Operator. Set
`telemetry.serviceMonitor.labels` to match your Prometheus selector. The default node label
is `instance`. For OTLP telemetry, set `dashboards.nodeLabel` to `host.name` or `host_name`.

The **storage: engine** dashboard uses the original dotted OTLP metric names and `host.name`
from the [cluster demo](../../dev/local/storage-cluster). Point it at a datasource that
receives those metrics. To include the ClickHouse overview and internals dashboards, set
`dashboards.clickhouse=true`. Use `dashboards.storage=false` for a ClickHouse-only deployment.

## Publishing

Bump `version` in `Chart.yaml` for each chart release. Run the **Helm chart** workflow
on `main` to package and publish the new version to GHCR.
