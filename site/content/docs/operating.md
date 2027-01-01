+++
title = "Operating berglens"
description = "Run berglens in production: container image, host names, health probes, logs, Prometheus and OpenTelemetry metrics, and alert rules."
weight = 31
[extra]
seo_title = "Production: deploy, monitor and alert"
+++

## Container image

```bash
docker run --rm -p 7070:7070 \
  -e BERGLENS_CATALOG=https://catalog.example/api/catalog \
  -e BERGLENS_IDENTITY=exchange \
  -v "$PWD/berglens.toml:/etc/berglens/berglens.toml:ro" \
  ghcr.io/hupe1980/berglens:latest
```

The image holds the release's static binaries on a distroless base, runs as `nonroot`, for amd64
and arm64. Tags: `<version>`, `<major>.<minor>`, `latest` (never a pre-release). It runs
`serve` with `BERGLENS_LISTEN=0.0.0.0:7070`, which needs an identity mode (see
[Identity](@/docs/identity.md)).
Mount `berglens.toml` and its `models/`, `contracts/`, `products/` in `/etc/berglens`. Ports: 7070
(HTTP, UI, MCP), 32010 (Flight SQL), 9464 (`/metrics`), each only when configured. An address that is
taken stops the start.

**Say which names it answers to.** A request for a host berglens does not know is refused with `403`
and the setting to change, so a page that points its own name at your server reads nothing.
Loopback names and IP addresses of the container work as they are. For anything else:

| Reached as | Set |
|---|---|
| `https://lens.example.com`, through a proxy or ingress | `BERGLENS_PUBLIC_URL=https://lens.example.com` |
| `http://berglens:7070`, from another container or pod | `BERGLENS_ALLOWED_HOSTS=berglens` (several: comma-separated) |

`public_url` also covers a proxy that sends its upstream's name as `Host`, once that name is in
`BERGLENS_ALLOWED_HOSTS`. `/healthz` and `/readyz` answer under any name, for probes.

`SIGTERM` (`docker stop`, a pod's end) and Ctrl-C stop berglens cleanly: it takes no new HTTP
requests, answers the ones running, and exits. A request waits for its turn at most `budget.timeout`, then
runs at most `budget.timeout`, so give the container twice that.

**When it is full.** `server.max_concurrent` requests run at once; more wait. One that waited
`budget.timeout` in vain gets `503` (`busy`): raise the limit, or add an instance. A Flight SQL client
that stops reading gives its place back when its time is up.

## Metrics

```toml
[telemetry]
listen = "127.0.0.1:9464"      # GET /metrics, Prometheus text format
```

The endpoint serves the Prometheus text format, so Prometheus can scrape it directly, and so can
the OpenTelemetry Collector (with its `prometheus` receiver). It is unauthenticated, as metrics
endpoints usually are: bind it to a private address. It never contains query text, identities or
values, only counts, durations, contracted table names and verdicts.

| Series | Type | Meaning |
|---|---|---|
| `berglens_queries_total{outcome}` | counter | queries by `ok`, `error` or `refused` (SQL, metrics and checks alike) |
| `berglens_query_duration_seconds` | histogram | wall-clock time per query, catalog calls included |
| `berglens_rows_returned_total`, `berglens_files_read_total`, `berglens_bytes_read_total` | counter | what queries returned and read |
| `berglens_checks_total{verdict}` | counter | contract reports: `publishable` or `not_publishable` |
| `berglens_table_publishable{table,contract}` | gauge | 1 if the table's current snapshot passed at its last check |
| `berglens_notices_total{outcome}` | counter | [owner notices](@/docs/products.md#telling-the-owner): `sent` or `failed` |
| `berglens_definition_reloads_total{outcome}` | counter | reloads of models, contracts and products: `ok` or `failed` |
| `berglens_build_info{version}` | gauge | the running version |

`berglens_table_publishable` is set only by checks that describe the table itself: the table loaded,
under no restrictions, at its current snapshot. A restricted caller's view, a caller who cannot see
the table, and a check of a branch never change it. With the
[scheduler](@/docs/quality.md#scheduled-checks-and-lineage) running, it is a table-health signal to
alert on:

{% raw %}
```yaml
groups:
  - name: berglens
    rules:
      - alert: TableNotPublishable
        expr: berglens_table_publishable == 0
        for: 15m
        annotations:
          summary: "{{ $labels.table }} fails {{ $labels.contract }}"
      - alert: DefinitionsNotReloaded
        expr: increase(berglens_definition_reloads_total{outcome="failed"}[10m]) > 0
      - alert: SlowQueries
        expr: histogram_quantile(0.95, rate(berglens_query_duration_seconds_bucket[5m])) > 10
```
{% endraw %}

## Health

`GET /healthz` answers when the process is up; `GET /readyz` once the catalog has answered. Use
them for liveness and readiness probes.

## Logs

berglens logs to stderr through `tracing` (`BERGLENS_LOG=info`; default `warn`). Every request carries its
request id, the same id the catalog receives in `X-Request-Id`, so a log line joins to the
catalog's audit trail.
