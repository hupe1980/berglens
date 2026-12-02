+++
title = "Configuration"
description = "Every berglens setting: catalog, identity, budgets, server, metrics, MCP, Flight SQL, data contracts and lineage — in berglens.toml, environment variables and flags."
weight = 30
+++

Settings come from, in increasing precedence: built-in defaults, `berglens.toml` (or `--config`,
`BERGLENS_CONFIG`), `BERGLENS_*` environment variables, and flags. An unknown key in the file is an
error that names it. Secrets come only from the environment or `*_file` paths.

```toml
[catalog]
url = "https://catalog.example/api/catalog"   # the part before /v1/
warehouse = "lake"

[identity]
mode = "exchange"                             # direct | exchange | service
issuer = "https://sso.example/realms/data"
audience = "berglens"
client_id = "berglens"
client_secret_file = "/run/secrets/berglens"
exchange = { audience = "catalog" }

[budget]
rows = 10000
timeout = "30s"
memory = "512MiB"

[server]
listen = "0.0.0.0:7070"
max_concurrent = 8
allowed_hosts = ["lens.example.com"]          # Host names accepted on /mcp
allowed_origins = []                          # browser origins accepted on /mcp
public_url = "https://lens.example.com"

[metrics]
models = ["models/"]                          # *.ossie.yaml

[mcp]
enabled = true

[[mcp.servers]]                               # none: one server at /mcp
name = "ops"                                  # served at /mcp/ops
tools = ["check", "sql"]                      # metrics, check, sql
tables = ["sales.*"]                          # check_table and query_sql stay inside (* per level, ** any depth)
models = []                                   # metric tools: these models (empty: all)
scope = "berglens:ops"                        # required token scope (exchange identity only)
rows = 1000                                   # row cap below budget.rows

[flight]
listen = "127.0.0.1:32010"                    # unset: off

[quality]
contracts = ["contracts/"]                    # *.odcs.yaml
products = ["products/"]                      # *.odps.yaml (ODPS data products)
interval = "15m"                              # serve, service identity: changed tables and freshness SLAs

[telemetry]
listen = "127.0.0.1:9464"                     # Prometheus /metrics (unauthenticated); unset: off

[lineage]
jsonl = "/var/lib/berglens/lineage.jsonl"
url = "https://marquez.example/api/v1/lineage"
namespace = "berglens"
```

| Variable | Meaning |
|---|---|
| `BERGLENS_CATALOG`, `BERGLENS_WAREHOUSE` | catalog |
| `BERGLENS_TOKEN` | catalog token (`direct`), static service token, or the token to exchange (CLI) |
| `BERGLENS_IDENTITY` | identity mode |
| `BERGLENS_CLIENT_SECRET` | client secret for `exchange` / `service` |
| `BERGLENS_MODELS`, `BERGLENS_CONTRACTS`, `BERGLENS_PRODUCTS` | path lists (`:`-separated) |
| `BERGLENS_LINEAGE_TOKEN` | bearer token for the lineage receiver |
| `BERGLENS_LOG` | log filter, e.g. `info` |

Exit codes: `0` ok · `1` query or catalog error, or blocking checks failed · `2` configuration ·
`3` budget exceeded · `4` access refused, or a restriction cannot be applied.

## HTTP API

| | |
|---|---|
| `POST /v1/query` `{"sql"}` | `{columns, rows, provenance}` |
| `GET /v1/tables`, `GET /v1/tables/{namespace}/{table}` | visible tables; one table's facts |
| `GET /v1/metrics`, `POST /v1/metrics/query`, `POST /v1/metrics/explain` | metrics |
| `GET /v1/quality/last-publishable?table=&depth=` | the newest snapshot of main that passes |
| `POST /v1/erasure` `{table, where}` | where rows matching a predicate are still readable |
| `GET /v1/products`, `GET /v1/products/{id}` | data products, with only the tables you can read |
| `POST /v1/quality/check` `{contract?, table?, ref?}`, `GET /v1/quality/verdict?table=&ref=` | data contracts; `ref` checks a branch, tag or snapshot |
| `/mcp`, `/.well-known/oauth-protected-resource` | MCP |
| `/ui/` | the UI |
| `GET /healthz`, `GET /readyz` | liveness, readiness |

Errors are RFC 9457 `application/problem+json` with the request id.
