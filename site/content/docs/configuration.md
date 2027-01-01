+++
title = "Configuration"
description = "Every berglens setting, environment variable, exit code and HTTP API route, with defaults and the format of values in JSON."
weight = 30
[extra]
seo_title = "Configuration and HTTP API"
+++

Settings come from, in increasing precedence: built-in defaults, `berglens.toml` (or `--config`,
`BERGLENS_CONFIG`), `BERGLENS_*` environment variables, and flags. An unknown key in the file is an
error that says where it is (`berglens.toml:3:1: unknown field …`); an unknown `BERGLENS_*` variable is a
warning. Secrets come only from the environment or `*_file` paths.

```toml
[catalog]
url = "https://catalog.example/api/catalog"   # the part before /v1/
warehouse = "lake"
cache = "64MiB"                               # metadata and Parquet footers kept per credential; 0: off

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
spill = "2GiB"                                # temporary disk per query beyond memory; 0: none

[server]
listen = "0.0.0.0:7070"
max_concurrent = 8                            # HTTP, MCP and Flight SQL together; more wait
public_url = "https://lens.example.com"       # the address people use, when a proxy is in front
allowed_hosts = ["berglens"]                  # other names it is reached by: name or name:port
allowed_origins = []                          # other sites whose pages may call it

[metrics]
models = ["models/"]                          # *.ossie.yaml

[mcp]
enabled = true

[[mcp.servers]]                               # none: one server at /mcp
name = "ops"                                  # served at /mcp/ops
tools = ["check", "sql"]                      # metrics, check, sql
tables = ["sales.*"]                          # check_table and query_sql stay inside (* per level, ** any depth)
models = []                                   # metric tools and AGG() in SQL: these models (empty: all)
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
| `BERGLENS_LISTEN` | listen address, e.g. `0.0.0.0:7070` |
| `BERGLENS_PUBLIC_URL`, `BERGLENS_ALLOWED_HOSTS` | the names it answers to (hosts comma-separated) |
| `BERGLENS_LOG` | log filter, e.g. `info` |

Exit codes: `0` ok · `1` query or catalog error, blocking checks failed, or the data is not erased · `2`
configuration · `3` budget exceeded · `4` access refused, or a restriction cannot be applied.

## Who may call the server

Every route except `/healthz` and `/readyz` checks two headers, in every identity mode:

- **`Host`** must name this server: a loopback name, its listen address (any IP address when it
  listens on all), the host of `public_url`, or an entry of `allowed_hosts`.
- **`Origin`**, which browsers send, must be this server's own, `public_url`'s, or in
  `allowed_origins`. A request a browser marks as coming from another site is refused also without
  `Origin`; following a link to the UI is not.

Anything else gets `403`, and the detail names the setting to change. Clients that are not browsers
send no `Origin` and need nothing. berglens answers no CORS preflight: a page in `allowed_origins`
calls it through its own proxy.

## HTTP API

| | |
|---|---|
| `POST /v1/query` `{sql, params?}` | `{columns, rows, provenance, sql}`; [`params`](@/docs/sql.md#parameters) are the values of `$1` or `$name` |
| `GET /v1/tables?namespace=`, `GET /v1/tables/{namespace}/{table}` | visible tables; one table's facts |
| `GET /v1/metrics?model=`, `POST /v1/metrics/query`, `POST /v1/metrics/explain` | metrics |
| `GET /v1/quality/last-publishable?table=&depth=` | the newest snapshot of main that passes |
| `POST /v1/erasure` `{table, where}` | where rows matching a predicate are still readable |
| `GET /v1/products`, `GET /v1/products/{id}` | data products, with only the tables you can read |
| `POST /v1/quality/check` `{contract?, table?, ref?}`, `GET /v1/quality/verdict?table=&ref=` | data contracts; `ref` checks a branch, tag or snapshot. A check of everything leaves out tables the catalog hides from you and counts them in `hidden` |
| `/mcp`, `/.well-known/oauth-protected-resource` | MCP |
| `/ui/` | the UI |
| `GET /healthz`, `GET /readyz` | liveness, readiness |

The `/v1` routes and `/mcp` need a caller: `Authorization: Bearer …` in `direct` and `exchange`
mode (`direct` also takes none, for a catalog that asks for none).

Errors are RFC 9457 `application/problem+json` with the request id, also for a body or query string
berglens cannot read. A key it does not know is an error, never ignored: a mistyped `ref` does not
answer about `main`. `503` means every query slot stayed taken. A `POST` needs a JSON body and its
content type; `{}` checks every contract.

## Values in JSON

Over HTTP, MCP and `--format json`, a value arrives as the engine computed it:

| Type | JSON |
|---|---|
| decimals | string, every digit and the scale: `"12.50"` |
| integers | number; string beyond ±(2^53 − 1), where JavaScript and others would round |
| floats | number; `"NaN"`, `"Infinity"`, `"-Infinity"` |
| lists; structs and maps | array; object, by these same rules |
| dates, times, intervals | string, ISO 8601 style |
| binary | string, hexadecimal |

`columns` carries each column's type. HTTP and MCP rows are arrays in column order, so two columns may
share a name. `--format json` writes one object per row, `null`s included, and refuses a result with
two columns of one name: alias one, or use `--format csv`. CSV has its header also when no row
matched. Listings (`tables`, `metrics`, `check`, `erasure`, `products`) are `table` or `json`.
