# 🔭 berglens

**A read-only lens onto Apache Iceberg.** Point it at any Iceberg REST catalog and ask —
in SQL or by metric name — from the terminal, over HTTP, or from an AI agent over MCP. Every answer
runs under the caller's own catalog identity, honours the catalog's row filters and column masks,
and tells you what it read.

It looks; it never writes your tables.

```console
$ export BERGLENS_TOKEN=…                       # your catalog token
$ berglens query --catalog https://catalog.example/api/catalog \
    "select region, count(*) from sales.orders group by region"
+--------+----------+
| region | count(*) |
+--------+----------+
| EU     | 5        |
+--------+----------+
 1 row · 41 ms · 1 file · 6.2 KiB read
 sales.orders @ 6512379044   🔒 rows filtered on region · email masked (mask-alphanum)
 identity direct · planning server · request 019ad3c2-…
```

## ✨ Why berglens

- 🔒 **Honours read restrictions — the first Rust engine that does.** The Iceberg REST spec lets a
  catalog return a required row filter and column masks per caller. berglens applies all nine
  mask actions and the row filter *inside* its scan, before any of your SQL can see a value, and
  fails the query if it cannot apply one. No raw value can leak through filters, joins, sorting,
  errors, `EXPLAIN` or table statistics.
- 🪪 **Your identity, not a shared superuser.** Three explicit modes: forward your catalog token
  (`direct`), exchange your SSO token for a catalog token via RFC 8693 (`exchange`), or one
  service credential (`service`). Every catalog call carries a request id and W3C trace context,
  so it joins your catalog's audit trail.
- 🧾 **Provenance with every answer** — tables and snapshots read, restrictions applied, files and
  bytes read, identity and planning mode — taken from the executed plan, not the SQL text.
- 🛰️ **Server-side planning and pre-signed files.** When a catalog requires it, berglens asks the
  catalog for the scan plan and reads only the files it returns — never with ambient credentials.
- 📊 **Governed metrics (Apache Ossie).** Define metrics once in an [Ossie](https://github.com/apache/ossie)
  semantic model; ask `orders.total_revenue by customers.region`. berglens implements Ossie's
  wide-table semantics: it picks the joins, never double-counts, keeps unmatched rows in a NULL group,
  and refuses ambiguous questions with the spec's error codes (`E_AMBIGUOUS_PATH`, …) and a remedy.
- 🤖 **An MCP server for agents.** `list_metrics`, `search` (names, synonyms *and* values like
  “Germany”), `explain`, `query_metric` — and `query_sql` only for callers with the `berglens:sql`
  scope. Every tool call runs under the user's identity, within budgets, with provenance.
- ⏱️ **Budgets.** Row, time and memory limits per query, with messages that say which one and how
  to raise it.
- ✅ **Data contracts as tests (ODCS 3.2).** `berglens check` runs every rule of your contracts —
  `required`, `unique`, `nullValues`, `invalidValues`, `duplicateValues`, `rowCount`, custom SQL —
  against the lake and fails CI when a blocking rule fails. Row counts come from snapshot metadata
  when that is exact; `GET /v1/quality/verdict` tells a pipeline whether a snapshot is publishable.
- 🧬 **OpenLineage out of the box.** Every check run is an OpenLineage event with
  `dataQualityAssertions` and the snapshot as dataset version — to a JSON-lines file or any
  receiver (Marquez, DataHub, OpenMetadata).
- 🛰️ **Arrow Flight SQL** for ADBC, pandas, Polars and BI tools — per-call identity, same rules.
- 🧱 **Standalone.** One binary, any Iceberg REST catalog, no other service. Deletes and deletion
  vectors applied; read-only SQL enforced.

## 🚀 Quick start

```sh
cargo install berglens

# One-shot SQL
berglens query --catalog http://127.0.0.1:8181 "select count(*) from ns.events"
berglens query --format json "select * from ns.events limit 10" | jq .   # rows on stdout, provenance on stderr
berglens tables                                                           # 🔒 marks restricted tables

# Metrics from an Ossie model
export BERGLENS_MODELS=models/                       # loads models/**/*.ossie.yaml
berglens metrics
berglens metric orders.total_revenue --by customers.region --where "customers.segment = 'SMB'"
berglens metric revenue_per_customer --explain       # the SQL it lowers to

# As a service (HTTP + MCP)
berglens serve --catalog https://catalog.example --identity exchange
curl -s localhost:7070/v1/query -H "authorization: Bearer $TOKEN" -d '{"sql":"select 1"}'
```

## ✅ Data contracts

```console
$ BERGLENS_CONTRACTS=contracts/ berglens check
📋 orders-contract · sales.orders @ 6512379044   ❌ not publishable
   ✅ orders.rows                 rowCount        10 (expected between 5 and 20) (metadata)
   ✅ orders.id.required          nullValues      0 (expected = 0)
   ⚠️  orders.region.eu_only      invalidValues   50 (expected ≤ 10)
   ❌ orders.region.duplicates    duplicateValues 8 (expected = 0)
$ echo $?
1
```

Contracts are [ODCS](https://bitol-io.github.io/open-data-contract-standard/) files (`*.odcs.yaml`);
an `iceberg` server's `namespace` plus the object's `physicalName` (or `name`) names the table.
Failures block unless `severity` is `warning`/`info`/`low`. `text` and `custom` rules are reported
as skipped; a rule that cannot be evaluated is an error, never a pass. With `--identity service` and
`quality.interval = "15m"`, `serve` re-checks each table when its snapshot changes and emits the
results as OpenLineage (`[lineage] jsonl = "…"`, `url = "https://…/api/v1/lineage"`, token in
`BERGLENS_LINEAGE_TOKEN`).

## 🤖 MCP

`serve` exposes a stateless MCP endpoint at `/mcp` (protocol 2026-07-28) when the identity mode is
`exchange` or `service` — never `direct`, because MCP forbids passing a client's token through.
Unauthenticated requests get `401` with a `WWW-Authenticate` pointing at
`/.well-known/oauth-protected-resource`; requests from browser origins not listed in
`server.allowed_origins` are refused.

| Tool | What it does |
|---|---|
| `list_metrics` | Metrics and the dimensions each can be grouped by |
| `search` | Metrics and fields by name, description or synonym; dimension values containing the text |
| `explain` | The SQL a metric query lowers to, and any assumptions |
| `query_metric` | Rows + provenance for `{dimensions, metrics, filter}` |
| `query_sql` | Read-only SQL — only with scope `berglens:sql` (or `mcp.sql = true` in service mode) |

`serve` refuses a non-loopback address until you choose an identity mode.

## ⚙️ Configuration

Defaults < `berglens.toml` < `BERGLENS_*` environment < flags. Secrets come only from the
environment or `*_file` paths.

```toml
[catalog]
url = "https://catalog.example/api/catalog"
warehouse = "lake"

[identity]
mode = "exchange"                 # direct | exchange | service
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
allowed_hosts = ["lens.example.com"]       # Host names accepted on /mcp
allowed_origins = []                       # browser origins accepted on /mcp
public_url = "https://lens.example.com"

[flight]
listen = "127.0.0.1:32010"                 # Arrow Flight SQL; unset = off

[quality]
contracts = ["contracts/"]                 # files, or directories scanned for *.odcs.yaml
interval = "15m"                           # serve: re-check on new snapshots (service identity)

[lineage]
jsonl = "/var/lib/berglens/lineage.jsonl"
url = "https://marquez.example/api/v1/lineage"

[metrics]
models = ["models/"]                       # files, or directories scanned for *.ossie.yaml

[mcp]
enabled = true
sql = false                                # service mode: offer query_sql
```

| Env | Meaning |
|---|---|
| `BERGLENS_CATALOG` | catalog URL |
| `BERGLENS_TOKEN` | catalog token (`direct`) or static service token |
| `BERGLENS_IDENTITY` | identity mode |
| `BERGLENS_CLIENT_SECRET` | client secret for `exchange` / `service` |
| `BERGLENS_MODELS` | Ossie model paths (`:`-separated) |
| `BERGLENS_CONTRACTS` | ODCS contract paths (`:`-separated) |
| `BERGLENS_LINEAGE_TOKEN` | bearer token for the lineage receiver |
| `BERGLENS_LOG` | log filter, e.g. `info` |

Exit codes: `0` ok · `1` query or catalog error, or blocking checks failed · `2` configuration · `3` budget exceeded ·
`4` access refused or a restriction cannot be applied.

## 🛰️ Arrow Flight SQL (notebooks, pandas, Polars, BI)

Turn it on with `[flight] listen = "127.0.0.1:32010"`. Each call carries `authorization: Bearer …`
and gets its own governed session — same identity modes, restrictions, read-only SQL and budgets
(a result larger than `budget.rows` fails the call; add `LIMIT`).

```python
import adbc_driver_flightsql.dbapi as flight_sql

conn = flight_sql.connect(
    "grpc://127.0.0.1:32010",
    db_kwargs={"adbc.flight.sql.authorization_header": f"Bearer {token}"},
)
df = conn.cursor().execute("select region, sum(amount) from sales.orders group by 1").fetch_df()
```

## 📈 Grafana

Use the [Infinity](https://grafana.com/grafana/plugins/yesoreyeram-infinity-datasource/) data source
against the HTTP API — no plugin of our own, the caller's token decides what each panel can see:

- **URL** `http://berglens:7070/v1/query`, **Method** `POST`, **Body** `{"sql": "select date_trunc('hour', ts) as time, count(*) as n from app.events group by 1 order by 1"}`
- **Headers** `Authorization: Bearer ${__user.token}` (or a service token), **Root/Rows** `rows`, **Columns** from `columns`.

A native Postgres-wire endpoint is on the roadmap.

## 🌐 HTTP API

| | |
|---|---|
| `POST /v1/query` `{"sql": "…"}` | `{columns, rows, provenance}` |
| `GET /v1/tables?namespace=a.b` | visible tables, restricted ones marked |
| `GET /v1/metrics` | metrics and their dimensions |
| `POST /v1/metrics/query` `{"dimensions": […], "metrics": […], "filter": "…"}` | `{columns, rows, provenance, sql}` |
| `POST /v1/metrics/explain` | the lowering, without running it |
| `POST /v1/quality/check` `{"contract"?, "table"?}` | quality reports |
| `GET /v1/quality/verdict?table=ns.t` | `{publishable, snapshot_id, failed}` |
| `GET /healthz`, `GET /readyz` | liveness, readiness |

Errors are RFC 9457 `application/problem+json` with the request id.

## 🗺️ Roadmap

A two-page console (a question, a table) · Postgres wire · Ossie Layer 2 (`AGG()` in SQL) ·
quality on write-audit-publish branches · anomaly checks from result history.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.
