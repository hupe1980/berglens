# 🔭 berglens

**A read-only lens onto Apache Iceberg.** Point it at any Iceberg REST catalog and ask SQL —
from the terminal, over HTTP, and soon from agents (MCP), BI tools (Postgres wire, Flight SQL)
and a two-page console. Every answer runs under the caller's own catalog identity, honours the
catalog's row filters and column masks, and tells you what it read.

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
- ⏱️ **Budgets.** Row, time and memory limits per query, with messages that say which one and how
  to raise it.
- 🧱 **Standalone.** One binary, any Iceberg REST catalog, no other service. Deletes and deletion
  vectors applied; read-only SQL enforced.

## 🚀 Quick start

```sh
cargo install berglens

# One-shot SQL
berglens query --catalog http://127.0.0.1:8181 "select count(*) from ns.events"
berglens query --format json "select * from ns.events limit 10" | jq .   # rows on stdout, provenance on stderr
berglens tables                                                           # 🔒 marks restricted tables

# As a service
berglens serve --catalog https://catalog.example --identity exchange
curl -s localhost:7070/v1/query -H "authorization: Bearer $TOKEN" -d '{"sql":"select 1"}'
```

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
```

| Env | Meaning |
|---|---|
| `BERGLENS_CATALOG` | catalog URL |
| `BERGLENS_TOKEN` | catalog token (`direct`) or static service token |
| `BERGLENS_IDENTITY` | identity mode |
| `BERGLENS_CLIENT_SECRET` | client secret for `exchange` / `service` |
| `BERGLENS_LOG` | log filter, e.g. `info` |

Exit codes: `0` ok · `1` query or catalog error · `2` configuration · `3` budget exceeded ·
`4` access refused or a restriction cannot be applied.

## 🌐 HTTP API

| | |
|---|---|
| `POST /v1/query` `{"sql": "…"}` | `{columns, rows, provenance}` |
| `GET /v1/tables?namespace=a.b` | visible tables, restricted ones marked |
| `GET /healthz`, `GET /readyz` | liveness, readiness |

Errors are RFC 9457 `application/problem+json` with the request id.

## 🗺️ Roadmap

Metrics compiled from Apache Ossie semantic models · an MCP server for agents · Postgres wire and
Arrow Flight SQL · data-contract (ODCS) quality checks with OpenLineage results · a two-page
console (a question, a table).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.
