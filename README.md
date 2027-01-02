# 🔭 berglens

**Ask your Apache Iceberg lake — and get governed answers.**

berglens is a read-only query layer over any Iceberg REST catalog: SQL, metrics defined once in
[Apache Ossie](https://github.com/apache/ossie), [ODCS](https://bitol-io.github.io/open-data-contract-standard/)
data-contract checks, and an [MCP](https://modelcontextprotocol.io/) server for AI agents. Every
answer runs as the person asking, honours the catalog's row filters and column masks, and shows
what it read. It never writes your tables.

[![crates.io](https://img.shields.io/crates/v/berglens.svg)](https://crates.io/crates/berglens)
[![docs](https://img.shields.io/badge/docs-hupe1980.github.io%2Fberglens-1f5fd6)](https://hupe1980.github.io/berglens/)
[![license](https://img.shields.io/badge/license-Apache--2.0%20OR%20MIT-blue)](#license)

[![berglens answering the verified question "SMB revenue and returns by region": the verified mark, a table, bars, the tables read and the policy applied](https://raw.githubusercontent.com/hupe1980/berglens/main/site/static/screenshots/ask.webp)](https://raw.githubusercontent.com/hupe1980/berglens/main/site/static/screenshots/ask.webp)

📖 **[Documentation](https://hupe1980.github.io/berglens/)** · [Getting started](https://hupe1980.github.io/berglens/docs/getting-started/) · [The UI](https://hupe1980.github.io/berglens/docs/ui/) · [MCP](https://hupe1980.github.io/berglens/docs/mcp/)

## ✨ Why berglens

- 🔒 **Enforces what the catalog decides.** The catalog's row filter and all nine column-masking
  actions (Iceberg 1.12) are applied inside the scan; anything that cannot be applied is refused.
- 🪪 **Reads as you.** Your catalog token, your SSO token exchanged for one (RFC 8693), or one
  service credential — never a shared superuser. Every catalog call carries a request id.
- 🧾 **Shows its work.** The SQL that ran, the tables and snapshots read and the restrictions
  applied, taken from the executed plan.
- 📊 **Metrics defined once.** [Apache Ossie](https://github.com/apache/ossie) semantics: the
  model's joins, no double counting, an error code instead of a guess. Verified answers say so.
- 🧮 **Measures in SQL.** `SELECT c.region, AGG(o.revenue) FROM shop.customers c JOIN shop.orders o …`
  — all 43 of Ossie's relational compliance cases exact.
- 🤖 **Agents, safely.** MCP servers defined in config, each binding a few tools to models or
  tables; raw SQL needs its own scope. In MCP Apps hosts, answers render as in the UI. No language
  model inside.
- ✅ **Contracts as tests.** `berglens check` runs ODCS rules, fails CI on a blocking failure and
  checks a branch before it is published. Results go out as OpenLineage events.
- ⏳ **Branches, tags, time travel** under the same restrictions: `from sales."orders@audit"`.
- 📦 **Data products.** ODPS products with owners and ports, checked against their contracts; a
  failing table notifies its owner once.
- 🧹 **Erasure you can prove.** Which retained snapshots, branches and tags still hold a
  subject's rows, and when expiry can remove them.
- ⚡ **Skips what cannot match.** Files, row groups and pages; metadata stays in memory between
  queries, restrictions never.
- 🛰️ **Arrow Flight SQL** for ADBC, pandas, Polars and BI tools.

[![An analyst's answer: only EU rows, emails masked, cards showing the last four digits](https://raw.githubusercontent.com/hupe1980/berglens/main/site/static/screenshots/ask-restricted.webp)](https://raw.githubusercontent.com/hupe1980/berglens/main/site/static/screenshots/ask-restricted.webp)

<sub>The same table seen by an analyst: rows filtered on region, emails masked, cards showing the last four digits — enforced by berglens, decided by the catalog.</sub>

## 🚀 Quick start

```bash
brew install hupe1980/tap/berglens                           # or: cargo install berglens (needs protoc)

export BERGLENS_CATALOG=https://catalog.example/api/catalog
export BERGLENS_TOKEN=…                                      # your token for the catalog

berglens tables                                              # 🔒 marks restricted tables
berglens query "select region, count(*) from sales.orders group by region"
berglens serve                                               # the UI at http://127.0.0.1:7070/ui/
```

```text
+--------+----------+
| region | count(*) |
+--------+----------+
| EU     | 5        |
+--------+----------+
 1 row · 41 ms · 1 file read · 6.2 KiB
 sales.orders @ 6512379044   🔒 rows filtered on region · email masked (mask-alphanum)
 identity direct · planning server · request 019ad3c2-…
```

Metrics and contracts:

```bash
export BERGLENS_MODELS=models/          # Apache Ossie models: *.ossie.yaml
export BERGLENS_CONTRACTS=contracts/    # ODCS contracts: *.odcs.yaml

berglens metric orders.total_revenue --by customers.region --where "customers.segment = 'SMB'"
berglens check                                           # exit 1 when a blocking rule fails
berglens check --table sales.events --ref audit          # the staged branch, before it is published
berglens check --table sales.events --last-publishable   # main is broken: what to read instead
```

For an agent, run `berglens serve --identity exchange` and point the MCP client at
`https://<host>/mcp`.

[![Health: every contracted table checked now — broken first, with freshness and volume change](https://raw.githubusercontent.com/hupe1980/berglens/main/site/static/screenshots/health.webp)](https://raw.githubusercontent.com/hupe1980/berglens/main/site/static/screenshots/health.webp)

[![The table page: snapshot, policy for you, retention, schema with masked columns, contract results and lineage](https://raw.githubusercontent.com/hupe1980/berglens/main/site/static/screenshots/table.webp)](https://raw.githubusercontent.com/hupe1980/berglens/main/site/static/screenshots/table.webp)

## 📚 Learn more

| | |
|---|---|
| [Read restrictions](https://hupe1980.github.io/berglens/docs/restrictions/) | the nine actions, where they apply, when berglens refuses |
| [Identity](https://hupe1980.github.io/berglens/docs/identity/) | `direct`, `exchange`, `service`; audit correlation |
| [Metrics](https://hupe1980.github.io/berglens/docs/metrics/) | Ossie models, the question grammar, error codes |
| [MCP](https://hupe1980.github.io/berglens/docs/mcp/) | tools, scopes, connecting an agent |
| [SQL and provenance](https://hupe1980.github.io/berglens/docs/sql/) | branches, tags, time travel, pruning, budgets |
| [Data contracts](https://hupe1980.github.io/berglens/docs/quality/) | rules, verdict API, write-audit-publish, OpenLineage |
| [Data products](https://hupe1980.github.io/berglens/docs/products/) | ODPS products, owners, ports and their tables |
| [Erasure check](https://hupe1980.github.io/berglens/docs/erasure/) | where deleted rows are still readable, and until when |
| [Flight SQL and Grafana](https://hupe1980.github.io/berglens/docs/flight-grafana/) | ADBC, pandas, dashboards |
| [Embedding](https://hupe1980.github.io/berglens/docs/embedding/) | the Rust library: bound parameters, table names, fast lookups |
| [Configuration](https://hupe1980.github.io/berglens/docs/configuration/) | every setting, the HTTP API, exit codes |
| [Operating](https://hupe1980.github.io/berglens/docs/operating/) | the container image, Prometheus/OTel metrics, alert rules, health, logs |
| [Security model](https://hupe1980.github.io/berglens/docs/security/) | what is guaranteed, and how |

## 🛠️ Develop

```bash
just ci           # fmt, clippy, tests, dependency gate, package
just ui           # build the UI into ui/dist (Node 24); the binary embeds it
just shots        # documentation screenshots from a real server over the example lake
just site         # the docs site at http://127.0.0.1:1111
just pre-release  # what a release verifies: the gate, then the crate with its UI
just image        # the container image, built the way the release builds it
```

A `v<version>` tag matching `Cargo.toml` releases: static binaries, the image on GHCR, the crate,
the GitHub release and the Homebrew formula, in that order (`.github/workflows/release.yml`).

The test suite is hermetic: an in-process Iceberg REST catalog, identity provider and file server
over real Iceberg tables — no containers.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.
