# 🔭 berglens

**Ask your Apache Iceberg lake — and get governed answers.**

berglens is a read-only lens over any Iceberg REST catalog: SQL, metrics defined once in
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

- 🔒 **It enforces what the catalog decides.** Since Iceberg 1.12, a REST catalog can give each caller
  a required row filter and column masks — and a reader that cannot apply them must refuse. berglens
  applies the filter and all nine masking actions inside its scan, before filters, joins, errors or
  `EXPLAIN` can see a raw value, and fails closed on anything it cannot apply.
- 🪪 **It reads as you.** Your catalog token, your SSO token exchanged for one (RFC 8693), or one
  service credential — never a shared superuser. Every catalog call carries a request id for the
  audit trail.
- 🧾 **Every answer shows its work:** the SQL that ran, the tables and snapshots read, the
  restrictions applied — from the executed plan, not the question's text.
- 🧮 **Measures in SQL.** `SELECT c.region, AGG(o.revenue) FROM shop.customers c JOIN shop.orders o …`:
  Ossie's relational interface, no double counting across joins. Checked against Apache Ossie's
  compliance cases: 42 of 43 exact, the last (a correlated subquery) refused, none wrong.
- 📊 **Metrics defined once.** Ask `total_revenue by region`; berglens follows Ossie's semantics —
  the model's joins, no double counting, no lost rows — and answers an ambiguous question with the
  spec's error code instead of a guess. Questions an owner verified come first, and their answers
  say so.
- 🤖 **Agents, safely.** MCP servers you define in config, each a few tools bound to models or
  tables: `list_metrics`, `search`, `explain`, `query_metric`, `check_table` (is this table fresh
  and sound?), and raw SQL on its own server. Each agent sees only the tools and tables its user
  can reach. Edits to models and contracts go live without a restart. In hosts with MCP Apps
  (Claude, ChatGPT, VS Code), answers render as the same table, mark and provenance you see in the UI. Raw SQL only with its own scope. No language model inside.
- ✅ **Contracts as tests, results as lineage.** `berglens check` runs your ODCS rules and fails CI on
  a blocking failure, and `--ref audit` checks a branch before you publish it (write-audit-publish).
  Freshness SLAs and row-count changes come from Iceberg's own snapshot history. Every run is an
  OpenLineage event.
- ⏳ **Branches, tags, time travel.** `select … from sales."orders@audit"` reads any ref or snapshot
  under the same restrictions. On unrestricted tables, filters prune files before they are read.
- 📦 **Data products.** ODPS products with their owner, purpose, support channels, and the tables
  behind each output port, checked against their contracts. A failing table tells its owner, in
  their channel, once. For people in the UI, for agents over MCP.
- 🧹 **Erasure you can prove.** `berglens erasure --where "customer_id = 'C1'"` shows every retained
  snapshot, branch and tag that still holds a subject's rows, and when expiry can remove them.
- 🛰️ **Arrow Flight SQL** for ADBC, pandas, Polars and BI tools. One binary, any REST catalog.

[![An analyst's answer: only EU rows, emails masked, cards showing the last four digits](https://raw.githubusercontent.com/hupe1980/berglens/main/site/static/screenshots/ask-restricted.webp)](https://raw.githubusercontent.com/hupe1980/berglens/main/site/static/screenshots/ask-restricted.webp)

<sub>The same table seen by an analyst: rows filtered on region, emails masked, cards showing the last four digits — enforced by berglens, decided by the catalog.</sub>

## 🚀 Quick start

```bash
cargo install berglens

export BERGLENS_CATALOG=https://catalog.example/api/catalog
export BERGLENS_TOKEN=…                                      # your token for the catalog

berglens tables                                              # 🔒 marks restricted tables
berglens query "select region, count(*) from sales.orders group by region"
berglens serve && open http://127.0.0.1:7070/ui/            # the UI: Ask, Tables, Products, Health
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

berglens metric total_revenue --by customers.region --where "customers.segment = 'SMB'"
berglens check                          # exit 1 when a blocking rule fails
berglens check --ref audit              # the staged branch, before it is published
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
| [Configuration](https://hupe1980.github.io/berglens/docs/configuration/) | every setting, the HTTP API, exit codes |
| [Operating](https://hupe1980.github.io/berglens/docs/operating/) | Prometheus/OTel metrics, alert rules, health, logs |
| [Security model](https://hupe1980.github.io/berglens/docs/security/) | what is guaranteed, and how |

## 🛠️ Develop

```bash
just ci        # fmt, clippy, tests, dependency gate, package
just ui        # build the UI into ui/dist (Node 24); the binary embeds it
just shots     # documentation screenshots from a real server over the example lake
just site      # the docs site at http://127.0.0.1:1111
```

The test suite is hermetic: an in-process Iceberg REST catalog, identity provider and file server
over real Iceberg tables — no containers.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.
