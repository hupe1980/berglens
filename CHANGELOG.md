# Changelog

Notable changes to berglens. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Before 1.0, a
minor version may break.

## [0.1.0] — 2026-12-03

The first release: a read-only lens over any Iceberg REST catalog.

### Added

- **Governed SQL** (`berglens query`, `POST /v1/query`): client- or server-side planning, deletes and
  deletion vectors, branches, tags and time travel, file pruning, budgets, provenance from the
  executed plan.
- **Read restrictions** (Iceberg 1.12): the row filter and all nine projection actions, fail-closed.
- **Identity:** `direct`, `exchange` (RFC 8693) and `service`; request ids and W3C trace context on
  every catalog call.
- **Metrics** from Apache Ossie models: wide-table queries with all 17 error codes, verified
  queries, and measures in SQL (`AGG()`), all 43 relational compliance cases exact.
- **MCP:** servers defined in config, metric tools, `check_table`, scope-gated `query_sql`,
  protected-resource metadata, MCP Apps views.
- **Data contracts** (ODCS 3.2): rules, freshness, frequency and retention SLAs, row-count change,
  the verdict API, branch checks before publishing, last publishable snapshot, scheduler,
  OpenLineage events.
- **Data products** (ODPS 1.1): owners, ports, tables and their checks; owner notices on failure.
- **Erasure check** across retained snapshots, branches and tags, with expiry estimates.
- **Arrow Flight SQL**, Prometheus metrics, and the web UI: Ask, Tables, a table's page, Products,
  Health.
- **Distribution:** static Linux binaries (x86_64, arm64), macOS arm64, `brew install
  hupe1980/tap/berglens`, `ghcr.io/hupe1980/berglens`, `cargo install berglens`.

[0.1.0]: https://github.com/hupe1980/berglens/releases/tag/v0.1.0
