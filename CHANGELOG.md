# Changelog

Notable changes to berglens. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Before 1.0, a
minor version may break.

## [0.2.0] — 2026-12-26

0.1.0 could give wrong answers without an error. Upgrade, above all where tables carry read
restrictions, contracts decide a publish, or browsers can reach the server.

### Breaking

- **Server:** requests for an unknown `Host` or from another site's page are refused on every route.
  Behind a proxy or under a container name, set `server.public_url` or `server.allowed_hosts`.
- **HTTP and MCP:** an unknown key in a request is an error. Decimals and integers beyond 2^53 arrive
  as strings. Metric routes need a caller.
- **MCP:** `last_publishable` is a tool of its own, no longer an argument of `check_table`. A server
  whose `models` or `tables` would limit none of its tools does not start.
- **CLI:** `tables`, `metrics`, `check`, `erasure` and `products` print `table` or `json`; `csv` is for
  `query`.
- **Metrics:** `/` keeps the fraction, as Ossie defines it. Primary keys and relationship columns name
  fields; an unknown name stops the load. Unsupported CTE clauses, and joins over a primary key masked
  for the caller, are refused.
- **Contracts:** a comparison or list of values that cannot be read, a valid value the column cannot
  hold, and a rule on a column masked for the caller are errors.
- **Library:** `Lens::query` takes `impl Into<Statement>` (a `&str` still works); `Config::from_toml`
  returns `berglens::Error`; `flight::serve` takes a bound listener; `output::rows_json` is
  `output::answer_json`.

### Added

- **Bound parameters** (`$1`, `$name`) in the library, over HTTP (`params`) and on the command line
  (`--params`). `table_name` and each listed table's `sql` give exact, quoted names.
- **Metadata cache:** metadata files and Parquet footers stay in memory per credential
  (`catalog.cache`). Restrictions, credentials, plans and results are never reused.
- **Pruning:** filters skip pages inside a row group, large files are read on all cores, and the
  catalog's row filter skips files on restricted tables.
- `Lens::sql` runs SQL with measures.
- `budget.spill` limits a query's temporary disk.
- `BERGLENS_LISTEN`, `BERGLENS_PUBLIC_URL`, `BERGLENS_ALLOWED_HOSTS`; a warning for unknown
  `BERGLENS_*` variables; configuration errors with line and column.
- `SIGTERM` stops the server cleanly; an address that is taken stops the start.

### Fixed

- **Security:** `serde_json` 1.0.157, for RUSTSEC-2026-0650: crafted JSON from a caller could overflow the
  stack in 0.1.0.
- **Restrictions:** filters compare as Iceberg does (`!=` keeps rows without a value); masks and filters
  follow field ids through renames; a file without field ids is refused unless a name mapping covers
  it; the table page hides whole-table counts from restricted callers.
- **Reads:** partition values missing from files are filled in under server planning; branches use the
  table's current schema; columns with a widened type or a default no longer skip matching files.
- **Time travel:** restricted tables open at snapshots older than the last schema change, with the
  current columns.
- **Memory:** large sorts finish on many cores instead of failing; results count against
  `budget.memory`.
- **Listing:** one namespace the caller may not list no longer hides the others; long lists are
  requested in pages.
- **Erasure:** never reported complete while delete files remain or their number is unknown.
- **Contracts:** the last-publishable walk ignores freshness rules and stops when a blocking rule cannot
  run; row-count change looks past compactions; timestamps in the future are not fresh; listed numbers
  compare as numbers.
- **Scheduler:** starts before the first contract exists, checks a changed contract at once and repeats
  failed notices. Lineage describes only complete, unrestricted runs.
- **Identity:** withdrawn signing keys stop working within ten minutes; exchanged tokens are reused for
  at most five.
- `server.max_concurrent` covers HTTP, MCP and Flight SQL together.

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

[0.2.0]: https://github.com/hupe1980/berglens/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/hupe1980/berglens/releases/tag/v0.1.0
