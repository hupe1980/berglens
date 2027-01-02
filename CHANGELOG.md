# Changelog

Notable changes to berglens. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Before 1.0, a
minor version may break.

## [0.4.0] — 2027-01-02

**Security: upgrade if your catalog plans scans (`scan-planning-mode: server`).** A table dropped and created
again while a query was being planned was read under the old table's restrictions. Such a query now
fails, unless the table has no UUID (possible in format v1). All earlier versions are affected.

### Breaking

- **Provenance:** a table and a branch of it at the same snapshot are two entries of `tables`. The second
  ref used to be dropped.
- **Library:** `TableRead`, `LastPublishable` and `Erasure` have a new public field, `table_uuid`.

### Added

- **Table UUID** in provenance (`tables[].table_uuid`), the last publishable snapshot, erasure results, owner
  notices and the UI: it tells a recreated table from the one you expect, even at the same snapshot id.

### Fixed

- **Server-side planning:** the table is loaded again after planning, one more metadata request per scan.
- **Checks**, the erasure check and the last publishable snapshot never count rows of a table that replaced the
  checked one while they ran.
- **Scheduled checks and owner notices** treat a recreated table as new.

## [0.3.0] — 2027-01-01

**Security: upgrade if your catalog returns column masks.** A mask could land on the wrong column. On a
table whose columns had been renamed and reordered, older files were matched by position instead of
field id, and the protected values were readable under another name. 0.1.0 and 0.2.0 are affected.

### Breaking

- **Contracts:** `id` and `version` are required and may not repeat. `check --contract` takes the id. A
  `sql` rule names its table as `{object}` or `{table}` and returns exactly one value.
- **Reports and verdicts:** `coverage` (`none`, `restricted`, `table`) replaces `restricted`.
- **Products:** `contract_status` replaces `contract_loaded` on output ports.
- **Metrics:** a dataset metric that is not one value per group stops the model load. SQL with measures
  refuses clauses it used to ignore: modifiers on `AGG()`, pipe operators, column lists and
  `TABLESAMPLE` on model relations, a nested `WITH` reusing an outer name, more than 64 grouping sets.
- **OpenLineage:** `dataQualityAssertions` (facet 1-2-0) moves to `inputFacets`, with a `status` for every
  rule. The table page no longer counts the results of runs recorded before.
- **HTTP:** a full server answers `503` instead of `408`. A check of every contract leaves out tables the
  catalog hides from the caller and counts them in `hidden`.
- **Storage:** plain `http` locations are read only on loopback, with a loopback catalog.
- **Library:** `AppState::loadable` and `products_json` return a `Result`, `report` is not `async`,
  `product_json` and `Sinks::enabled` are gone, and `Error` has `Busy` and `NotErased`.

### Added

- **Proof that certain rules passed:** `evidence::Requirement` verifies a report for named rules of one
  contract version on one snapshot, and lists every gap.
- Reports and verdicts carry the table's UUID; verdicts list skipped rules.
- Output ports resolve their contract by `version`.

### Fixed

- **Restrictions:** filter values that do not fit the column, and nested restrictions or equality deletes
  that do not match a file, fail the query.
- **Queries** with a filter on a UUID or binary column could fail.
- **Measures in SQL:** `GROUP BY` takes aliases, bare and qualified names; rolled-up columns are `NULL`
  inside expressions; correlated measures may be dates or booleans; a large `CUBE` no longer ends the
  process. Measures of one relation share one pass over the data.
- **Identity:** issuers ending in a slash work. A provider that refuses berglens's own client gives `502`,
  not `401`.
- **Outages:** a catalog that does not answer is an error, not an empty list.
- **MCP:** a hidden table gets the same answer as one that does not exist.
- **Flight SQL:** a client that stops reading loses its slot at the deadline; waiting for a slot ends.
- **Checks:** slow lineage receivers hold nobody. Publishing a failing branch sends its own notice.
- **Server:** `quality.interval = "0s"` is refused; a reload that removes a model an MCP server names keeps
  the previous one.
- **Erasure:** files that cannot be read count as not erased.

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

[0.4.0]: https://github.com/hupe1980/berglens/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/hupe1980/berglens/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/hupe1980/berglens/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/hupe1980/berglens/releases/tag/v0.1.0
