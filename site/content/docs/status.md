+++
title = "Status"
description = "What berglens does today, what it deliberately does not do, and what is next."
weight = 3
+++

## Works today

- SQL over any Iceberg REST catalog; client- and server-side planning; deletes and deletion vectors.
- Branches, tags and time travel (`"orders@audit"`); file pruning on unrestricted tables.
- Iceberg read restrictions: the row filter and all nine projection actions, fail-closed.
- Identity: `direct`, `exchange` (RFC 8693), `service`; request ids and trace context on every call.
- Metrics: Apache Ossie wide-table queries (Layer 3) with all 17 error codes, and measures in SQL
  (Layer 2): 42 of 43 compliance cases exact; the last, a correlated subquery, is refused.
- MCP server: metric tools, `check_table`, scope-gated SQL, protected-resource metadata.
- Arrow Flight SQL; Grafana through the HTTP API.
- ODCS data-contract checks, freshness/frequency/retention SLAs, row-count change from the parent
  snapshot, verdict API, write-audit-publish checks on branches, scheduler, OpenLineage events.
- ODPS 1.1 data products: owners, ports, tables, checks; MCP `list_products` and `describe_product`.
- MCP Apps: answers and verdicts render as a view inside the host.
- MCP servers defined in config, each tool bound to models or tables; live reload of definitions.
- Prometheus metrics (OpenTelemetry-compatible), owner notices on failing tables.
- Erasure check across retained snapshots, branches and tags.
- The web UI: Ask, Tables, a table's page, Products, Health.

## Not by design

Writing tables · being a catalog · running a language model · a lineage server of its own.

## Next

- Ossie Layer 2 beyond the subset: measures through CTEs and subqueries, ROLLUP.
- A Postgres-wire endpoint (for BI tools without Flight SQL).
- Results as Iceberg tables.

Limitations today: data files must be Parquet; S3-compatible storage, HTTP(S) pre-signed files and
local files (development) are supported.
