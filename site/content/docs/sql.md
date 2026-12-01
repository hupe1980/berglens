+++
title = "SQL and provenance"
description = "Run read-only SQL over Apache Iceberg tables with berglens: what is allowed, how budgets work, and what the provenance of every answer tells you."
weight = 10
+++

berglens runs SQL with [Apache DataFusion](https://datafusion.apache.org/) over the tables of one
Iceberg REST catalog, addressed `namespace.table` (or `iceberg.namespace.table`). The dialect is
DataFusion's, close to PostgreSQL. `information_schema` and `SHOW TABLES` list what you can see.

## Read-only, by construction

Only reads run. `INSERT`, `UPDATE`, `DELETE`, `CREATE`, `DROP`, `COPY`, `SET` and `PREPARE` are refused
before planning, and no session can reach a file outside the catalog: there is no local file system,
no URL table and no object store a query could name — not through SQL, not through a Substrait plan.

## Budgets

Every query runs under three limits; exceeding one stops it with a message naming the setting:

| Setting | Default | Over the limit |
|---|---|---|
| `budget.rows` | 10 000 | the result is truncated and says so (Flight SQL: the call fails — add `LIMIT`) |
| `budget.timeout` | 30 s | cancelled; the time includes catalog calls and planning |
| `budget.memory` | 512 MiB | spills where it can, otherwise fails |

`server.max_concurrent` (default 8) bounds how many queries run at once.

## Provenance

Every answer carries what the executed plan actually did — not what the SQL text suggests:

| Field | Meaning |
|---|---|
| `tables[].table`, `snapshot_id` | each table read and the snapshot it was read at (ids are strings: they exceed 2⁵³) |
| `tables[].restrictions` | whether rows were filtered (and on which columns), which columns were masked and how |
| `tables[].planning` | `client` (berglens read the manifests) or `server` (the catalog planned the scan) |
| `tables[].files`, `bytes` | file reads and bytes read |
| `identity`, `subject` | how you were identified, and as whom |
| `rows`, `truncated`, `row_limit`, `elapsed_ms` | the budget's view |
| `request_id`, `trace_id` | joins this answer to the catalog's audit trail and your traces |

Deletes are applied: position deletes, equality deletes and deletion vectors.
