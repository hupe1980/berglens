+++
title = "SQL and provenance"
description = "Run read-only SQL over Apache Iceberg tables with berglens: branches, tags and time travel, file pruning, budgets, and the provenance of every answer."
weight = 10
+++

berglens runs SQL with [Apache DataFusion](https://datafusion.apache.org/) over the tables of one
Iceberg REST catalog, addressed `namespace.table` (or `iceberg.namespace.table`). The dialect is
DataFusion's, close to PostgreSQL. `information_schema` and `SHOW TABLES` list what you can see.

## Branches, tags and time travel

Append `@` and a branch, tag or snapshot id to a table name to read that snapshot. Quote the name,
since `@` is not part of a plain identifier:

```sql
select count(*) from sales."orders@audit";              -- a branch (write-audit-publish)
select * from sales."orders@v2026-11" where id < 100;    -- a tag
select * from sales."orders@6512379044412345678";        -- a ref of that name, else a snapshot id
select * from sales."orders@snapshot-id=6512379044412345678";  -- a snapshot id, always
```

A table whose name really contains `@` still wins, except with `snapshot-id=`. An unknown ref fails and lists the table's refs.
The snapshot is read with its own schema. **Your restrictions apply to every snapshot**; on a
restricted table, a snapshot with an older schema is refused, because the catalog's restrictions
name the current columns. Provenance names the ref.

## Pruning

On a table with no restrictions for you, berglens turns your filters into an Iceberg predicate, so
planning skips files and row groups that cannot match: a top-level column compared with a literal of exactly
its type (integers, strings, booleans, dates, timestamps), `IN`, `IS [NOT] NULL`, `LIKE 'prefix%'`,
combined with `AND`, `OR`, `NOT`. Each filter still runs on every row read, so pruning only skips
data the filter would drop anyway. Columns that a file may not store are never pruned on, because
the reader fills them in: identity-partition sources and columns with an initial default. `EXPLAIN` shows `pruned` on such a scan, and `files` in the
provenance shows the saving.

A restricted table is never pruned: your filter must not run before the catalog's row filter
and masks (see [read restrictions](@/docs/restrictions.md)).

## Measures

`AGG(alias.metric)` over model relations (`<model>.<dataset>`) evaluates governed metrics inside
SQL without double counting across joins. See [measures in SQL](@/docs/metrics.md#measures-in-sql).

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
| `tables[].ref` | the branch or tag, when the query named one |
| `tables[].restrictions` | whether rows were filtered (and on which columns), which columns were masked and how |
| `tables[].planning` | `client` (berglens read the manifests) or `server` (the catalog planned the scan) |
| `tables[].files`, `bytes` | file reads and bytes read |
| `identity`, `subject` | how you were identified, and as whom |
| `rows`, `truncated`, `row_limit`, `elapsed_ms` | the budget's view |
| `request_id`, `trace_id` | joins this answer to the catalog's audit trail and your traces |

Deletes are applied: position deletes, equality deletes and deletion vectors.
