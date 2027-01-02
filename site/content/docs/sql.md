+++
title = "SQL and provenance"
description = "Run read-only SQL on Apache Iceberg tables: parameters, branches, tags and time travel, file pruning, query budgets and provenance."
weight = 10
[extra]
seo_title = "Read-only SQL on Apache Iceberg"
+++

berglens runs SQL with [Apache DataFusion](https://datafusion.apache.org/) over the tables of one
Iceberg REST catalog, addressed `namespace.table` (or `iceberg.namespace.table`). The dialect is
DataFusion's, close to PostgreSQL. `information_schema` and `SHOW TABLES` list what you can see.
Position deletes, equality deletes and deletion vectors are applied.

## Parameters

Write `$1` or `$name` where a value goes and pass the value beside the statement. It is never parsed
as SQL:

```bash
berglens query 'select * from shop.orders where id = $id' --params '{"id": "O-1"}'
```

`POST /v1/query` takes the same JSON as `params`: an array for `$1`, `$2`, …, an object for `$name`.
A parameter without a value, or a value without a parameter, is an error.

## Names

`berglens tables --format json` and `GET /v1/tables` give each table's exact SQL name as `sql`. Names
with capitals, spaces or other characters need double quotes: `shop."Order Lines"`. A nested
namespace is one quoted name: `"a.b".orders`. A table in a namespace with a dot inside one level has
no SQL name (`sql` is `null`).

## Branches, tags and time travel

Append `@` and a branch, tag or snapshot id to a table name to read that snapshot. Quote the name,
since `@` is not part of a plain identifier:

```sql
select count(*) from sales."orders@audit";              -- a branch (write-audit-publish)
select * from sales."orders@v2026-11" where id < 100;    -- a tag
select * from sales."orders@6512379044412345678";        -- a ref of that name, else a snapshot id
select * from sales."orders@snapshot-id=6512379044412345678";  -- a snapshot id, always
```

A table whose name really contains `@` still wins, except with `snapshot-id=`. An unknown ref
fails and lists the table's refs.

A branch is read with the table's current schema, a tag or snapshot id with the schema of its time.

**Your restrictions apply to every snapshot**; a restricted table shows every snapshot with its
current columns, because the catalog's restrictions are written for them. Provenance names the ref.

## Pruning

On a table with no restrictions for you, filters become an Iceberg predicate, so berglens skips
files, row groups and pages that cannot match: a top-level column compared with a literal of its
exact type, `IN`, `IS [NOT] NULL`, `LIKE 'prefix%'`, combined with `AND`, `OR`, `NOT`. Every filter
still runs on each row read. Some columns skip less, because skipping could lose rows:

- timestamps, decimals, UUIDs, binary columns and the sources of identity partitions skip files, not row
  groups or pages
- columns with an initial default, or whose type has changed, skip nothing

`EXPLAIN` shows `pruned`; `files` and `bytes` in the provenance show the saving.

On a restricted table, only the catalog's own row filter skips files. Yours must not run before that
filter and the masks (see [read restrictions](@/docs/restrictions.md)).

Large files are split and read on as many cores as the machine has: in pieces of at least 16 MiB,
or 128 MiB when a filter looks for few rows (`=`, `IN`, a prefix).

## Measures

`AGG(alias.metric)` over model relations (`<model>.<dataset>`) evaluates governed metrics inside
SQL without double counting across joins. See [measures in SQL](@/docs/metrics.md#measures-in-sql).

## Read-only, by construction

Only reads run. `INSERT`, `UPDATE`, `DELETE`, `CREATE`, `DROP`, `COPY`, `SET` and `PREPARE` are refused
before planning, and no session can reach a file outside the catalog: there is no local file system,
no URL table and no object store a query could name — not through SQL, not through a Substrait plan.

## Budgets

Every query runs under four limits; exceeding one stops it with a message naming the setting:

| Setting | Default | Over the limit |
|---|---|---|
| `budget.rows` | 10 000 | the result is truncated and says so (Flight SQL: the call fails — add `LIMIT`) |
| `budget.timeout` | 30 s | cancelled; the time includes catalog calls and planning |
| `budget.memory` | 512 MiB | sorts and aggregations spill to temporary files where they can, otherwise the query fails |
| `budget.spill` | 2 GiB | fails; `0` never writes temporary files |

A sort larger than `budget.memory` spills and finishes, slower. What cannot spill has to fit: the
build side of a hash join, `ORDER BY … LIMIT` with a very large limit, and the result itself.

`server.max_concurrent` (default 8) bounds how many queries run at once, over HTTP, MCP and Flight SQL
together.

## Provenance

Every answer carries what the executed plan actually did — not what the SQL text suggests:

| Field | Meaning |
|---|---|
| `tables[].table`, `snapshot_id` | each table read and the snapshot it was read at (ids are strings: they exceed 2⁵³) |
| `tables[].table_uuid` | which table of that name: one dropped and created again has another UUID. Absent when a format v1 table has none |
| `tables[].ref` | the branch or tag, when the query named one |
| `tables[].restrictions` | whether rows were filtered (and on which columns), which columns were masked and how |
| `tables[].planning` | `client` (berglens read the manifests) or `server` (the catalog planned the scan) |
| `tables[].files`, `bytes` | data files read, and bytes fetched from storage for them |
| `identity`, `subject` | how you were identified, and as whom |
| `rows`, `truncated`, `row_limit`, `elapsed_ms` | the budget's view |
| `request_id`, `trace_id` | joins this answer to the catalog's audit trail and your traces |

To accept an answer only from the table you expect, compare `table_uuid` and `snapshot_id`. Scans that
differ only in files and bytes share one entry; a table and a branch of it are two.
