+++
title = "Read restrictions"
description = "How berglens enforces Iceberg REST read restrictions: the row filter and all nine column masks apply inside the scan, or the query fails."
weight = 20
[extra]
seo_title = "Row filters and column masking for Apache Iceberg"
+++

## What the catalog can ask for

The Iceberg REST specification (since Iceberg 1.12) lets a catalog return `read-restrictions` with a
table, per caller:

- a **required row filter** — rows the caller may not see, and
- **column projections** — how a column's values must be transformed for this caller.

A catalog can also set `scan-planning-mode: server`, meaning the client must ask the catalog to plan
the scan and read only the files it returns. The specification is explicit: a reader that cannot apply
a restriction in full **must fail the query**, not return raw, partial or empty results.

## The nine actions

| Action | Applies to | Example |
|---|---|---|
| `replace-with-null` | optional columns | `alice@x.org` → `NULL` |
| `mask-to-fixed-value` | most types | `alice@x.org` → `XXXXXXXX`, `42` → `0` |
| `mask-alphanum` | strings | `iceberg16112018@apache.org` → `xxxxxxxnnnnnnnn@xxxxxx.xxx` |
| `show-first-4` | strings | `iceberg16112018@apache.org` → `icebxxxnnnnnnnn@xxxxxx.xxx` |
| `show-last-4` | strings | `4111-1111-1111-4444` → `nnnn-nnnn-nnnn-4444` |
| `truncate-to-year` | dates, timestamps | `2024-07-15` → `2024-01-01` (UTC) |
| `truncate-to-month` | dates, timestamps | `2024-07-15` → `2024-07-01` (UTC) |
| `sha-256-global` | string, int, long, binary | the same value hashes the same everywhere |
| `sha-256-query-local` | string, int, long, binary | salted per query: joins within one query, not across |

## Where they are applied

Inside berglens's own scan operator, which is the only place a raw value exists: each batch is
read, the row filter is evaluated on the original values, every projection is applied, and only then
does the batch move on. Because of where that is:

- **Filters, joins, grouping, sorting and functions see masked values only.** `WHERE email = 'alice@x.org'`
  finds nothing; it cannot tell you whether Alice exists.
- **Your filters never run on hidden rows.** An expression that would error on a hidden row — a
  division by zero, a failed cast — cannot reveal that the row exists.
- **Your filters skip no files.** On an unrestricted table they do; on a restricted one they are never
  pushed below the scan, nor sent to the catalog. The catalog's own row filter does skip files.
- **A filter keeps a row only when it is true.** Comparisons follow Iceberg, where a missing value is
  different from every value: `region != 'EU'` keeps rows without a region, `region = 'EU'` does not.
- **Columns by field id.** Renaming or moving a column moves neither the filter nor the mask, also in files
  written before. A file written without field ids is refused unless the table has a name mapping.
- **Every snapshot.** Reading a branch, tag or old snapshot (`"orders@audit"`) applies the same
  restrictions, and shows the table's current columns: under their current names, without columns
  dropped since. The catalog's masks say nothing about a dropped column, so it stays out of reach.
- **No statistics shortcut.** A restricted table reports no row counts or column bounds, so
  `count(*)` and `min`/`max` are computed from the permitted rows. The table page leaves out its row and
  file counts.
- **`EXPLAIN` shows which columns are filtered and which are masked — never the filter's values.**
- **Restrictions are never reused.** Every query loads its tables from the catalog again, so a changed
  policy applies to the next query. What berglens keeps in memory (metadata files, Parquet footers)
  is kept per credential; plans and results are not kept at all.

## When berglens refuses

The query fails, naming the table and the reason, when the restriction contains an unknown action or
expression, a filter value the column's type cannot hold, a field the schema does not have, a duplicate
field, a mask on a map key, masks on a struct and a field inside it, `replace-with-null` on a required
column, an action on a type it does not apply to, or a filter or mask inside a list or map. Refusing is
the specification's rule: a partial answer would be a disclosure.

## Server-side planning

When the catalog requires it, berglens asks the catalog for the scan plan and reads only the files
the plan names — through the credentials returned with the plan, or through pre-signed URLs. It never
falls back to credentials it happens to have (environment variables, instance roles): a file no
returned credential covers is not read. If a pre-signed data file has position deletes that do not
name their original file, the query fails rather than return deleted rows.

The catalog plans by table name, after it returned your restrictions. berglens loads the table once more
after planning; if another table has taken the name, the query fails, because the restrictions were not
written for it. Only a format v1 table without a UUID cannot be told from its successor.

Local `file://` locations are read only when the catalog itself is on a loopback address (a
development setup); otherwise a catalog could point berglens at files on its own host.
