+++
title = "Metrics (Apache Ossie)"
description = "Define metrics once in Apache Ossie and query them by name: automatic joins, no double counting, and error codes instead of guesses."
weight = 11
[extra]
seo_title = "Semantic layer for Apache Iceberg with Apache Ossie"
+++

[Apache Ossie](https://github.com/apache/ossie) (incubating; formerly the Open Semantic Interchange)
is an open format for semantic models: datasets, fields, metrics and the relationships between them.
berglens loads Ossie models and answers questions in Ossie's **wide-table** form — dimensions,
metrics and a filter — with the joins chosen by the model.

## A model

```yaml
version: 0.3.0.dev0
name: shop
datasets:
  - name: orders
    source: shop.orders            # namespace.table in the catalog
    primary_key: [order_id]
    fields:
      - { name: order_id, expression: { sql: order_id } }
      - { name: customer_id, expression: { sql: customer_id } }
      - { name: amount, expression: { sql: amount } }
    metrics:
      - name: total_revenue
        expression: { sql: SUM(amount) }
        ai_context: { synonyms: [sales, turnover] }
  - name: customers
    source: shop.customers
    primary_key: [customer_id]
    fields:
      - { name: customer_id, expression: { sql: customer_id } }
      - { name: region, expression: { sql: region } }
relationships:
  - { name: orders_to_customers, from: orders, to: customers, from_columns: [customer_id], to_columns: [customer_id] }
```

Files named `*.ossie.yaml` (or `.yml`, `.json`) under `metrics.models` are loaded; an invalid model
stops `serve` with the file and the problem.

`primary_key`, `from_columns` and `to_columns` name **fields** of the dataset, not columns of the
table: the two may differ. A name that is not a field stops the
load.

**`/` keeps the fraction.** In the model's expressions, in a metric query's filter and between
`AGG()` results, `5 / 2` is `2.5`, as Ossie defines it; `DECIMAL` stays exact. For integer division
write `FLOOR(a / b)`. A division by zero gives infinity (or NaN) for integers and floating-point
numbers, and an error for `DECIMAL`: write `a / NULLIF(b, 0)` to get `NULL`. In the rest of a SQL
statement, `/` is the query engine's, which divides integers without the fraction.

## Asking

```bash
berglens metric orders.total_revenue --by customers.region --where "customers.segment = 'SMB'"
berglens metric orders.total_revenue --explain       # the SQL it becomes
```

Over HTTP, `POST /v1/metrics/query` takes the JSON form
`{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"], "filter": "…"}`; in the UI
and over MCP the same question can be typed or sent as a tool call.

## Measures in SQL

If you write SQL, you can use the model's metrics directly. A model's datasets are relations
named `<model>.<dataset>`, their metrics are measure columns, and `AGG()` evaluates one (Ossie
Layer 2):

```sql
SELECT c.region,
       AGG(o.total_revenue)                         AS revenue,
       AGG(r.total_returns)                         AS returns,
       AGG(o.total_revenue) / AGG(c.customer_count) AS per_customer
FROM shop.customers c
LEFT JOIN shop.orders  o ON o.customer_id = c.customer_id
LEFT JOIN shop.returns r ON r.customer_id = c.customer_id
WHERE c.segment = 'SMB'
GROUP BY c.region
HAVING AGG(o.total_revenue) > 100
ORDER BY revenue DESC
```

Each `AGG(m)` counts every source row of `m` once per group, however the joins repeat it. The two
one-to-many joins above would double a plain `SUM` of returns (the chasm trap); `AGG` does not.
Filters and grouping slice measures like any aggregate, and a group with no source rows gets the
aggregate's empty-input value (`0` for counts, `NULL` for sums).

berglens expands the statement by the specification's reference strategy into one SQL statement
and runs it under your identity and restrictions, in `berglens query`, `POST /v1/query` (which
returns it as `sql`) and MCP `query_sql`. A statement without `AGG()` runs as written.

All 43 of Apache Ossie's relational compliance cases give the expected table; they run on every
build. Supported:

- joins, `WHERE`, `GROUP BY` (expressions or `ALL`), `HAVING`, `ORDER BY`, `LIMIT`; `AGG()` inside
  expressions;
- CTEs that project, rename and filter one model relation — the measures travel with it;
- `AGG()` in derived tables and subqueries, correlated ones by equalities (`WHERE x.deptno =
  e.deptno`): a key without rows gets the value over no rows;
- `UNION`, `INTERSECT`, `EXCEPT`; `ROLLUP`, `CUBE`, `GROUPING SETS`.

Refused: other correlations (`<`, `OR`, grouped), a subquery in `ORDER BY` (order by its alias
instead), `DISTINCT`, `QUALIFY`, model-scoped metrics in `AGG()`. A CTE that measures travel through
may not join, sort, limit, sample, contain a subquery, rename with a column list, or use
`EXCEPT`/`REPLACE`: any of these changes the rows or names a measure sees. Also refused: a modifier
on `AGG()` (`DISTINCT`, `FILTER`, `OVER`, `WITHIN GROUP`; put the condition in `WHERE`), a model relation
with a column list or `TABLESAMPLE`, pipe operators (`|>`), a nested `WITH` that reuses an outer CTE's
name, and more than 64 grouping sets (a `CUBE` of six columns).

A dataset's metric must be one value per group: every column inside an aggregate, no `OVER`. Another one
stops the model load.

| Code | When |
|---|---|
| `E_MEASURE_NOT_AGGREGATED` | a measure used outside `AGG()` |
| `E_NOT_GROUPED` | a column that is neither grouped nor inside `AGG()` |
| `E_AGG_IN_WHERE`, `E_AGG_IN_GROUP_BY` | `AGG()` where an aggregate cannot be |
| `E_AGGREGATE_OUTSIDE_AGG` | a plain aggregate (`SUM(…)`) next to `AGG()` |
| `E_AMBIGUOUS` | `AGG(m)` when several relations have a measure `m` |
| `E_NO_ROW_IDENTITY` | `AGG()` of a dataset without a `primary_key`, or with one that is masked for you (see below) |
| `E_NAME_COLLISION` | a CTE gives a column a name the dataset already uses, or two CTEs share a name |
| `E_AMBIGUOUS_CORRELATION` | a correlation compares a string with a non-string (`'010'` and `'10'` both equal `10`) |
| `E_UNSUPPORTED` | a refused shape |

## Verified queries

Some questions have a checked answer. Write them in the model's `ai_context`, with the query that
answers them (the fields follow Snowflake's verified queries, with an Ossie query in place of SQL):

```yaml
ai_context:
  verified_queries:
    - name: smb_revenue_by_region
      question: SMB revenue and returns by region
      query:
        metrics: [orders.total_revenue, returns.total_returns]
        dimensions: [customers.region]
        filter: "customers.segment = 'SMB'"
      verified_by: finance@example.com
      verified_at: "2026-11-30"          # or epoch seconds
      use_as_onboarding_question: true   # offered first in the UI
```

An answer is marked **verified** (who checked it and when) only when its query *is* a verified one:
the same metrics and dimensions, in any order and case, and the same filter, give or take
whitespace. A different filter or one more metric is a different question, so it gets no mark.
Every verified query is compiled when the model loads, and a stale one (a renamed metric, a
repeated question) stops the load: a mark must never outlive what it vouched for.

`berglens metrics` lists them, `berglens metric` prints `✓ verified answer: …` when one matches,
`GET /v1/metrics` returns them as `verified_queries`, and every metric answer carries `verified`.

## What the semantics guarantee

- **Joins follow the model** along many-to-one relationships; you never write them.
- **No double counting.** Each metric is evaluated on its own dataset and grouped; when a dataset
  declares a primary key, a row counts once per group even if a join would repeat it.
- **No lost rows.** An order without a customer lands in a NULL group instead of disappearing.
- **Several metrics, one answer.** Metrics from different datasets are computed separately and
  combined on the dimension values; a group missing from one gets that metric's empty value
  (NULL for `SUM`, 0 for `COUNT`).
- **The filter is one expression over one dataset**, parsed — never pasted into SQL.

## Errors instead of guesses

A question the model cannot answer unambiguously fails with Ossie's error code and a remedy, the
first applicable code in the specification's order:

| Code | Meaning |
|---|---|
| `E_NAME_NOT_FOUND` | a reference does not resolve |
| `E_METRIC_IN_DIMENSIONS` / `E_FIELD_IN_METRICS` | a metric used as a dimension, or the reverse |
| `E_AGGREGATE_IN_WHERE` / `E_CROSS_DATASET_FILTER` | the filter aggregates, or reads two datasets |
| `E_NO_PATH` / `E_PARTIAL_DIMENSION_REACHABILITY` | a dimension some or all metrics cannot reach |
| `E_AMBIGUOUS_PATH` | two join paths — Ossie does not choose, and neither does berglens |
| … | all 17 codes are implemented |

Restrictions apply as everywhere: a metric over a restricted table counts only the rows you may see.

Where a join can repeat rows, berglens tells them apart by the primary key. If the catalog masks a
column of that key for you, different rows can look the same and would be counted once, so the
question is refused with `E_NO_ROW_IDENTITY`. A SHA-256 mask on a text, binary or long column keeps
keys apart and is fine; on an int column it keeps only four bytes of the hash, so it is refused. A
question without a join needs no key and is answered.

