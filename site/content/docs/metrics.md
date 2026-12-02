+++
title = "Metrics (Apache Ossie)"
description = "Define metrics once in an Apache Ossie semantic model and ask berglens for them by name: wide-table semantics, automatic joins without double counting, and precise error codes instead of guesses."
weight = 11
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

## Asking

```bash
berglens metric orders.total_revenue --by customers.region --where "customers.segment = 'SMB'"
berglens metric total_revenue --explain       # the SQL it becomes
```

Over HTTP, `POST /v1/metrics/query` takes the JSON form
`{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"], "filter": "…"}`; in the UI
and over MCP the same question can be typed or sent as a tool call.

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

Not yet: Ossie's relational layer (`AGG()` over measure columns in free SQL).
