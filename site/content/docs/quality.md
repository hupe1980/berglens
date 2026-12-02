+++
title = "Data contracts and lineage"
description = "Run ODCS data-contract rules against Iceberg tables with berglens: CI exit codes, a publishable verdict for pipelines, write-audit-publish checks on branches, metadata-first row counts, and OpenLineage events with data-quality assertions."
weight = 22
+++

A [data contract (ODCS)](https://bitol-io.github.io/open-data-contract-standard/) describes a
table and the rules its data must meet. berglens runs those rules against the lake.

```bash
BERGLENS_CONTRACTS=contracts/ berglens check
```

```text
📋 orders-contract · sales.orders @ 6512379044   ❌ not publishable
   ✅ orders.rows                 rowCount        10 (expected between 5 and 20) (metadata)
   ✅ orders.id.required          nullValues      0 (expected = 0)
   ⚠️  orders.region.eu_only      invalidValues   50 (expected ≤ 10)
   ❌ orders.region.duplicates    duplicateValues 8 (expected = 0)
```

The exit code is `1` when a blocking rule fails, so the command is a CI step.

## Which table

Files named `*.odcs.yaml` under `quality.contracts` are loaded. The table is the `iceberg` server's
`namespace` plus the schema object's `physicalName` (or `name`).

## Rules

| Rule | How it is checked |
|---|---|
| `required: true` on a property | no NULLs |
| `unique: true` on a property | no duplicates |
| `nullValues`, `missingValues` | count (or `unit: percent`) of NULL / listed missing values |
| `invalidValues` | values outside `validValues`, or not matching `pattern` |
| `duplicateValues` | on a property, or on `arguments.properties` together |
| `rowCount` | from the snapshot's metadata when exact; otherwise counted |
| `type: sql` | your query, with `{object}`/`{table}` and `{property}`/`{column}` filled in; must return one number |

Comparisons: `mustBe`, `mustNotBe`, `mustBeGreaterThan`, `mustBeGreaterOrEqualTo`, `mustBeLessThan`,
`mustBeLessOrEqualTo`, `mustBeBetween`, `mustNotBeBetween`. A failure blocks unless `severity` is
`warning`, `warn`, `info` or `low`. `text` and `custom` rules are reported as skipped.

**A rule that cannot be evaluated is an error, never a pass** — a query returning text or no row, a
`DELETE`, a read of a file. Checks run under the caller's identity and restrictions, read-only.

Every rule reads the same snapshot: the one the report names. Row counts come from that
snapshot's metadata only when they are exact: no delete files and no restrictions on the caller. Every result says whether it came from `metadata` or a `scan`.

## A verdict for pipelines

`GET /v1/quality/verdict?table=sales.orders` answers `{publishable, snapshot_id, failed}` for the
current snapshot — a gate before a pipeline publishes or a downstream job reads.

## Write-audit-publish

A writer commits to a branch, berglens checks that branch, and only a publishable branch is merged
into `main`:

```bash
berglens check --table sales.events --ref audit          # exit 1: do not publish
curl "$LENS/v1/quality/verdict?table=sales.events&ref=audit"
```

```text
📋 events-contract · sales.events@audit @ 8227397038052490215   ❌ not publishable
   ❌ events.rows                 rowCount        9 (expected ≤ 6) (metadata)
   ❌ events.max_id               sql             9 (expected ≤ 6)
```

`ref` is a branch, tag or snapshot id (`POST /v1/quality/check` takes `{"table", "ref"}`). The
ref is resolved once, and every rule reads that snapshot, even if the branch moves during the run.
The report names the ref and the snapshot. An unknown ref is an error, never a fallback to `main`.
On the [table page](@/docs/ui.md), each branch and tag has its own **Check**.

## Scheduled checks and lineage

With `--identity service` and `quality.interval = "15m"`, `serve` re-checks a table whenever its
snapshot changes. Every run — scheduled, CLI or HTTP — is emitted as an
[OpenLineage](https://openlineage.io/) `RunEvent` whose input dataset carries the snapshot as its
version and the results as `dataQualityAssertions` (aggregates only, never sample values):

```toml
[lineage]
jsonl = "/var/lib/berglens/lineage.jsonl"          # also feeds the table page
url = "https://marquez.example/api/v1/lineage"     # any OpenLineage receiver; token in BERGLENS_LINEAGE_TOKEN
```
