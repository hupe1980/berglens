+++
title = "Data contracts and lineage"
description = "Run ODCS data-contract rules against Iceberg tables with berglens: freshness and volume checks, CI exit codes, a publishable verdict for pipelines, write-audit-publish checks on branches, metadata-first row counts, and OpenLineage events with data-quality assertions."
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
| `required: true` on a property | no NULLs (from file statistics when exact) |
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
snapshot's metadata only when they are exact: no delete files and no restrictions on the caller.
NULL counts (`nullValues`, `required`) come from the null counts Iceberg writers record for each
file, under the same conditions, when the table is planned by berglens and every file has a count
for the column. A contract of required key columns then reads no data file at all.
Every result says whether it came from `metadata` or a `scan`.

## Freshness, update frequency and retention

ODCS puts service levels in `slaProperties`. berglens checks the three that are about the data:

```yaml
slaProperties:
  - {property: latency, value: 1, unit: d}                        # last commit at most a day ago
  - {property: latency, value: 2, unit: h, element: orders.ts}    # newest ts at most 2 h old
  - {property: frequency, value: 1, unit: d}                      # committed at least daily
  - {property: retention, value: 7, unit: y, element: orders.ts}  # nothing older than 7 years
```

| Property | Measures | Source |
|---|---|---|
| `latency` (`freshness`, `ly`) | now − the newest `element`; without an element, now − the last commit that added data | scan / metadata |
| `frequency` (`fy`) | now − the last commit that added data | metadata |
| `retention` (`re`) | now − the oldest `element` (an element is required) | scan |

Units: `s`, `min`, `h`, `d`, `w`, `mo` (30 days), `y` (365 days), and their spelled-out forms.
`element` is `object.column`, or just the column in a one-object contract; it may be a date or a
timestamp. "A commit that added data" is an `append` or `overwrite` in the snapshot's history, so
compactions and deletes do not make a stale table look fresh. The age is reported in the SLA's unit
(`3.2 d`). If the element is masked for you, or NULL in every row, its age cannot be measured, and
the result is an error. An unknown unit, a missing value or an
element berglens cannot resolve is an error. Other SLA properties, such as availability, are not
about the data, so berglens does not check them.

A table that stops committing never gets a new snapshot. The [scheduler](#scheduled-checks-and-lineage)
therefore re-checks tables with a freshness SLA on every interval, not only when they change.

## Volume changes

A write that drops half the rows, or loads a file twice, passes every rule that looks at single
values. Iceberg already keeps the table's history, so berglens compares each snapshot with its
parent. ODCS leaves room for tools in `type: custom`:

```yaml
quality:
  - type: custom
    engine: berglens
    implementation: rowCountChange
    unit: percent            # or rows (the default)
    mustBeBetween: [0, 50]   # a write adds at most half again; nothing disappears
```

The change is `rows now − rows in the parent snapshot` (or that as a percent of the parent). It
needs a comparison. The first snapshot has no parent, so the rule is skipped there. Counts come
from metadata when they are exact. A caller under restrictions gets both snapshots scanned and
counts only their own rows. Checked with `--ref audit`, it measures exactly what the staged
write would change.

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

`ref` is a branch, tag or snapshot id (`snapshot-id=<id>` is always an id) (`POST /v1/quality/check` takes `{"table", "ref"}`). The
ref is resolved once, and every rule reads that snapshot, even if the branch moves during the run.
A `type: sql` rule must name its table as `{object}` to be checked on a ref. A query that names the
table directly would read `main`, so on a ref it is an error.
The report names the ref and the snapshot. An unknown ref is an error, never a fallback to `main`.
On the [table page](@/docs/ui.md), each branch and tag has its own **Check**.

## The last publishable snapshot

Not every table has a write-audit-publish branch. When a write goes straight to `main` and fails,
readers need to know which snapshot was the last one that passed:

```bash
berglens check --table sales.events --last-publishable
```

```text
✅ sales.events @ 3284720416937932575 is the last publishable snapshot — 1 snapshot behind main, committed 2026-12-02T07:34:48Z
   read it: select … from sales."events@snapshot-id=3284720416937932575"
```

berglens walks `main` back from its current snapshot, checks each against the table's contracts,
and stops at the first that passes: at most 20 snapshots (`depth`, up to 50), within one
request's time budget. `GET /v1/quality/last-publishable?table=` returns
`{snapshot_id, committed_at, behind, checked, restricted}`, MCP `check_table` takes
`last_publishable: true` (and answers with `read_as`), and the table page has a **Last
publishable** button. The CLI exits 1 when no checked snapshot passes. These checks describe
history, so they send no notices and no lineage events, and they leave the
[publishable gauge](@/docs/operating.md) alone. A maintenance job can point a `verified` tag at
the answer.

## Telling the owner

A failing check can notify the owner of the [data product](@/docs/products.md#telling-the-owner)
behind the table: once per failing snapshot, never for restricted runs, never with data.

## Scheduled checks and lineage

With `--identity service` and `quality.interval = "15m"`, `serve` re-checks a table whenever its
snapshot changes. A table with a freshness SLA is re-checked on every interval. Every run — scheduled, CLI or HTTP — is emitted as an
[OpenLineage](https://openlineage.io/) `RunEvent` whose input dataset carries the snapshot as its
version and the results as `dataQualityAssertions` (aggregates only, never sample values):

```toml
[lineage]
jsonl = "/var/lib/berglens/lineage.jsonl"          # also feeds the table page
url = "https://marquez.example/api/v1/lineage"     # any OpenLineage receiver; token in BERGLENS_LINEAGE_TOKEN
```
