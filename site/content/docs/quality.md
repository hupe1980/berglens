+++
title = "Data contracts and lineage"
description = "Run ODCS data contracts on Apache Iceberg: quality rules, freshness and volume checks, CI exit codes, write-audit-publish and OpenLineage."
weight = 22
[extra]
seo_title = "Data contracts (ODCS) for Apache Iceberg"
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
`namespace` plus the schema object's `physicalName` (or `name`). A contract needs an `id` and a
`version`, as ODCS says; two files with the same id and version stop the load.

## Rules

| Rule | How it is checked |
|---|---|
| `required: true` on a property | no NULLs (from file statistics when exact) |
| `unique: true` on a property | no duplicates |
| `nullValues`, `missingValues` | count (or `unit: percent`) of NULL / listed missing values |
| `invalidValues` | values outside `validValues`, or not matching `pattern` |
| `duplicateValues` | on a property, or on `arguments.properties` together |
| `rowCount` | from the snapshot's metadata when exact; otherwise counted |
| `type: sql` | your query, with `{object}`/`{table}` and `{property}`/`{column}` filled in; must return one row with one number |

Listed values are compared in the column's type: `1`, `1.0` and `"1"` are the same number, and decimals
keep every digit. Text and dates compare as text (`"2026-12-26"`). In `validValues`, a value the column
cannot hold is an error; in `missingValues` it is ignored, so one list of markers fits every column.

Comparisons: `mustBe`, `mustNotBe`, `mustBeGreaterThan`, `mustBeGreaterOrEqualTo`, `mustBeLessThan`,
`mustBeLessOrEqualTo`, `mustBeBetween`, `mustNotBeBetween`; numbers may be written as text (`"10"`).
With several, all must hold. Without one, a metric expects 0 and `rowCount` more than 0; `type: sql`
and `rowCountChange` need one. A failure blocks unless `severity` is
`warning`, `warn`, `info` or `low`. `text` and `custom` rules are reported as skipped.

A `sql` rule names its table as `{object}` (or `{table}`; `${object}` works too). Only then does it read
the snapshot the report names; a query that names the table directly is an error.

**A rule that cannot be evaluated is an error, never a pass** — a query returning text, no row or
several, a `DELETE`, a read of a file, a comparison that is misspelt or not a number, an empty
`validValues`. Checks run under the caller's identity and restrictions, read-only. A rule on a column
that is masked for the caller is an error too: it would judge the mask, not the data. That covers
`{property}` in a `sql` rule, but not a masked column the query names itself.

Every rule reads the same snapshot: the one the report names. Row counts come from that
snapshot's metadata only when they are exact: the snapshot says it has no delete files, and the
caller has no restrictions.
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

Units: `s`, `min`, `h`, `d`, `w`, `mo` (30 days), `y` (365 days), or spelled out. `element` is
`object.column` (just the column in a one-object contract), a date or timestamp. Only `append` and
`overwrite` commits count as new data, so compactions and deletes never make a stale table look
fresh. The age is reported in the SLA's unit (`3.2 d`). A newest value in the future is an error, not
fresh data: more than 5 minutes ahead, or 14 hours for dates and timestamps without a zone, which are
written in local time. A masked or all-NULL element, an unknown
unit or an unresolvable element is an error. SLA properties that are not about the data, such as
availability, are not checked.

A table that stops committing never gets a new snapshot. The [scheduler](#scheduled-checks-and-lineage)
therefore re-checks tables with a freshness SLA on every interval, not only when they change.

## Volume changes

A write that drops half the rows, or loads a file twice, passes every rule that looks at single
values. `rowCountChange` compares each write with the snapshot before it:

```yaml
quality:
  - type: custom
    engine: berglens
    implementation: rowCountChange
    unit: percent            # or rows (the default)
    mustBeBetween: [0, 50]   # a write adds at most half again; nothing disappears
```

The change is `rows after the last write − rows before it` (or that as a percent of the rows
before). Compactions (`replace` snapshots) rewrite files, not rows, so berglens looks past them to
the write itself. The first write has nothing before it, so the rule is skipped there. Counts come
from metadata when they are exact. A caller under restrictions gets both snapshots scanned and
counts only their own rows. Checked with `--ref audit`, it measures exactly what the staged
write would change.

## A verdict for pipelines

`GET /v1/quality/verdict?table=sales.orders` answers for the current snapshot — a gate before a pipeline
publishes or a downstream job reads:

| Field | |
|---|---|
| `publishable` | no blocking rule failed or errored |
| `failed`, `skipped` | the blocking rules that say no; the rules that did not run |
| `coverage` | what was judged: `table`; `restricted`, only the rows and columns you may see; `none`, nothing could be read |
| `snapshot_id`, `table_uuid` | which data, of which table: a table dropped and created again has another UUID |

If the table is replaced while its rules run, they end in an error instead of judging the new one.

## Proof that certain rules passed

`publishable` says that nothing blocking failed, not that a rule you rely on ran: it may be skipped, or
deleted from the contract. Where a decision needs proof, state what it needs and check a report against
it, with the [library](@/docs/embedding.md):

```rust
use berglens::evidence::Requirement;

let needed = Requirement {
    table: "sales.orders".into(),
    table_uuid: Some(uuid),                        // None: any table of this name
    contract: "orders-contract".into(),
    contract_version: "1.2.0".into(),
    snapshot_id,
    rules: vec!["orders.rows".into(), "orders.id.required".into()],
};
match needed.verify(&report) {
    Ok(evidence) => publish(evidence),
    Err(gaps) => gaps.iter().for_each(|g| eprintln!("{g}")),
}
```

It succeeds only when the report is about that table, contract version and snapshot, covers the whole
table, and holds each named rule exactly once, passed. Otherwise it lists every gap. Other rules do not
matter here. A report read from JSON verifies like a fresh one, so one service can check and another
decide. Reports are not signed: take them only from a berglens you trust.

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

`ref` is a branch, tag or snapshot id (`snapshot-id=<id>` is always an id); `POST /v1/quality/check`
takes `{"table", "ref"}`. The ref is resolved once, and every rule reads that snapshot, even if the
branch moves during the run. The report names the ref and the snapshot. An unknown ref is an error,
never a fallback to `main`. On the [table page](@/docs/ui.md), each branch and tag has its own
**Check**.

## The last publishable snapshot

When a write goes straight to `main` and fails, ask which snapshot was the last one that passed:

```bash
berglens check --table sales.events --last-publishable
```

```text
✅ sales.events @ 3284720416937932575 is the last publishable snapshot — 1 snapshot behind main, committed 2026-12-02T07:34:48Z
   read it: select … from sales."events@snapshot-id=3284720416937932575"
```

berglens walks `main` back from its current snapshot, checks each against the table's contracts, and
stops at the first that passes: at most 20 snapshots (`depth`, up to 50), within one request's time
budget. `GET /v1/quality/last-publishable?table=` returns `{table_uuid, snapshot_id, committed_at, behind,
checked, restricted}`, the MCP tool `last_publishable` answers the same with `read_as`, and the table
page has a **Last publishable** button. The CLI exits 1 when no checked snapshot passes.

`latency` and `frequency` are left out: they measure how old the data is now, not whether a snapshot
was good. When a blocking rule cannot run, the walk stops with an error, because that snapshot was not
judged. These checks send no notices and no lineage events, and leave the
[publishable gauge](@/docs/operating.md#metrics) alone.

## Telling the owner

A failing check can notify the owner of the [data product](@/docs/products.md#telling-the-owner)
behind the table: once per failing snapshot (and again when one that failed on a branch is published to
`main`), never for restricted runs, never with data.

## Scheduled checks and lineage

With `--identity service` and `quality.interval = "15m"`, `serve` re-checks a table whenever its
snapshot changes. A table with a freshness SLA is re-checked on every interval, and so is one whose
last check hit a temporary problem — the catalog or storage did not answer, or a
[notice](@/docs/products.md#telling-the-owner) did not arrive. When a contract, product or model file
changes, every table is checked at once, whatever the interval.

Every run — scheduled, CLI or HTTP — is emitted as an [OpenLineage](https://openlineage.io/) `RunEvent`
whose input dataset carries the snapshot as its version (and the branch or tag as `ref`) and, in
`inputFacets`, the results as `dataQualityAssertions` (aggregates only, never sample values). Each rule
has a `status`: `pass`, `fail`, `error` when it could not run, or `skip`. An `error` makes the event a
`FAIL`. A slow receiver never delays a check over HTTP or MCP. Runs under read restrictions, and tables
the caller cannot load, are not emitted: they describe the caller, not the table.

```toml
[lineage]
jsonl = "/var/lib/berglens/lineage.jsonl"          # also feeds the table page
url = "https://marquez.example/api/v1/lineage"     # any OpenLineage receiver; token in BERGLENS_LINEAGE_TOKEN
```
