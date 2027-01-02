+++
title = "Embedding berglens"
description = "Use berglens as a Rust library: one Lens per catalog, bound parameters, exact table names, fast repeated lookups and provenance."
weight = 14
[extra]
seo_title = "Query Apache Iceberg from Rust"
+++

The `berglens` command is a thin shell over a library. A service that already knows its caller can
ask the lake directly, with the same restrictions, budgets and provenance:

```toml
[dependencies]
berglens = { version = "0.4", default-features = false }   # without the web UI
```

Building needs `protoc`.

```rust
use berglens::config::Config;
use berglens::session::{Lens, Statement, table_name};
use berglens::trace::Correlation;

let cfg = Config::from_toml(r#"
    [catalog]
    url = "https://catalog.example/api/catalog"
    [budget]
    rows = 100
"#)?;
let lens = Lens::new(&cfg)?;                       // once; clones are cheap and share its cache

let corr = Correlation::new(None, None);           // or the caller's traceparent and request id
let caller = lens.identity().for_request(Some(bearer), &corr).await?;

let orders = table_name(&["shop"], "Order Lines")?;     // shop."Order Lines"
let by_id = Statement::new(format!("SELECT * FROM {orders} WHERE order_id = $1"))
    .bind([order_id]);
let answer = lens.query(caller, corr, by_id).await?;
// answer.batches: Arrow record batches · answer.provenance: what was read, and as whom
```

## Keep one `Lens`

A `Lens` holds what repeated queries share, so build one per catalog, not one per request.

| Kept | For | Shared between |
|---|---|---|
| the catalog's `/v1/config` answer | 60 s | requests with the same credential |
| parsed table metadata | while the catalog returns the same document | requests the catalog sends that document to |
| manifests, Parquet footers and page indexes | until `catalog.cache` (64 MiB) is full | requests with the same credential |

**Every query still loads its tables from the catalog.** That one request is what brings the current
snapshot, the caller's credentials and the caller's restrictions, so none of them is ever reused: a
revoked grant or a new mask applies to the next query. Results and scan plans are not kept either.

## Accept an answer only from the table you expect

Between two calls, a name can pass to a new table. Compare what the query read:

```rust
let read = &answer.provenance.tables[0];
if read.table_uuid.as_deref() != Some(expected_uuid) || read.snapshot_id != Some(expected_snapshot) {
    // another table of this name, or another snapshot: discard the answer
}
```

A format v1 table may have no UUID (`None`) and then never matches.

## Values are parameters

Write `$1`, `$2`, … or `$name` in the statement and pass the values beside it. A value is never
parsed as SQL, so nothing needs escaping:

- `Statement::bind([…])` for `$1`, `$2`, …
- `Statement::bind_named([("id", …)])` for `$id`
- `Statement::bind_json(&value)` for a JSON array or object

A parameter without a value, or a value without a parameter, is an error that names it.

## Table names

`table_name(namespace, name)` gives the exact SQL name of a table, quoted where it has to be, and
an error for the few names SQL cannot express, such as a namespace level that contains a dot.
`Lens::tables` returns the same name in each entry's `sql`.

## Contract checks as proof

`Lens::check` returns one `TableReport` per contract and table. `evidence::Requirement` verifies that a
report proves the rules you depend on, for one snapshot of one table, and lists what is missing
otherwise: see [Proof that certain rules passed](@/docs/quality.md#proof-that-certain-rules-passed).

## Fast lookups

A lookup by key (`WHERE order_id = $1`) reads little when the table's layout lets it skip:

1. **Files**, by partition values and column bounds in the manifests. Partition or sort by the key.
2. **Row groups**, by the statistics in each Parquet footer.
3. **Pages**, by the page index. Rows of pages that cannot match are not decoded, and neither are
   their other columns. This needs pages smaller than the row group: many writers put up to 20,000
   rows in a page, so lower the page's row limit (say, to 1,000) in tables made for lookups.

`provenance.tables[].files` and `bytes` show what one lookup cost. On tables with restrictions for
the caller, only the catalog's row filter skips files
([why](@/docs/restrictions.md#where-they-are-applied)).
