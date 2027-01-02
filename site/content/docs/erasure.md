+++
title = "Erasure check"
description = "Check a GDPR erasure on Apache Iceberg: which snapshots, branches and tags still hold a subject's rows, and when expiry can remove them."
weight = 24
[extra]
seo_title = "GDPR erasure check for Apache Iceberg"
+++

Deleting a subject's rows from an Iceberg table does not erase them. Every retained snapshot still
holds them until snapshot expiry removes it, and a tag or branch holds its snapshot for as long as
it exists. To answer a request under GDPR article 17 you need to know where the data can still be
read, and until when.

```bash
berglens erasure --table shop.customers --where "customer_id = 'C1'"
```

```text
🧹 shop.customers where customer_id = 'C1'
   main now: 0 rows
   ❌ not erased — readable in 2 snapshots:
     6512379044412345678  2026-11-28  1 row     expires after 2026-12-03T09:12:00Z
     3284720416937932575  2026-11-20  1 row     held by tag v1 until it is removed
```

berglens counts the matching rows at `main` and in every retained snapshot, newest first (at most
50, within one request's time budget). For each snapshot that still has them, it says what keeps
it:

| Held by | Until |
|---|---|
| `main` | the rows are deleted from the table |
| a tag | the tag is removed, or its age passes `max-ref-age-ms` (on the tag, or `history.expire.max-ref-age-ms`) |
| a branch's history | it is no longer among the branch's newest `min-snapshots-to-keep` and older than its `max-snapshot-age-ms` (each set on the branch, else `history.expire.min-snapshots-to-keep`, default 1, and `history.expire.max-snapshot-age-ms`, default 5 days) |
| expiry | in no branch's history: older than `history.expire.max-snapshot-age-ms` |

A snapshot in several branches' histories, or also tagged, stays until the last of them lets it go.
Expiry times are estimates: they hold only if an expiry job runs. When `main`'s current snapshot
could not be counted (time budget), the result says so instead of showing 0 rows.

**The verdict is strict.** It says *erased* only when every retained snapshot was scanned, none
matched, and your view of the table is unrestricted. Otherwise it gives the reason: a count over a
row-filtered or masked view proves nothing about the whole table, and an unscanned snapshot proves
nothing either. Nor does a snapshot with delete files, or one that does not say whether it has any:
delete files hide rows from queries, but the data files still hold them until a compaction rewrites
them. The command exits 0 only when the data is erased, so it can run as a compliance
check.

**It is about one table.** `table_uuid` in the JSON result names it. Rows of a table that takes over the
name meanwhile are never counted.

**It shows no data.** The result has counts per snapshot, never values. The predicate is a single
condition on the table's columns: no subquery, aggregate, window or second statement. It runs under
your identity, like every query.

<figure class="shot">
<a href="../../screenshots/erasure.webp" aria-label="Open the full-size screenshot: The erasure check on a table page">
<picture>
<source srcset="../../screenshots/erasure-dark.webp" media="(prefers-color-scheme: dark)">
<img src="../../screenshots/erasure.webp" alt="Erasure check for id = 8: main has 0 rows, still readable in 1 snapshot held by branch audit until it is removed" width="2152" height="326" loading="lazy" decoding="async">
</picture>
</a>
<figcaption>Gone from main, still readable in a branch.</figcaption>
</figure>

The same check is `POST /v1/erasure {"table": "…", "where": "…"}`, and the **Erasure check** card on
each table's page in the UI.
