+++
title = "The UI"
description = "The berglens web UI: ask in plain words or SQL, see the tables read and the policy applied, and check contracts, products and table health."
weight = 2
[extra]
seo_title = "Web UI for Apache Iceberg"
+++

`berglens serve` includes a web UI at `/ui/`. It has four places: Ask, Tables,
Products and Health. All show only what the catalog lets *you* see: every request carries your token.
Signing out clears what is on the page.

## Ask

One box. Type a metric in plain words — `total_revenue by region where customers.segment = 'SMB'` —
or SQL. Suggestions complete metric names (and their synonyms), then the dimensions those metrics
can be grouped by. Questions an owner [verified](@/docs/metrics.md#verified-queries) come first,
both among the examples and in the suggestions, and typing one exactly runs the checked query. The
answer is marked *Verified*, with who checked it and when, and comes with a chart when there is one
dimension and with its provenance: the SQL that ran, the tables and snapshots read, and the policy
that applied. Numbers are grouped and never rounded: a decimal shows every digit it has.

<figure class="shot">
<a href="../../screenshots/ask.webp" aria-label="Open the full-size screenshot: Ask: the verified question SMB revenue and returns by region, marked verified, with a bar chart, the tables read and the policy applied">
<picture>
<source srcset="../../screenshots/ask-dark.webp" media="(prefers-color-scheme: dark)">
<img src="../../screenshots/ask.webp" alt="Ask: the verified question SMB revenue and returns by region, marked verified, with a bar chart, the tables read and the policy applied" width="2720" height="1720" loading="lazy" decoding="async">
</picture>
</a>
<figcaption>A verified question. Regions without orders or returns keep their row (Ossie's NULL group).</figcaption>
</figure>

An analyst whose view the catalog restricts sees the same table differently — and the page says so:

<figure class="shot">
<a href="../../screenshots/ask-restricted.webp" aria-label="Open the full-size screenshot: An analyst&#39;s SQL answer with emails masked, cards showing the last four digits and only EU rows">
<picture>
<source srcset="../../screenshots/ask-restricted-dark.webp" media="(prefers-color-scheme: dark)">
<img src="../../screenshots/ask-restricted.webp" alt="An analyst&#39;s SQL answer with emails masked, cards showing the last four digits and only EU rows" width="2720" height="1720" loading="lazy" decoding="async">
</picture>
</a>
<figcaption>Rows filtered on region, emails masked, cards showing the last four digits.</figcaption>
</figure>

A question is a link (`/ui/#/ask?q=…`): share it, and the recipient sees their own answer.

## Tables and a table

**Tables** lists every table the catalog lets you see; 🔒 marks those it restricts for you. A table
page shows the current snapshot, the table's UUID, the policy for you (which rows and columns are
restricted — never the filter's values), retention, the schema with masked columns marked, the data contracts that
cover it (with **Run checks**), the metrics built on it, and recent quality runs.

<figure class="shot">
<a href="../../screenshots/table.webp" aria-label="Open the full-size screenshot: The table page for sales.orders">
<picture>
<source srcset="../../screenshots/table-dark.webp" media="(prefers-color-scheme: dark)">
<img src="../../screenshots/table.webp" alt="The table page for sales.orders" width="2720" height="1720" loading="lazy" decoding="async">
</picture>
</a>
<figcaption>sales.orders for the analyst: restricted rows, two masked columns, a contract and its last runs.</figcaption>
</figure>

When a table has branches or tags, the page lists them with their snapshot and row count. Each
one has **Query**, which opens Ask on `"table@ref"`, and, when a contract covers the table,
**Check**. Check gives that ref's verdict in its row: write-audit-publish without leaving the page.

<figure class="shot">
<a href="../../screenshots/table-refs.webp" aria-label="Open the full-size screenshot: The table page for sales.events with branch audit checked">
<picture>
<source srcset="../../screenshots/table-refs-dark.webp" media="(prefers-color-scheme: dark)">
<img src="../../screenshots/table-refs.webp" alt="The table page for sales.events: branch audit has 9 rows and 2 blocking failures; tag v1 has 3 rows" width="2720" height="1720" loading="lazy" decoding="async">
</picture>
</a>
<figcaption>Branch audit is checked before it is published: two blocking failures, so it is not merged.</figcaption>
</figure>

The **Erasure check** card takes a condition such as `customer_id = 'C1'` and shows every retained
snapshot that still holds matching rows, and what keeps it there (see
[erasure check](@/docs/erasure.md)).

## Products

**Products** lists the [data products](@/docs/products.md): what each is for, who owns it, how to get
help, and its output ports with their contracts and the tables behind them that you can read.

## Health

**Health** answers "is anything broken right now?". It checks every table a data contract covers, as you
and under your restrictions, and lists the broken ones first; tables hidden from you are only counted.
Each row shows the verdict, how fresh the table is ("updated 3.2 h ago"), how much the last write
changed it ("+50 % since the last snapshot"), the failing rules by name, and a link to the table. Expand
a row for every result. The page runs the checks when it opens, four tables at a time, and never caches
them: another user's restrictions give other numbers.

<figure class="shot">
<a href="../../screenshots/health.webp" aria-label="Open the full-size screenshot: The Health page with one table not publishable">
<picture>
<source srcset="../../screenshots/health-dark.webp" media="(prefers-color-scheme: dark)">
<img src="../../screenshots/health.webp" alt="The Health page: sales.orders not publishable with three failing rules named; sales.events publishable, updated seconds ago, +100 % since the last snapshot" width="2720" height="1720" loading="lazy" decoding="async">
</picture>
</a>
<figcaption>Broken first: what fails, how fresh, how much the last write changed.</figcaption>
</figure>

## Security

The UI is static files embedded in the binary. It loads nothing from another origin, keeps the token
in `sessionStorage` only, sends it as an `Authorization` header (never a cookie) and renders every value
as text. Its responses carry a strict Content-Security-Policy, `frame-ancestors 'none'` and `nosniff`.
The server refuses requests other sites' pages send to it, which matters where no token is needed (see
[who may call the server](@/docs/configuration.md#who-may-call-the-server)).

`--no-default-features` builds berglens without the UI: there is no `/ui/`. A build from source that has
the feature on but no built UI (`just ui`) serves a page there that says how to build it.
