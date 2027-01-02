+++
title = "Data products"
description = "Publish ODPS data products on Apache Iceberg: owners, support channels and output ports, checked against their data contracts."
weight = 23
[extra]
seo_title = "Data products (ODPS) for Apache Iceberg"
+++

A data product is what a team offers: a purpose, an owner, a place to ask, and the tables you can use.
berglens reads products in the [Open Data Product
Standard](https://github.com/bitol-io/open-data-product-standard) (ODPS 1.1) and joins them to your
[data contracts](@/docs/quality.md): each output port names a contract by `contractId`, and the
contract's schema objects are the tables.

```yaml
apiVersion: v1.1.0
kind: DataProduct
id: sales
name: Sales
status: active
domain: commerce
description:
  purpose: Orders and order events as the shop records them.
  limitations: EU orders only before 2026-03.
team:
  members:
    - {username: ann, name: Ann, role: owner}
support:
  - {channel: "#sales-data", url: "https://chat.example/sales-data", tool: slack}
outputPorts:
  - {name: orders, type: tables, contractId: orders-contract, version: 1.2.0}
  - {name: events, type: tables, contractId: events-contract}
```

```bash
export BERGLENS_PRODUCTS=products/     # *.odps.yaml, next to BERGLENS_CONTRACTS
berglens products
```

```text
📦 Sales (sales) · active · commerce · owner Ann
   Orders and order events as the shop records them.
   ↳ orders · orders-contract → sales.orders
   ↳ events · events-contract → sales.events
```

ODPS has no owner field: berglens shows the team members whose `role` is `owner`, or else the team's
name.

A port's `version` is the version of its contract. Each port says how the two meet, as
`contract_status`: `matched`; `unversioned`, when the port names no version; `version-mismatch`, when
that version is not loaded (the one that is loaded is shown beside it); `not-loaded`; or `none`, for a
port without a contract.

A file that is not a `DataProduct`, or that repeats a product id, stops the load. While serving, product files are
re-read when they change, and a broken edit keeps the previous version.

## Telling the owner

Give a product an observability management port, and berglens posts a notice there whenever a
table behind its output ports fails its contract:

```yaml
managementPorts:
  - {name: alerts, content: observability, type: rest, url: "https://hooks.slack.com/services/…"}
```

```json
{"text": "❌ sales.orders is not publishable under orders-contract (snapshot 6512…): orders.region.duplicates 8 (expected = 0)",
 "product": "sales", "table": "sales.orders", "ref": null, "table_uuid": "0f2f…", "snapshot_id": "6512…",
 "contract": "orders-contract", "run_id": "…", "failed": [ … ]}
```

The `text` line is what Slack and Teams incoming webhooks show. Every check path can send one: the
CLI, the HTTP API, MCP `check_table` and the scheduler. To keep the channel useful:

- **Once per failure.** A failing snapshot is announced once per contract and process, and once more when
  it failed on a branch and is then published to `main`. Another notice follows only when a rule fails
  that none has named, for example after the contract changed, or when the table is dropped and created
  again. A notice your receiver did not accept is sent again: the scheduler repeats the check at its next
  interval.
- **Only the table's state.** A check run under read restrictions describes one caller's rows,
  not the table, so it never notifies.
- **No data.** Rule results only, never sample values.
- **No leaked webhooks.** The URL must be `https` (or `http` to a loopback host), and it is never
  shown by any API, the UI or the CLI: webhook URLs are usually secrets. Products with alerts show
  *alerts on*.

## Where products show up

<figure class="shot">
<a href="../../screenshots/products.webp" aria-label="Open the full-size screenshot: The Products page with the Sales product checked">
<picture>
<source srcset="../../screenshots/products-dark.webp" media="(prefers-color-scheme: dark)">
<img src="../../screenshots/products.webp" alt="The Products page: Sales, owned by Ann, with orders failing five blocking rules, events publishable, and an archive port whose contract is not loaded" width="2720" height="1720" loading="lazy" decoding="async">
</picture>
</a>
<figcaption>One product: owner, where to ask, and each port's contract and tables, checked live as you.</figcaption>
</figure>

- **Products** in the UI lists each product with its purpose, owner, support channels and ports.
  **Check** runs the contracts of its output ports, live and as you, and marks each table
  publishable or failing.
- A table's page links to the products that offer it.
- `GET /v1/products` and `GET /v1/products/{id}` return the same, as JSON.
- Agents get `list_products` and `describe_product` (in the MCP `metrics` group) and can follow up
  with `check_table`.

**You see only tables you can read.** The product text is published by its team, so everyone sees
it. A port's tables, though, are listed only if your catalog lets you load them. A table hidden
from you is not even named.
