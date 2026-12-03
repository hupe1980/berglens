+++
title = "Documentation"
description = "How berglens answers SQL and metric questions over Apache Iceberg under each caller's identity, enforces the catalog's row filters and column masks, checks data contracts and serves AI agents over MCP."
sort_by = "weight"
template = "docs-section.html"
page_template = "docs-page.html"
+++

berglens is a read-only lens over any Apache Iceberg REST catalog. It answers SQL and metric
questions for people (a CLI and a web UI), AI agents (MCP) and tools (HTTP, Arrow Flight SQL) —
always as the person asking, always inside the restrictions the catalog sets.

Start with [Getting started](@/docs/getting-started.md): one command, no configuration file. To see
what you get, look at [the UI](@/docs/ui.md). Before you put real data behind it, read
[Read restrictions](@/docs/restrictions.md) and [Identity](@/docs/identity.md) — they are why the
answers can be trusted.

**Scope.** berglens reads: it never writes tables, is not a catalog, runs no language model and
keeps no lineage store of its own. Data files are Parquet, on S3-compatible storage, behind HTTP(S)
pre-signed URLs, or local (development).
