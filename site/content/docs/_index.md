+++
title = "Documentation"
description = "Query, govern and check Apache Iceberg tables with berglens: SQL, metrics, data contracts, read restrictions, MCP for AI agents and operations."
sort_by = "weight"
template = "docs-section.html"
page_template = "docs-page.html"
[extra]
seo_title = "Docs: query and govern Apache Iceberg"
+++

berglens is a read-only query layer over any Apache Iceberg REST catalog. It answers SQL and metric
questions for people (a CLI and a web UI), AI agents (MCP) and tools (HTTP, Arrow Flight SQL), as the
person asking and inside the restrictions the catalog sets.

Start with [Getting started](@/docs/getting-started.md): one command, no configuration file. Before you
put real data behind it, read [Read restrictions](@/docs/restrictions.md) and
[Identity](@/docs/identity.md).

**Scope.** berglens reads: it never writes tables, is not a catalog, runs no language model and
keeps no lineage store of its own. Data files are Parquet, on S3-compatible storage, behind HTTP(S)
pre-signed URLs, or local (development). The catalog must accept bearer tokens; request signing
(SigV4, as AWS Glue needs) is not supported.
