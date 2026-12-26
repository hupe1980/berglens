+++
title = "Getting started"
description = "Install berglens, connect it to an Iceberg REST catalog, and run your first governed SQL query from the terminal, the web UI or an AI agent."
weight = 1
[extra]
seo_title = "Getting started: query an Iceberg REST catalog"
+++

berglens needs one thing: the URL of an Iceberg REST catalog that accepts bearer tokens, such as
Polaris, Lakekeeper, Gravitino, Unity Catalog, Nessie or rustberg. It reads table metadata from the
catalog and data files from object storage. It never writes either.

## Install

```bash
brew install hupe1980/tap/berglens   # macOS (Apple Silicon) and Linux (x86_64, arm64)
cargo install berglens               # needs Rust 1.95+ and protoc; the UI is included
```

Every release also carries one archive per
platform (`berglens-v<version>-<target>.tar.gz`, a static binary on Linux) with a `.sha256` beside
it and all of them in `checksums.txt`:

```bash
sha256sum -c checksums.txt --ignore-missing
```

The container image is `ghcr.io/hupe1980/berglens` (amd64 and arm64, distroless, non-root): see
[Operating berglens](@/docs/operating.md#container-image).

## Ask from the terminal

```bash
export BERGLENS_CATALOG=https://catalog.example/api/catalog
export BERGLENS_TOKEN=…        # your token for the catalog

berglens tables                # what you can see; 🔒 marks restricted tables
berglens query "select region, count(*) from sales.orders group by region"
```

```text
+--------+----------+
| region | count(*) |
+--------+----------+
| EU     | 5        |
+--------+----------+
 1 row · 41 ms · 1 file read · 6.2 KiB
 sales.orders @ 6512379044   🔒 rows filtered on region · email masked (mask-alphanum)
 identity direct · planning server · request 019ad3c2-…
```

The footer is the answer's **provenance**: which tables and snapshots were read, which of the
catalog's restrictions applied to you, and the request id the catalog's audit trail knows this read
by. `--format json` or `--format csv` writes rows to stdout and provenance to stderr, so you can pipe;
decimals stay exact ([values in JSON](@/docs/configuration.md#values-in-json)).

Tables are addressed as `namespace.table`; a nested namespace is quoted: `"a.b".t`.

## Open the UI

```bash
berglens serve --catalog https://catalog.example/api/catalog
open http://127.0.0.1:7070/ui/
```

Paste your token under **Token** (it stays in that browser tab). Ask a question in the box, or open
a table. See [The UI](@/docs/ui.md).

On any address other than loopback, `serve` refuses to start until you choose how callers are
identified — see [Identity](@/docs/identity.md). Reached by a name (`https://lens.example.com`,
`http://berglens:7070`), it also needs to know that name: see
[Operating berglens](@/docs/operating.md#container-image).

## Add metrics and contracts

```bash
export BERGLENS_MODELS=models/         # Apache Ossie models: models/**/*.ossie.yaml
export BERGLENS_CONTRACTS=contracts/   # ODCS contracts: contracts/**/*.odcs.yaml

berglens metrics
berglens metric orders.total_revenue --by customers.region
berglens check                         # exit 1 when a blocking rule fails
```

Next: [Metrics](@/docs/metrics.md), [Data contracts](@/docs/quality.md),
[MCP for agents](@/docs/mcp.md).
