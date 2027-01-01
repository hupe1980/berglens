+++
title = "Security model"
description = "What berglens guarantees and how: read-only access, per-caller identity, fail-closed Iceberg restrictions, query budgets, no printed secrets."
weight = 32
[extra]
seo_title = "Security model: governed reads on Apache Iceberg"
+++

berglens sits between people (and agents) and data they may only partly see. These are the
properties it is built to keep, each covered by tests:

| Property | How |
|---|---|
| **Never writes your tables** | read-only SQL options; no object store a plan could write to; the only file it writes is the lineage file you name |
| **Reads as the caller** | three explicit identity modes; inbound tokens exchanged, never forwarded; restrictions, credentials, plans and results never reused; cached metadata files kept apart per credential |
| **Restrictions cannot leak** | applied inside the scan before any user expression; no statistics on restricted tables; `EXPLAIN` and errors without filter values; anything unappliable fails the query |
| **No ambient credentials** | restricted and server-planned tables read only through credentials or URLs the catalog returned; local files only with a loopback catalog |
| **No file access through SQL** | no URL tables, no local file system, no object-store registry — for SQL and Substrait alike |
| **Bounded** | row, time, memory and temporary-disk budgets; a concurrency limit; response-size and pagination limits on catalog calls |
| **Secrets stay secret** | tokens and signatures never in logs, errors, provenance or `Debug` output; signed URLs shown without their query string |
| **Transport** | `https` to catalog, identity provider and lineage receiver (loopback excepted); TLS for the HTTP and gRPC ports is the deployment's |
| **Other sites' pages** | every route but the health probes refuses an unknown `Host` (DNS rebinding) and a browser request from another origin (cross-site calls), also in `service` mode, where no token is needed |
| **MCP** | OAuth protected-resource metadata, audience-checked tokens, scope-gated SQL; metric definitions only for callers who can read data behind them |
| **Exact** | decimals and large integers as strings, unknown keys refused, a value that cannot be written is an error — never a rounded number or a silently different question |
| **UI** | static, same-origin, strict CSP, never framed, token in session storage only, all data rendered as text |

**What it cannot do for you.** The catalog decides, berglens enforces: whoever runs the catalog has to
trust the berglens in front of it, because berglens receives the raw files and removes the rows
and values itself. A caller who holds storage credentials of their own can read the files without
berglens. Results that do not fit in memory go to temporary files, readable by the account berglens runs
as; `budget.spill = 0` turns that off.

Dependencies are pinned in `Cargo.lock` and gated by `cargo deny` (advisories, licences, sources).

Report a vulnerability privately through GitHub's security advisories for the repository.
