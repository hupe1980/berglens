+++
title = "Security model"
description = "What berglens guarantees and how: read-only by construction, per-caller identity, fail-closed Iceberg restrictions, no ambient credentials, budgets, and secrets that are never printed."
weight = 31
+++

berglens sits between people (and agents) and data they may only partly see. These are the
properties it is built to keep, each covered by tests:

| Property | How |
|---|---|
| **Never writes your tables** | read-only SQL options; no object store a plan could write to; the only file it writes is the lineage file you name |
| **Reads as the caller** | three explicit identity modes; inbound tokens exchanged, never forwarded; nothing cached across callers |
| **Restrictions cannot leak** | applied inside the scan before any user expression; no statistics on restricted tables; `EXPLAIN` and errors without filter values; anything unappliable fails the query |
| **No ambient credentials** | restricted and server-planned tables read only through credentials or URLs the catalog returned; local files only with a loopback catalog |
| **No file access through SQL** | no URL tables, no local file system, no object-store registry — for SQL and Substrait alike |
| **Bounded** | row, time and memory budgets; a concurrency limit; response-size and pagination limits on catalog calls |
| **Secrets stay secret** | tokens and signatures never in logs, errors, provenance or `Debug` output; signed URLs shown without their query string |
| **Transport** | `https` to catalog, identity provider and lineage receiver (loopback excepted); TLS for the HTTP and gRPC ports is the deployment's |
| **MCP** | OAuth protected-resource metadata, audience-checked tokens, scope-gated SQL, `Host` and `Origin` checks |
| **UI** | static, same-origin, strict CSP, never framed, token in session storage only, all data rendered as text |

Dependencies are pinned in `Cargo.lock` and gated by `cargo deny` (advisories, licences, sources).

Report a vulnerability privately through GitHub's security advisories for the repository.
