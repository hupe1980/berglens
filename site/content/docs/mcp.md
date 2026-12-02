+++
title = "MCP for AI agents"
description = "Connect Claude, ChatGPT or any MCP client to berglens: governed metrics, search over names, synonyms and values, data-contract verdicts, and SQL behind its own scope — every call under the user's identity."
weight = 12
+++

`berglens serve` exposes a [Model Context Protocol](https://modelcontextprotocol.io/) endpoint at
`/mcp` (streamable HTTP, protocol revision 2026-07-28, stateless). An agent gets tools to find and
answer metric questions; the answers carry the same restrictions and provenance as everywhere else.
berglens itself calls no language model.

## Tools

| Tool | What it does |
|---|---|
| `list_metrics` | metrics, the dimensions each can be grouped by, and the verified queries |
| `search` | verified questions first (with the query that answers them), then metrics and fields by name, description or synonym, and dimension values containing the text ("Germany") |
| `explain` | the SQL a metric question becomes, and any assumptions — without running it |
| `query_metric` | rows and provenance for `{dimensions, metrics, filter}` |
| `check_table` | can this table be trusted right now? Its contract's verdict — rules, freshness, volume change — on the current snapshot or a `ref` (listed when [contracts](@/docs/quality.md) are loaded) |
| `query_sql` | one read-only SQL statement — **only** with scope `berglens:sql` |

All tools are read-only, declare input and output schemas, and return structured results. Errors are
tool results with a code — an Ossie code such as `E_AMBIGUOUS_PATH`, or `forbidden` — so the agent can
fix its call. Value search runs as the user, so a masked column is only searchable in its masked form.
When a `query_metric` call asks a [verified query](@/docs/metrics.md#verified-queries), the result
carries `verified` (question, by, at), so the agent can tell the user it is an owner-checked answer.

`check_table` lets an agent say "this table last updated 3 days ago, past its 1-day SLA" instead of
answering from stale data. It returns `publishable`, the blocking `failed` rules and every result
with `actual`, `expected` and `unit`, all computed over the user's own rows. The SQL it runs comes
from your contracts, not from the agent, so it needs no SQL scope.

## Connecting

```json
{ "mcpServers": { "lake": { "url": "https://lens.example.com/mcp" } } }
```

MCP needs `exchange` or `service` identity: the protocol forbids passing a client's token through, so
in `direct` mode there is no `/mcp`. Unauthenticated requests get `401` with a `WWW-Authenticate`
header pointing at `/.well-known/oauth-protected-resource` (RFC 9728), which tells the client where
to sign in.

## SQL is opt-in

Raw SQL lets an agent bypass the model's definitions. `query_sql` is therefore neither listed nor
callable unless the user's token carries `berglens:sql` (in `service` mode: `mcp.sql = true`). The
check runs on every call, not only when listing tools.

## Browsers

Requests from a browser `Origin` not listed in `server.allowed_origins` are refused, and `Host` must
be one of `server.allowed_hosts` (loopback names by default) — protection against DNS rebinding of a
locally running server.
