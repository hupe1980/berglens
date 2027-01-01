+++
title = "MCP for AI agents"
description = "Connect Claude, ChatGPT or any MCP client to Apache Iceberg: governed metrics, contract checks and scoped SQL, under the user's identity."
weight = 12
[extra]
seo_title = "MCP server for Apache Iceberg"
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
| `last_publishable` | when the verdict is no: the newest snapshot of main that passes, and `read_as`, its name in SQL |
| `list_products`, `describe_product` | the [data products](@/docs/products.md): owners, purpose, support, ports and the tables you can read (listed when products are loaded) |
| `query_sql` | one read-only SQL statement — **only** with scope `berglens:sql` |

All tools are read-only, declare input and output schemas, and return structured results. Errors are
tool results with a code — an Ossie code such as `E_AMBIGUOUS_PATH`, `forbidden`, or
`invalid-arguments` for an argument the tool does not know — so the agent can fix its call. A tool the
server does not offer is a protocol error (`-32602`). Values follow the
[rules for JSON](@/docs/configuration.md#values-in-json): decimals are strings.
Value search runs as the user, so a masked column is only searchable in its masked form.

When a `query_metric` call asks a [verified query](@/docs/metrics.md#verified-queries), the result
carries `verified` (question, by, at), so the agent can tell the user it is an owner-checked answer.

`check_table` lets an agent say "this table last updated 3 days ago, past its 1-day SLA" instead of
answering from stale data. It returns `publishable`, the blocking `failed` rules, the `skipped` ones,
what the check covered (`coverage`: the whole `table`, or a `restricted` view) and every result
with `actual`, `expected` and `unit`, all computed over the user's own rows. The SQL it runs comes
from your contracts, not from the agent, so it needs no SQL scope.

## Answers you can see

In hosts that support [MCP Apps](https://modelcontextprotocol.io/extensions/apps/overview), such as
Claude, ChatGPT, VS Code and Goose, an answer is not only text for the model. `query_metric`,
`query_sql` and `check_table` name a view (`ui://berglens/answer`), and the host shows it next to
the conversation:

- the verified mark, the table and the bars;
- the tables and snapshots read, and the policy that applied;
- the SQL, folded;
- or, for a check, the verdict and every rule.

<figure class="shot">
<a href="../../screenshots/mcp-app.webp" aria-label="Open the full-size screenshot: A verified answer rendered as an MCP app view">
<picture>
<source srcset="../../screenshots/mcp-app-dark.webp" media="(prefers-color-scheme: dark)">
<img src="../../screenshots/mcp-app.webp" alt="The MCP app view: the verified mark, a table and bars of revenue and returns by region, tables read and the policy applied" width="1520" height="1312" loading="lazy" decoding="async">
</picture>
</a>
<figcaption>The answer an agent got, as the person in the chat sees it.</figcaption>
</figure>

The view is one self-contained page: it loads nothing, sends nothing and renders values as text, so
the host's strictest default policy is enough. Hosts without MCP Apps get the text and structured
results.

## Connecting

```json
{ "mcpServers": { "lake": { "url": "https://lens.example.com/mcp" } } }
```

MCP needs `exchange` or `service` identity: the protocol forbids passing a client's token through, so
in `direct` mode there is no MCP. Unauthenticated requests get `401` with a `WWW-Authenticate`
header pointing at the server's protected-resource metadata (RFC 9728), which tells the client
where to sign in.

## Servers: a few tools each

Each configured server is served at `/mcp/<name>` and binds a few tools to the objects they may touch:

```toml
[[mcp.servers]]
name = "finance"                 # https://lens.example.com/mcp/finance
tools = ["metrics"]              # list_metrics, search, explain, query_metric, products
models = ["shop"]                # only this model's metrics

[[mcp.servers]]
name = "ops"
tools = ["check", "sql"]         # check_table, last_publishable, query_sql
tables = ["sales.*"]             # checks and SQL stay inside these tables (`**`: any depth)
scope = "berglens:ops"           # tokens must carry this scope
rows = 1000                      # row cap below budget.rows
```

| Group | Tools | Bound by |
|---|---|---|
| `metrics` | `list_metrics`, `search`, `explain`, `query_metric`, `list_products`, `describe_product` | `models` (the metric tools) |
| `check` | `check_table`, `last_publishable` | `tables` |
| `sql` | `query_sql` (also needs `berglens:sql` on exchange tokens) | `tables`, checked against the tables the query actually read; `models` for `AGG()` |

A binding that limits nothing the server offers is refused at start, so it is never mistaken for a
limit: `tables` needs `check` or `sql`, `models` needs `metrics` or `sql`, a server with `metrics` and
`tables` must also name its `models`, and a pattern needs its namespace (`sales.orders`).

**Outside its tables, a table does not exist for the server.** `query_sql` resolves only matching
tables, so another table cannot be read. It does not appear in `information_schema` or `SHOW`, and
planning, `DESCRIBE`, `EXPLAIN` and error messages (including "did you mean") never name it or
reveal its columns. Patterns match per namespace level and are case-sensitive: `sales.*` is every
table directly in `sales`, not in `sales.eu` (write `sales.**` for that).

**Every caller sees only what works for them.** `tools/list` lists the metric tools only if the
caller can load one of the server's datasets. The check tools appear only if they can load a covered
table, and their `table` argument is an enum of exactly those tables, so a table they cannot see is
not even named, and neither is it in error messages. Calls are checked the same way.

Each server is its own OAuth protected resource. Its metadata is at
`/.well-known/oauth-protected-resource/mcp/<name>`, and a token without the server's `scope` gets
`403` with `WWW-Authenticate: … error="insufficient_scope"`. A `scope` needs `exchange` identity:
in `service` mode there is no inbound token to carry it, so berglens refuses to start. Give raw SQL a
server of its own: beside a semantic layer, it lets an agent go around the metrics.

Without `[[mcp.servers]]`, one server at `/mcp` offers `metrics` and `check`, plus `query_sql` to
exchange tokens carrying `berglens:sql`. In `service` mode, SQL comes only from a server that lists
`sql`.

**Edits go live without a restart.** Model and contract files are re-read when they change. An edit
that does not load (a YAML error, a verified query that no longer compiles) is reported and the
previous definitions stay in service. Changes to the servers themselves need a restart.

## Browsers

MCP endpoints sit behind the same `Host` and `Origin` check as every route (see
[who may call the server](@/docs/configuration.md#who-may-call-the-server)). Reached by a name other
than a loopback one, berglens needs `server.public_url` or `server.allowed_hosts`; the `403` a client
gets otherwise says so.
