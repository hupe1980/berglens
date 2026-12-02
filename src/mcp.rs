//! The MCP endpoint: governed metrics for agents.
//!
//! Each configured server ([`crate::config::McpServer`]) offers some of the read-only tools —
//! `list_metrics`, `search`, `explain`, `query_metric`, `list_products`, `describe_product` (group
//! `metrics`), `check_table` (`check`) and
//! `query_sql` (`sql`) — bound to its models and table patterns, and lists only the tools and tables
//! the caller's credential can reach. The endpoint is stateless: an axum layer in front of it
//! authenticates every HTTP request and places the caller in the request extensions, which rmcp
//! hands to the handler. Nothing about a caller outlives its request.

use std::sync::Arc;

use rmcp::handler::server::ServerHandler;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Implementation,
    JsonObject, ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
    ToolAnnotations,
};
use rmcp::service::{RequestContext, RoleServer};
use serde_json::{Value, json};

use crate::config::{McpServer, ToolGroup};
use crate::error::Error;
use crate::identity::CatalogCredential;
use crate::semantic::{self, MetricQuery};
use crate::server::AppState;
use crate::session::QueryOutput;
use crate::trace::Correlation;

/// The MCP app view that renders answers and verdicts in hosts that support MCP Apps.
pub const VIEW_URI: &str = "ui://berglens/answer";
/// Its MIME type (MCP Apps 2026-01-26).
pub const VIEW_MIME: &str = "text/html;profile=mcp-app";

/// The view page, when this build has the UI.
fn view() -> Option<String> {
    #[cfg(feature = "ui")]
    {
        crate::ui::app_view()
    }
    #[cfg(not(feature = "ui"))]
    {
        None
    }
}

/// `_meta` naming the view, for a tool whose result it can render (the flat key is for hosts on
/// the pre-release form).
fn view_meta() -> Option<rmcp::model::MetaObject> {
    view()?;
    let mut m = rmcp::model::MetaObject::new();
    m.0.insert("ui".into(), json!({"resourceUri": VIEW_URI}));
    m.0.insert("ui/resourceUri".into(), json!(VIEW_URI));
    Some(m)
}

/// The scope that unlocks `query_sql`.
pub const SQL_SCOPE: &str = "berglens:sql";

/// The caller of one MCP HTTP request, resolved by the auth layer.
#[derive(Debug, Clone)]
pub struct McpCaller {
    /// Credential for the catalog.
    pub credential: CatalogCredential,
    /// Correlation.
    pub correlation: Correlation,
    /// Whether `query_sql` is allowed.
    pub sql: bool,
}

/// The MCP service of one server; one per HTTP request (stateless).
#[derive(Clone)]
pub struct McpService {
    state: AppState,
    server: Arc<McpServer>,
}

impl McpService {
    /// A service for `server` over the shared state.
    pub fn new(state: AppState, server: Arc<McpServer>) -> Self {
        Self { state, server }
    }

    /// The server's models (all when it names none).
    fn models(&self) -> semantic::Models {
        self.state.defs.get().models.subset(&self.server.models)
    }

    /// The lens with the server's row cap.
    fn lens(&self) -> crate::session::Lens {
        match self.server.rows {
            Some(r) => self.state.lens.with_rows(r),
            None => self.state.lens.clone(),
        }
    }

    /// Of `tables` (`ns.table`), those the caller's credential loads.
    async fn loadable(&self, c: &McpCaller, tables: Vec<String>) -> Vec<String> {
        self.state
            .loadable(&c.credential, &c.correlation, tables)
            .await
    }

    /// Whether the caller can load at least one dataset of the server's models.
    async fn metrics_reachable(&self, c: &McpCaller) -> bool {
        let mut sources: Vec<String> = self
            .models()
            .all()
            .iter()
            .flat_map(|m| m.datasets.iter().map(|d| d.source.clone()))
            .collect();
        sources.sort();
        sources.dedup();
        for chunk in sources.chunks(8) {
            if !self.loadable(c, chunk.to_vec()).await.is_empty() {
                return true;
            }
        }
        false
    }

    /// Contract-covered tables inside the server's patterns that the caller can load.
    async fn checkable(&self, c: &McpCaller) -> Vec<String> {
        let mut tables: Vec<String> = self
            .state
            .defs
            .get()
            .contracts
            .targets(None, None)
            .into_iter()
            .map(|(_, _, ns, tbl)| format!("{}.{tbl}", ns.join(".")))
            .filter(|t| self.server.covers(t))
            .collect();
        tables.sort();
        tables.dedup();
        self.loadable(c, tables).await
    }
}

fn obj(v: Value) -> Arc<JsonObject> {
    Arc::new(v.as_object().cloned().unwrap_or_default())
}

fn query_schema() -> Value {
    let entry = |inner: &str| {
        json!({"oneOf": [
            {"type": "string", "description": "dataset.name or model-scoped metric name"},
            {"type": "object", "properties": {inner: {"type": "string"}, "alias": {"type": "string"}}, "required": [inner], "additionalProperties": false}
        ]})
    };
    json!({
        "type": "object",
        "properties": {
            "model": {"type": "string", "description": "Model name; optional when one model is loaded"},
            "dimensions": {"type": "array", "items": entry("field"), "description": "Fields to group by, e.g. customers.region"},
            "metrics": {"type": "array", "items": entry("metric"), "description": "Metrics, e.g. orders.total_revenue"},
            "filter": {"type": "string", "description": "Boolean expression over one dataset's fields, applied before aggregation, e.g. customers.segment = 'SMB'"}
        },
        "additionalProperties": false
    })
}

fn table_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "columns": {"type": "array", "items": {"type": "object", "properties": {"name": {"type": "string"}, "type": {"type": "string"}}}},
            "rows": {"type": "array", "items": {"type": "array"}},
            "truncated": {"type": "boolean"},
            "sql": {"type": "string"},
            "provenance": {"type": "object"}
        },
        "required": ["columns", "rows", "truncated", "provenance"]
    })
}

/// The tools a caller sees: metric tools when a model is reachable, `check_table` over exactly the
/// tables they may check, `query_sql` when theirs.
fn tools(metrics: bool, products: bool, checkable: &[String], sql: bool) -> Vec<Tool> {
    let ro = ToolAnnotations::from_raw(None, Some(true), Some(false), Some(true), Some(false));
    let mut v = Vec::new();
    if metrics {
        v.extend([
        Tool::new(
            "list_metrics",
            "List the governed metrics, the dimensions each can be grouped by, and the verified queries — questions an owner checked, with the query that answers them. Start here; prefer a verified query when one fits.",
            obj(json!({"type": "object", "properties": {"model": {"type": "string"}}, "additionalProperties": false})),
        )
        .with_raw_output_schema(obj(json!({"type": "object", "properties": {"metrics": {"type": "array"}}, "required": ["metrics"]})))
        .with_annotations(ro.clone()),
        Tool::new(
            "search",
            "Find metrics and fields by name, description or synonym, and dimension values containing the text (e.g. a country or product name). Use the returned names in query_metric.",
            obj(json!({"type": "object", "properties": {"query": {"type": "string"}, "limit": {"type": "integer", "minimum": 1, "maximum": 50}}, "required": ["query"], "additionalProperties": false})),
        )
        .with_raw_output_schema(obj(json!({"type": "object", "properties": {"matches": {"type": "array"}}, "required": ["matches"]})))
        .with_annotations(ro.clone()),
        Tool::new(
            "explain",
            "Show how a metric query will run — the SQL, the datasets joined and any assumptions — without running it. Errors carry Ossie codes such as E_AMBIGUOUS_PATH with a remedy.",
            obj(query_schema()),
        )
        .with_raw_output_schema(obj(json!({"type": "object", "properties": {"sql": {"type": "string"}, "columns": {"type": "array"}, "notes": {"type": "array"}}, "required": ["sql"]})))
        .with_annotations(ro.clone()),
        Tool::new(
            "query_metric",
            "Answer a metric question: metrics grouped by dimensions with an optional filter. Joins are chosen by the model; rows are never double-counted. Results include provenance (tables, snapshots, restrictions applied) and, when the query is one an owner verified, `verified` with who and when — say so in your answer.",
            obj(query_schema()),
        )
        .with_raw_output_schema(obj(table_schema()))
        .with_annotations(ro.clone()),
        ]);
    }
    if products {
        v.extend([
            Tool::new(
                "list_products",
                "List the data products: what each offers, who owns it, how to get help, and the tables behind its output ports (only tables you can read). Start here when the question is about a domain rather than a metric.",
                obj(json!({"type": "object", "properties": {}, "additionalProperties": false})),
            )
            .with_raw_output_schema(obj(json!({"type": "object", "properties": {"products": {"type": "array"}}, "required": ["products"]})))
            .with_annotations(ro.clone()),
            Tool::new(
                "describe_product",
                "Everything about one data product: purpose, limitations, usage, team and owners, support channels, input ports, and output ports with their contracts and tables. Use check_table on its tables to see whether they can be trusted right now.",
                obj(json!({"type": "object", "properties": {"id": {"type": "string", "description": "product id from list_products"}}, "required": ["id"], "additionalProperties": false})),
            )
            .with_raw_output_schema(obj(json!({"type": "object", "properties": {"id": {"type": "string"}, "output_ports": {"type": "array"}}, "required": ["id"]})))
            .with_annotations(ro.clone()),
        ]);
    }
    if !checkable.is_empty() {
        v.push(
            Tool::new(
                "check_table",
                "Can this table be trusted right now? Runs its data contract — rules, freshness, volume change — and returns publishable plus every result with actual and expected values. Call it before relying on a table; pass ref (a branch, tag or snapshot id) to judge a staged write before it is published.",
                obj(json!({"type": "object", "properties": {
                    "table": {"type": "string", "enum": checkable, "description": "namespace.table"},
                    "ref": {"type": "string", "description": "branch, tag or snapshot id; the current snapshot when omitted"},
                    "last_publishable": {"type": "boolean", "description": "instead: find the newest snapshot of main that passes, to read it as namespace.\"table@snapshot-id=<id>\""}
                }, "required": ["table"], "additionalProperties": false})),
            )
            .with_raw_output_schema(obj(json!({"type": "object", "properties": {
                "table": {"type": "string"}, "ref": {"type": ["string", "null"]}, "snapshot_id": {"type": ["string", "null"]},
                "publishable": {"type": "boolean"}, "failed": {"type": "array"}, "results": {"type": "array"}, "restricted": {"type": "boolean"}
            }, "required": ["table", "publishable", "failed", "results"]})))
            .with_annotations(ro.clone()),
        );
    }
    if let Some(meta) = view_meta() {
        for t in v.iter_mut() {
            if matches!(t.name.as_ref(), "query_metric" | "check_table") {
                t.meta = Some(meta.clone());
            }
        }
    }
    if sql {
        v.push(
            Tool::new(
                "query_sql",
                "Run one read-only SQL statement over the catalog's tables (namespace.table). Prefer query_metric for metrics: raw SQL does not apply the model's joins or definitions.",
                obj(json!({"type": "object", "properties": {"sql": {"type": "string"}}, "required": ["sql"], "additionalProperties": false})),
            )
            .with_raw_output_schema(obj(table_schema()))
            .with_annotations(ro),
        );
        if let (Some(meta), Some(t)) = (view_meta(), v.last_mut()) {
            t.meta = Some(meta);
        }
    }
    v
}

fn caller(ctx: &RequestContext<RoleServer>) -> Option<McpCaller> {
    ctx.extensions
        .get::<http::request::Parts>()
        .and_then(|p| p.extensions.get::<McpCaller>().cloned())
}

fn failure(code: &str, message: String) -> CallToolResult {
    let body = json!({"error": {"code": code, "message": message}});
    let mut r = CallToolResult::structured_error(body.clone());
    r.content = vec![ContentBlock::text(body.to_string())];
    r
}

fn from_error(e: Error) -> CallToolResult {
    match e {
        Error::Metric { code, message } => failure(code, message),
        other => failure(other.problem().1, other.to_string()),
    }
}

fn success(v: Value) -> CallToolResult {
    let mut r = CallToolResult::structured(v.clone());
    r.content = vec![ContentBlock::text(v.to_string())];
    r
}

fn table(out: &QueryOutput, sql: Option<&str>) -> Value {
    let mut v = json!({
        "columns": out.schema.fields().iter().map(|f| json!({"name": f.name(), "type": f.data_type().to_string()})).collect::<Vec<_>>(),
        "rows": crate::server::rows_json(&out.schema, &out.batches),
        "truncated": out.provenance.truncated,
        "provenance": out.provenance,
    });
    if let Some(s) = sql {
        v["sql"] = json!(s);
    }
    v
}

fn split_query(args: &JsonObject) -> Result<(Option<String>, MetricQuery), Box<CallToolResult>> {
    let mut a = args.clone();
    let model = match a.remove("model") {
        None => None,
        Some(Value::String(s)) => Some(s),
        Some(_) => {
            return Err(Box::new(failure(
                "E_INVALID_QUERY",
                "model must be a string".into(),
            )));
        }
    };
    MetricQuery::from_json(&Value::Object(a))
        .map(|q| (model, q))
        .map_err(|e| Box::new(failure(e.code, e.message)))
}

impl McpService {
    async fn run(&self, name: &str, args: JsonObject, c: McpCaller) -> CallToolResult {
        let s = &self.state;
        let _slot = match s.slot(&c.correlation).await {
            Ok(p) => p,
            Err(p) => return from_error(Error::Upstream(p.error().to_string())),
        };
        let group = match name {
            "check_table" => ToolGroup::Check,
            "list_products" | "describe_product" => ToolGroup::Metrics,
            "query_sql" => ToolGroup::Sql,
            _ => ToolGroup::Metrics,
        };
        if !self.server.has(group) {
            return failure(
                "unknown-tool",
                format!("no tool named {name} on this server"),
            );
        }
        let models = self.models();
        let lens = self.lens();
        match name {
            "list_metrics" => {
                let model = args.get("model").and_then(Value::as_str);
                success(json!({
                    "metrics": semantic::list(&models, model),
                    "verified_queries": semantic::verified_queries(&models, model),
                }))
            }
            "search" => {
                let Some(q) = args.get("query").and_then(Value::as_str) else {
                    return failure("invalid-arguments", "search needs a query string".into());
                };
                let limit = args.get("limit").and_then(Value::as_u64).unwrap_or(10) as usize;
                match semantic::search::search(
                    &lens,
                    &models,
                    q,
                    limit,
                    c.credential,
                    c.correlation,
                )
                .await
                {
                    Ok(m) => success(json!({"matches": m})),
                    Err(e) => from_error(e),
                }
            }
            "explain" => match split_query(&args) {
                Err(r) => *r,
                Ok((model, q)) => match semantic::explain(&models, model.as_deref(), &q) {
                    Ok((m, l)) => success(
                        json!({"model": m, "sql": l.sql, "columns": l.columns, "branches": l.branches, "notes": l.notes, "verified": semantic::verified(&models, Some(&m), &q)}),
                    ),
                    Err(e) => from_error(e),
                },
            },
            "query_metric" => match split_query(&args) {
                Err(r) => *r,
                Ok((model, q)) => match lens
                    .metric(&models, model.as_deref(), &q, c.credential, c.correlation)
                    .await
                {
                    Ok(a) => {
                        let mut v = table(&a.output, Some(&a.lowered.sql));
                        v["verified"] = json!(a.verified);
                        success(v)
                    }
                    Err(e) => from_error(e),
                },
            },
            "list_products" => success(json!({
                "products": s.products_json(&c.credential, &c.correlation, None).await,
            })),
            "describe_product" => {
                let Some(id) = args.get("id").and_then(Value::as_str) else {
                    return failure("invalid-arguments", "describe_product needs an id".into());
                };
                match s
                    .products_json(&c.credential, &c.correlation, Some(id))
                    .await
                    .pop()
                {
                    Some(p) => success(p),
                    None => {
                        let ids: Vec<String> = s
                            .defs
                            .get()
                            .products
                            .all()
                            .iter()
                            .map(|p| p.id.clone())
                            .collect();
                        failure(
                            "not-found",
                            format!("no data product {id}; products: {}", ids.join(", ")),
                        )
                    }
                }
            }
            "query_sql" => {
                if !c.sql {
                    return failure(
                        "forbidden",
                        format!("query_sql needs the {SQL_SCOPE} scope"),
                    );
                }
                let Some(sql) = args.get("sql").and_then(Value::as_str) else {
                    return failure("invalid-arguments", "query_sql needs a sql string".into());
                };
                // Tables outside the server's patterns do not exist for this query — not in
                // planning, DESCRIBE, information_schema or error text. The plan check below
                // stays as a second line.
                let lens = lens.with_tables(&self.server.tables);
                // Measures expand over this server's models only.
                let expanded = match crate::semantic::relational::expand(
                    &models,
                    sql,
                    crate::session::CATALOG_NAME,
                ) {
                    Ok(x) => x.map(|x| x.sql),
                    Err(e) => return from_error(e),
                };
                let ran = expanded.as_deref().unwrap_or(sql);
                match lens.query(c.credential, c.correlation, ran).await {
                    Ok(out) => {
                        // The tables the executed plan read must all be this server's.
                        let outside: Vec<&str> = out
                            .provenance
                            .tables
                            .iter()
                            .map(|t| t.table.as_str())
                            .filter(|t| !self.server.covers(t))
                            .collect();
                        if outside.is_empty() {
                            success(table(&out, None))
                        } else {
                            failure(
                                "forbidden",
                                format!(
                                    "this server's SQL reads only {}; the query read {}",
                                    self.server.tables.join(", "),
                                    outside.join(", ")
                                ),
                            )
                        }
                    }
                    Err(e) => from_error(e),
                }
            }
            "check_table" => {
                let Some(table) = args.get("table").and_then(Value::as_str) else {
                    return failure(
                        "invalid-arguments",
                        "check_table needs a table (namespace.table)".into(),
                    );
                };
                let reference = args.get("ref").and_then(Value::as_str);
                let last = args.get("last_publishable").and_then(Value::as_bool) == Some(true);
                if last && reference.is_some() {
                    return failure(
                        "invalid-arguments",
                        "last_publishable walks main; it takes no ref".into(),
                    );
                }
                if !self.server.covers(table) {
                    return failure(
                        "forbidden",
                        format!("this server checks only {}", self.server.tables.join(", ")),
                    );
                }
                if s.defs.get().contracts.targets(None, Some(table)).is_empty() {
                    // Name only what this caller may check here.
                    let checkable = self.checkable(&c).await;
                    return failure(
                        "no-contract",
                        if checkable.is_empty() {
                            format!("no data contract covers {table}")
                        } else {
                            format!(
                                "no data contract covers {table}; you can check: {}",
                                checkable.join(", ")
                            )
                        },
                    );
                }
                if last {
                    // History: answered, never reported.
                    return match s
                        .lens
                        .last_publishable(
                            &s.defs.get().contracts,
                            table,
                            20,
                            c.credential,
                            c.correlation,
                        )
                        .await
                    {
                        Ok(v) => {
                            let mut j = json!(v);
                            if let Some(id) = v.snapshot_id {
                                j["read_as"] = json!(crate::output::pinned_name(table, id));
                            }
                            success(j)
                        }
                        Err(e) => from_error(e),
                    };
                }
                match s
                    .lens
                    .check(
                        &s.defs.get().contracts,
                        None,
                        Some(table),
                        reference,
                        c.credential,
                        c.correlation,
                    )
                    .await
                {
                    Ok(reports) => {
                        s.report(&reports).await;
                        let mut v = crate::server::verdict_json(table, reference, &reports);
                        v["results"] = json!(
                            reports
                                .iter()
                                .flat_map(|r| r.results.iter())
                                .collect::<Vec<_>>()
                        );
                        v["restricted"] = json!(reports.iter().any(|r| r.restricted));
                        success(v)
                    }
                    Err(e) => from_error(e),
                }
            }
            other => failure("unknown-tool", format!("no tool named {other}")),
        }
    }
}

impl ServerHandler for McpService {
    fn get_info(&self) -> ServerConfig {
        let mut caps = if view().is_some() {
            ServerCapabilities::builder()
                .enable_tools()
                .enable_resources()
                .build()
        } else {
            ServerCapabilities::builder().enable_tools().build()
        };
        if view().is_some() {
            let mut ext = rmcp::model::ExtensionCapabilities::new();
            ext.insert("io.modelcontextprotocol/ui".into(), Default::default());
            caps.extensions = Some(ext);
        }
        ServerConfig::new(caps)
            .with_server_info(Implementation::new("berglens", env!("CARGO_PKG_VERSION")))
            .with_instructions(
                "berglens answers questions over an Iceberg lakehouse under the user's own permissions. \
                 Use search or list_metrics to find metrics and dimensions, explain to check a query, \
                 and query_metric to get numbers. check_table tells whether a table's data can be trusted \
                 (contract rules, freshness, volume). Errors carry codes and remedies; fix the query and retry.",
            )
    }

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<rmcp::model::ListResourcesResult, rmcp::ErrorData> {
        let items = match view() {
            Some(_) => vec![
                rmcp::model::Resource::new(VIEW_URI, "answer")
                    .with_title("berglens answer")
                    .with_description("Renders query_metric, query_sql and check_table results.")
                    .with_mime_type(VIEW_MIME),
            ],
            None => vec![],
        };
        Ok(rmcp::model::ListResourcesResult::with_all_items(items))
    }

    async fn read_resource(
        &self,
        request: rmcp::model::ReadResourceRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<rmcp::model::ReadResourceResponse, rmcp::ErrorData> {
        match view() {
            Some(html) if request.uri == VIEW_URI => {
                let mut meta = rmcp::model::MetaObject::new();
                meta.0.insert("ui".into(), json!({"prefersBorder": true}));
                Ok(rmcp::model::ReadResourceResult::new(vec![
                    rmcp::model::ResourceContents::text(html, VIEW_URI)
                        .with_mime_type(VIEW_MIME)
                        .with_meta(meta),
                ])
                .into())
            }
            _ => Err(rmcp::ErrorData::resource_not_found(
                format!("no resource {}", request.uri),
                None,
            )),
        }
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        let Some(c) = caller(&context) else {
            return Err(rmcp::ErrorData::invalid_request("not authenticated", None));
        };
        let metrics = self.server.has(ToolGroup::Metrics) && self.metrics_reachable(&c).await;
        let checkable = if self.server.has(ToolGroup::Check) {
            self.checkable(&c).await
        } else {
            vec![]
        };
        let products =
            self.server.has(ToolGroup::Metrics) && !self.state.defs.get().products.is_empty();
        Ok(ListToolsResult::with_all_items(tools(
            metrics, products, &checkable, c.sql,
        )))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        let Some(c) = caller(&context) else {
            return Err(rmcp::ErrorData::invalid_request("not authenticated", None));
        };
        let args = request.arguments.unwrap_or_default();
        Ok(CallToolResponse::Complete(
            self.run(&request.name, args, c).await,
        ))
    }
}
