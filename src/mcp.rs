//! The MCP endpoint: governed metrics for agents.
//!
//! Each configured server ([`crate::config::McpServer`]) offers some of the read-only tools —
//! `list_metrics`, `search`, `explain`, `query_metric`, `list_products`, `describe_product` (group
//! `metrics`), `check_table` and `last_publishable` (`check`) and `query_sql` (`sql`) — bound to its models and table patterns, and lists only the tools and tables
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
use crate::output::answer_json;
use crate::semantic;
use crate::server::{
    AppState, LastPublishableRequest, MetricsRequest, SqlRequest, VerdictRequest, metric_request,
};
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
    async fn loadable(&self, c: &McpCaller, tables: Vec<String>) -> Result<Vec<String>, Error> {
        self.state
            .loadable(&c.credential, &c.correlation, tables)
            .await
    }

    /// Whether the caller can load at least one dataset of the server's models.
    async fn metrics_reachable(&self, c: &McpCaller) -> Result<bool, Error> {
        let mut sources: Vec<String> = self
            .models()
            .all()
            .iter()
            .flat_map(|m| m.datasets.iter().map(|d| d.source.clone()))
            .collect();
        sources.sort();
        sources.dedup();
        for chunk in sources.chunks(8) {
            if !self.loadable(c, chunk.to_vec()).await?.is_empty() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Contract-covered tables inside the server's patterns that the caller can load.
    async fn checkable(&self, c: &McpCaller) -> Result<Vec<String>, Error> {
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

/// The tools a caller sees: metric tools when a model is reachable, the check tools over exactly the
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
        let table = json!({"type": "string", "enum": checkable, "description": "namespace.table"});
        v.extend([
            Tool::new(
                "check_table",
                "Can this table be trusted right now? Runs its data contract — rules, freshness, volume change — and returns publishable plus every result with actual and expected values. Call it before relying on a table; pass ref (a branch, tag or snapshot id) to judge a staged write before it is published. When the answer is no, last_publishable finds the newest snapshot that passes.",
                obj(json!({"type": "object", "properties": {
                    "table": table,
                    "ref": {"type": "string", "description": "branch, tag or snapshot id (as a string); the current snapshot when omitted"}
                }, "required": ["table"], "additionalProperties": false})),
            )
            .with_raw_output_schema(obj(json!({"type": "object", "properties": {
                "table": {"type": "string"}, "ref": {"type": ["string", "null"]}, "snapshot_id": {"type": ["string", "null"]},
                "publishable": {"type": "boolean"}, "failed": {"type": "array"}, "results": {"type": "array"},
                "contracts": {"type": "array", "items": {"type": "string"}}, "table_uuid": {"type": ["string", "null"]},
                "coverage": {"enum": ["table", "restricted", "none"], "description": "what was checked: the whole table, only what the caller may see, or nothing because it could not be loaded"},
                "skipped": {"type": "array", "items": {"type": "string"}, "description": "rules nobody checked; they do not count against publishable"}
            }, "required": ["table", "coverage", "publishable", "failed", "skipped", "results"]})))
            .with_annotations(ro.clone()),
            Tool::new(
                "last_publishable",
                "The newest snapshot of the table's main branch that passes its data contract: what to read while the current one does not. read_as is that snapshot's name in SQL; snapshot_id is null when none of the checked snapshots passes.",
                obj(json!({"type": "object", "properties": {
                    "table": table,
                    "depth": {"type": "integer", "minimum": 1, "maximum": 50, "description": "snapshots to look back; 20 when omitted"}
                }, "required": ["table"], "additionalProperties": false})),
            )
            .with_raw_output_schema(obj(json!({"type": "object", "properties": {
                "table": {"type": "string"}, "table_uuid": {"type": "string"}, "snapshot_id": {"type": ["string", "null"]}, "committed_at": {"type": "string"},
                "behind": {"type": "integer", "description": "snapshots between it and main"},
                "checked": {"type": "integer"}, "restricted": {"type": "boolean"}, "read_as": {"type": "string"}
            }, "required": ["table", "snapshot_id", "behind", "checked", "restricted"]})))
            .with_annotations(ro.clone()),
        ]);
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

/// A query's answer as a tool result.
fn table(out: &QueryOutput, extra: Value) -> Result<CallToolResult, Error> {
    let mut v = answer_json(out)?;
    v["truncated"] = json!(out.provenance.truncated);
    if let (Some(v), Value::Object(extra)) = (v.as_object_mut(), extra) {
        v.extend(extra);
    }
    Ok(success(v))
}

/// Why a tool did not answer.
enum Stop {
    /// The server has no such tool: a protocol error, not a result.
    Unknown,
    /// An answer to the model: what went wrong and what to do.
    Failed(Box<CallToolResult>),
}

impl From<Error> for Stop {
    fn from(e: Error) -> Self {
        Self::Failed(Box::new(from_error(e)))
    }
}

fn stop(code: &str, message: impl Into<String>) -> Stop {
    Stop::Failed(Box::new(failure(code, message.into())))
}

/// A tool's arguments. rmcp does not check them against the tool's schema; the type does.
fn arguments<T: serde::de::DeserializeOwned>(args: JsonObject) -> Result<T, Stop> {
    serde_json::from_value(Value::Object(args))
        .map_err(|e| stop("invalid-arguments", e.to_string()))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchRequest {
    query: String,
    #[serde(default = "default_limit")]
    limit: usize,
}

fn default_limit() -> usize {
    10
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ProductRequest {
    id: String,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct NoArguments {}

impl McpService {
    async fn run(
        &self,
        name: &str,
        args: JsonObject,
        c: McpCaller,
    ) -> Result<CallToolResult, Stop> {
        let group = match name {
            "list_metrics" | "search" | "explain" | "query_metric" | "list_products"
            | "describe_product" => ToolGroup::Metrics,
            "check_table" | "last_publishable" => ToolGroup::Check,
            "query_sql" => ToolGroup::Sql,
            _ => return Err(Stop::Unknown),
        };
        if !self.server.has(group) {
            return Err(Stop::Unknown);
        }
        let s = &self.state;
        let _slot = s.slot().await?;
        match name {
            "list_metrics" => {
                let q: MetricsRequest = arguments(args)?;
                self.metrics_or_refuse(&c).await?;
                Ok(success(crate::server::metrics_json(
                    &self.models(),
                    q.model.as_deref(),
                )))
            }
            "search" => {
                let q: SearchRequest = arguments(args)?;
                self.metrics_or_refuse(&c).await?;
                let matches = semantic::search::search(
                    &self.lens(),
                    &self.models(),
                    &q.query,
                    q.limit,
                    c.credential,
                    c.correlation,
                )
                .await?;
                Ok(success(json!({ "matches": matches })))
            }
            "explain" => {
                self.metrics_or_refuse(&c).await?;
                let v = crate::server::explain_json(&self.models(), Value::Object(args))?;
                Ok(success(v))
            }
            "query_metric" => {
                let (model, q) = metric_request(Value::Object(args))?;
                let a = self
                    .lens()
                    .metric(
                        &self.models(),
                        model.as_deref(),
                        &q,
                        c.credential,
                        c.correlation,
                    )
                    .await?;
                let extra = json!({"sql": a.lowered.sql, "verified": a.verified});
                Ok(table(&a.output, extra)?)
            }
            "list_products" => {
                let NoArguments {} = arguments(args)?;
                let products = s.products_json(&c.credential, &c.correlation, None).await?;
                Ok(success(json!({ "products": products })))
            }
            "describe_product" => {
                let q: ProductRequest = arguments(args)?;
                let found = s
                    .products_json(&c.credential, &c.correlation, Some(&q.id))
                    .await?
                    .pop();
                found.map(success).ok_or_else(|| {
                    let defs = s.defs.get();
                    let ids: Vec<&str> =
                        defs.products.all().iter().map(|p| p.id.as_str()).collect();
                    stop(
                        "not-found",
                        format!("no data product {}; products: {}", q.id, ids.join(", ")),
                    )
                })
            }
            "query_sql" => self.sql(args, c).await,
            "check_table" => {
                let q: VerdictRequest = arguments(args)?;
                self.may_check(&c, &q.table).await?;
                let reports = s
                    .lens
                    .check(
                        &s.defs.get().contracts,
                        None,
                        Some(&q.table),
                        q.reference.as_deref(),
                        c.credential,
                        c.correlation,
                    )
                    .await?;
                drop(s.report(&reports));
                let mut v = crate::server::verdict_json(&q.table, q.reference.as_deref(), &reports);
                v["results"] = json!(reports.iter().flat_map(|r| &r.results).collect::<Vec<_>>());
                Ok(success(v))
            }
            "last_publishable" => {
                let q: LastPublishableRequest = arguments(args)?;
                self.may_check(&c, &q.table).await?;
                // History: answered, never reported.
                let found = s
                    .lens
                    .last_publishable(
                        &s.defs.get().contracts,
                        &q.table,
                        q.depth,
                        c.credential,
                        c.correlation,
                    )
                    .await?;
                let mut v = json!(found);
                if let Some(id) = found.snapshot_id {
                    v["read_as"] = json!(crate::output::pinned_name(&q.table, id));
                }
                Ok(success(v))
            }
            _ => Err(Stop::Unknown),
        }
    }

    /// Metric definitions are shown to callers who can read data behind them, as `tools/list` does.
    async fn metrics_or_refuse(&self, c: &McpCaller) -> Result<(), Stop> {
        if self.metrics_reachable(c).await? {
            return Ok(());
        }
        Err(stop(
            "forbidden",
            "none of the tables behind this server's metrics is readable with your credential",
        ))
    }

    /// Whether `table` is this server's to check and has a contract.
    async fn may_check(&self, c: &McpCaller, table: &str) -> Result<(), Stop> {
        if !self.server.covers(table) {
            return Err(stop(
                "forbidden",
                format!("this server checks only {}", self.server.tables.join(", ")),
            ));
        }
        let defs = self.state.defs.get();
        // A table the catalog hides from the caller has no contract they may know of.
        if !defs.contracts.targets(None, Some(table)).is_empty()
            && !self.loadable(c, vec![table.to_string()]).await?.is_empty()
        {
            return Ok(());
        }
        // Name only what this caller may check here.
        let checkable = self.checkable(c).await?;
        let mut why = format!("no data contract covers {table}");
        if !checkable.is_empty() {
            why.push_str(&format!("; you can check: {}", checkable.join(", ")));
        }
        Err(stop("no-contract", why))
    }

    async fn sql(&self, args: JsonObject, c: McpCaller) -> Result<CallToolResult, Stop> {
        if !c.sql {
            return Err(stop(
                "forbidden",
                format!("query_sql needs the {SQL_SCOPE} scope"),
            ));
        }
        let q: SqlRequest = arguments(args)?;
        // Tables outside the server's patterns do not exist for this query — not in planning,
        // DESCRIBE, information_schema or error text. The plan check below stays as a second line.
        let lens = self.lens().with_tables(&self.server.tables);
        // Measures expand over this server's models only.
        let out = lens
            .sql(&self.models(), q.sql, c.credential, c.correlation)
            .await?
            .output;
        // The tables the executed plan read must all be this server's.
        let outside: Vec<&str> = out
            .provenance
            .tables
            .iter()
            .map(|t| t.table.as_str())
            .filter(|t| !self.server.covers(t))
            .collect();
        if !outside.is_empty() {
            return Err(stop(
                "forbidden",
                format!(
                    "this server's SQL reads only {}; the query read {}",
                    self.server.tables.join(", "),
                    outside.join(", ")
                ),
            ));
        }
        Ok(table(&out, json!({}))?)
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
                 (contract rules, freshness, volume), last_publishable which snapshot to read when it cannot. Errors carry codes and remedies; fix the query and retry.",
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
        // Listing loads tables from the catalog, like any other call.
        let _slot = self
            .state
            .slot()
            .await
            .map_err(|e| rmcp::ErrorData::internal_error(e.to_string(), None))?;
        let failed = |e: Error| rmcp::ErrorData::internal_error(e.to_string(), None);
        let metrics = self.server.has(ToolGroup::Metrics)
            && self.metrics_reachable(&c).await.map_err(failed)?;
        let checkable = if self.server.has(ToolGroup::Check) {
            self.checkable(&c).await.map_err(failed)?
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
        match self.run(&request.name, args, c).await {
            Ok(r) => Ok(CallToolResponse::Complete(r)),
            Err(Stop::Failed(r)) => Ok(CallToolResponse::Complete(*r)),
            Err(Stop::Unknown) => Err(rmcp::ErrorData::invalid_params(
                format!("Unknown tool: {}", request.name),
                None,
            )),
        }
    }
}
