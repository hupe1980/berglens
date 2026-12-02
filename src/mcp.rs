//! The MCP endpoint: governed metrics for agents.
//!
//! Read-only tools — `list_metrics`, `search`, `explain`, `query_metric`, `check_table` when data
//! contracts are loaded and, with the SQL scope, `query_sql`. The endpoint is stateless: an axum layer in front of it authenticates every
//! HTTP request and places the caller in the request extensions, which rmcp hands to the handler.
//! Nothing about a caller outlives its request.

use std::sync::Arc;

use rmcp::handler::server::ServerHandler;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Implementation,
    JsonObject, ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
    ToolAnnotations,
};
use rmcp::service::{RequestContext, RoleServer};
use serde_json::{Value, json};

use crate::error::Error;
use crate::identity::CatalogCredential;
use crate::semantic::{self, MetricQuery};
use crate::server::AppState;
use crate::session::QueryOutput;
use crate::trace::Correlation;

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

/// The MCP service; one per HTTP request (stateless).
#[derive(Clone)]
pub struct McpService {
    state: AppState,
}

impl McpService {
    /// A service over the shared state.
    pub fn new(state: AppState) -> Self {
        Self { state }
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

fn tools(sql: bool, contracts: bool) -> Vec<Tool> {
    let ro = ToolAnnotations::from_raw(None, Some(true), Some(false), Some(true), Some(false));
    let mut v = vec![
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
    ];
    if contracts {
        v.push(
            Tool::new(
                "check_table",
                "Can this table be trusted right now? Runs its data contract — rules, freshness, volume change — and returns publishable plus every result with actual and expected values. Call it before relying on a table; pass ref (a branch, tag or snapshot id) to judge a staged write before it is published.",
                obj(json!({"type": "object", "properties": {
                    "table": {"type": "string", "description": "namespace.table"},
                    "ref": {"type": "string", "description": "branch, tag or snapshot id; the current snapshot when omitted"}
                }, "required": ["table"], "additionalProperties": false})),
            )
            .with_raw_output_schema(obj(json!({"type": "object", "properties": {
                "table": {"type": "string"}, "ref": {"type": ["string", "null"]}, "snapshot_id": {"type": ["string", "null"]},
                "publishable": {"type": "boolean"}, "failed": {"type": "array"}, "results": {"type": "array"}, "restricted": {"type": "boolean"}
            }, "required": ["table", "publishable", "failed", "results"]})))
            .with_annotations(ro.clone()),
        );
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

/// The tables the loaded contracts cover, for an error that names the fix.
fn covered(c: &crate::quality::Contracts) -> String {
    let mut t: Vec<String> = c
        .targets(None, None)
        .into_iter()
        .map(|(_, _, ns, tbl)| format!("{}.{tbl}", ns.join(".")))
        .collect();
    t.sort();
    t.dedup();
    t.join(", ")
}

impl McpService {
    async fn run(&self, name: &str, args: JsonObject, c: McpCaller) -> CallToolResult {
        let s = &self.state;
        let _slot = match s.slot(&c.correlation).await {
            Ok(p) => p,
            Err(p) => return from_error(Error::Upstream(p.error().to_string())),
        };
        match name {
            "list_metrics" => {
                let model = args.get("model").and_then(Value::as_str);
                success(json!({
                    "metrics": semantic::list(&s.models, model),
                    "verified_queries": semantic::verified_queries(&s.models, model),
                }))
            }
            "search" => {
                let Some(q) = args.get("query").and_then(Value::as_str) else {
                    return failure("invalid-arguments", "search needs a query string".into());
                };
                let limit = args.get("limit").and_then(Value::as_u64).unwrap_or(10) as usize;
                match semantic::search::search(
                    &s.lens,
                    &s.models,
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
                Ok((model, q)) => match semantic::explain(&s.models, model.as_deref(), &q) {
                    Ok((m, l)) => success(
                        json!({"model": m, "sql": l.sql, "columns": l.columns, "branches": l.branches, "notes": l.notes, "verified": semantic::verified(&s.models, Some(&m), &q)}),
                    ),
                    Err(e) => from_error(e),
                },
            },
            "query_metric" => match split_query(&args) {
                Err(r) => *r,
                Ok((model, q)) => match s
                    .lens
                    .metric(&s.models, model.as_deref(), &q, c.credential, c.correlation)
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
                match s.lens.query(c.credential, c.correlation, sql).await {
                    Ok(out) => success(table(&out, None)),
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
                if s.contracts.targets(None, Some(table)).is_empty() {
                    return failure(
                        "no-contract",
                        format!(
                            "no data contract covers {table}; contracts cover: {}",
                            covered(&s.contracts)
                        ),
                    );
                }
                match s
                    .lens
                    .check(
                        &s.contracts,
                        None,
                        Some(table),
                        reference,
                        c.credential,
                        c.correlation,
                    )
                    .await
                {
                    Ok(reports) => {
                        s.sinks
                            .emit(&reports, s.lens.catalog().base().as_str())
                            .await;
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
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("berglens", env!("CARGO_PKG_VERSION")))
            .with_instructions(
                "berglens answers questions over an Iceberg lakehouse under the user's own permissions. \
                 Use search or list_metrics to find metrics and dimensions, explain to check a query, \
                 and query_metric to get numbers. check_table tells whether a table's data can be trusted \
                 (contract rules, freshness, volume). Errors carry codes and remedies; fix the query and retry.",
            )
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        let sql = caller(&context).is_some_and(|c| c.sql);
        let contracts = !self.state.contracts.is_empty();
        Ok(ListToolsResult::with_all_items(tools(sql, contracts)))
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
