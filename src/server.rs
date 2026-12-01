//! `berglens serve`: the HTTP surface the later surfaces (MCP, console) build on.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use axum::extract::{Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use tokio::sync::Semaphore;

use crate::config::{Config, IdentityMode, McpSettings, ServerSettings};
use crate::error::{Error, Result};
use crate::identity::CatalogCredential;
use crate::mcp::{McpCaller, McpService, SQL_SCOPE};
use crate::semantic::{self, MetricQuery, Models};
use crate::session::Lens;
use crate::trace::Correlation;

/// Shared server state.
#[derive(Clone)]
pub struct AppState {
    /// The lens.
    pub lens: Lens,
    /// Loaded Ossie models.
    pub models: Arc<Models>,
    /// Loaded data contracts.
    pub contracts: Arc<crate::quality::Contracts>,
    /// Lineage sinks.
    pub sinks: Arc<crate::lineage::Sinks>,
    mcp: McpSettings,
    server: ServerSettings,
    issuer: Option<String>,
    slots: Arc<Semaphore>,
    ready: Arc<AtomicBool>,
}

impl AppState {
    /// Build state from configuration (loads the Ossie models; an invalid model is an error).
    pub fn new(cfg: &Config) -> Result<Self> {
        Ok(Self {
            lens: Lens::new(cfg)?,
            models: Arc::new(Models::load(&cfg.metrics.models)?),
            contracts: Arc::new(crate::quality::Contracts::load(&cfg.quality.contracts)?),
            sinks: Arc::new(crate::lineage::Sinks::new(&cfg.lineage)?),
            mcp: cfg.mcp.clone(),
            server: cfg.server.clone(),
            issuer: cfg.identity.issuer.clone(),
            slots: Arc::new(Semaphore::new(cfg.server.max_concurrent.max(1))),
            ready: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Whether `/mcp` is served: enabled, and an identity mode that never passes tokens through.
    pub fn mcp_enabled(&self) -> bool {
        self.mcp.enabled && self.lens.identity().mode() != IdentityMode::Direct
    }

    /// Correlation and credential for an inbound request.
    pub async fn caller(
        &self,
        headers: &HeaderMap,
    ) -> std::result::Result<(Correlation, CatalogCredential), Problem> {
        let h = |k: &str| headers.get(k).and_then(|v| v.to_str().ok());
        let corr = Correlation::new(h("traceparent"), h("x-request-id"));
        let bearer = h("authorization").and_then(|v| {
            let (scheme, token) = v.split_once(' ')?;
            scheme.eq_ignore_ascii_case("bearer").then(|| token.trim())
        });
        match self.lens.identity().for_request(bearer, &corr).await {
            Ok(c) => Ok((corr, c)),
            Err(e) => Err(Problem::new(e, &corr)),
        }
    }

    /// Wait for a query slot, within the time budget.
    pub async fn slot(
        &self,
        corr: &Correlation,
    ) -> std::result::Result<tokio::sync::OwnedSemaphorePermit, Problem> {
        let t = self.lens.budget().timeout;
        match tokio::time::timeout(t, self.slots.clone().acquire_owned()).await {
            Ok(Ok(p)) => Ok(p),
            _ => Err(Problem::new(
                Error::Budget(crate::error::BudgetExceeded::Time(t)),
                corr,
            )),
        }
    }
}

/// Refuse to expose a lens on a public address without a deliberate identity choice.
pub fn check_listen(cfg: &Config) -> Result<()> {
    for addr in std::iter::once(cfg.server.listen).chain(cfg.flight.listen) {
        if !addr.ip().is_loopback() && cfg.identity.mode.is_none() {
            return Err(Error::Config(format!(
                "refusing to listen on {addr} without an identity mode: set --identity (direct, exchange or service) or identity.mode"
            )));
        }
    }
    cfg.catalog_url()?;
    Ok(())
}

/// The router.
pub fn router(state: AppState) -> Router {
    let mut r = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(readyz))
        .route("/v1/query", post(query))
        .route("/v1/tables", get(tables))
        .route("/v1/metrics", get(metrics_list))
        .route("/v1/metrics/query", post(metrics_query))
        .route("/v1/metrics/explain", post(metrics_explain))
        .route("/v1/quality/check", post(quality_check))
        .route("/v1/quality/verdict", get(quality_verdict));
    if state.mcp_enabled() {
        use rmcp::transport::streamable_http_server::session::never::NeverSessionManager;
        use rmcp::transport::streamable_http_server::{
            StreamableHttpServerConfig, StreamableHttpService,
        };
        let mut cfg = StreamableHttpServerConfig::default();
        cfg.legacy_session_mode = false;
        cfg.json_response = true;
        cfg.allowed_hosts = state.server.allowed_hosts.clone();
        cfg.allowed_origins = state.server.allowed_origins.clone();
        if state.server.allowed_origins.is_empty() {
            // No browser origin is trusted unless configured (DNS rebinding, cross-site calls).
            cfg = cfg.enforce_origin_validation();
        }
        let svc_state = state.clone();
        let mcp = StreamableHttpService::new(
            move || Ok(McpService::new(svc_state.clone())),
            Arc::new(NeverSessionManager::default()),
            cfg,
        );
        r = r
            .route(
                "/.well-known/oauth-protected-resource",
                get(protected_resource),
            )
            .route(
                "/.well-known/oauth-protected-resource/mcp",
                get(protected_resource),
            )
            .nest_service(
                "/mcp",
                tower::ServiceBuilder::new()
                    .layer(axum::middleware::from_fn_with_state(
                        state.clone(),
                        mcp_auth,
                    ))
                    .service(mcp),
            );
    }
    r.with_state(state)
}

fn base_url(s: &AppState, headers: &HeaderMap) -> String {
    if let Some(u) = &s.server.public_url {
        return u.trim_end_matches('/').to_string();
    }
    let host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("localhost");
    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("http");
    format!("{scheme}://{host}")
}

/// RFC 9728 protected-resource metadata for the MCP endpoint.
async fn protected_resource(State(s): State<AppState>, headers: HeaderMap) -> Response {
    let base = base_url(&s, &headers);
    Json(serde_json::json!({
        "resource": format!("{base}/mcp"),
        "authorization_servers": s.issuer.iter().collect::<Vec<_>>(),
        "scopes_supported": ["berglens:metrics", SQL_SCOPE],
        "bearer_methods_supported": ["header"],
        "resource_name": "berglens",
    }))
    .into_response()
}

/// Authenticate every MCP request before rmcp sees it.
async fn mcp_auth(
    State(s): State<AppState>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let headers = req.headers().clone();
    let (corr, credential) = match s.caller(&headers).await {
        Ok(v) => v,
        Err(p) => {
            let meta = format!(
                "{}/.well-known/oauth-protected-resource",
                base_url(&s, &headers)
            );
            let mut r = p.into_response();
            if r.status() == StatusCode::UNAUTHORIZED
                && let Ok(v) = HeaderValue::from_str(&format!(
                    "Bearer resource_metadata=\"{meta}\", error=\"invalid_token\""
                ))
            {
                r.headers_mut().insert(header::WWW_AUTHENTICATE, v);
            }
            return r;
        }
    };
    let sql = match credential.mode {
        IdentityMode::Exchange => credential.scopes.iter().any(|x| x == SQL_SCOPE),
        IdentityMode::Service => s.mcp.sql,
        IdentityMode::Direct => false,
    };
    tracing::info!(request_id = %corr.request_id, "mcp request");
    let mut req = req;
    req.extensions_mut().insert(McpCaller {
        credential,
        correlation: corr,
        sql,
    });
    next.run(req).await
}

#[derive(Deserialize, Default)]
struct CheckRequest {
    contract: Option<String>,
    table: Option<String>,
}

async fn run_checks(
    s: &AppState,
    headers: &HeaderMap,
    contract: Option<&str>,
    table: Option<&str>,
) -> std::result::Result<(Correlation, Vec<crate::quality::TableReport>), Problem> {
    let (corr, cred) = s.caller(headers).await?;
    let _slot = s.slot(&corr).await?;
    let reports = s
        .lens
        .check(&s.contracts, contract, table, cred, corr.clone())
        .await
        .map_err(|e| Problem::new(e, &corr))?;
    s.sinks
        .emit(&reports, s.lens.catalog().base().as_str())
        .await;
    Ok((corr, reports))
}

async fn quality_check(
    State(s): State<AppState>,
    headers: HeaderMap,
    body: Option<Json<CheckRequest>>,
) -> Response {
    let req = body.map(|b| b.0).unwrap_or_default();
    match run_checks(&s, &headers, req.contract.as_deref(), req.table.as_deref()).await {
        Ok((corr, reports)) => with_correlation(
            Json(serde_json::json!({ "reports": reports })).into_response(),
            &corr,
        ),
        Err(p) => p.into_response(),
    }
}

#[derive(Deserialize)]
struct VerdictQuery {
    table: String,
}

/// Is the table's current snapshot publishable under its contracts?
async fn quality_verdict(
    State(s): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<VerdictQuery>,
) -> Response {
    match run_checks(&s, &headers, None, Some(&q.table)).await {
        Ok((corr, reports)) => {
            let failed: Vec<&crate::quality::RuleResult> = reports
                .iter()
                .flat_map(|r| r.results.iter())
                .filter(|x| {
                    x.blocking
                        && matches!(
                            x.status,
                            crate::quality::Status::Failed | crate::quality::Status::Error
                        )
                })
                .collect();
            let body = serde_json::json!({
                "table": q.table,
                "snapshot_id": reports.first().and_then(|r| r.snapshot_id),
                "publishable": failed.is_empty(),
                "failed": failed,
                "contracts": reports.iter().map(|r| &r.contract).collect::<Vec<_>>(),
            });
            with_correlation(Json(body).into_response(), &corr)
        }
        Err(p) => p.into_response(),
    }
}

/// Re-check tables whose snapshot changed, as the service identity.
pub async fn schedule_checks(s: AppState, every: std::time::Duration) {
    let mut last: std::collections::HashMap<String, Option<i64>> = Default::default();
    let mut tick = tokio::time::interval(every);
    loop {
        tick.tick().await;
        for (_, _, ns, tbl) in s.contracts.targets(None, None) {
            let name = format!("{}.{tbl}", ns.join("."));
            let corr = Correlation::new(None, None);
            let Ok(cred) = s.lens.identity().for_cli(&corr).await else {
                continue;
            };
            let snap = match s
                .lens
                .load_table(cred.clone(), corr.clone(), &ns, &tbl)
                .await
            {
                Ok(t) => t.metadata.current_snapshot().map(|x| x.snapshot_id()),
                Err(e) => {
                    tracing::warn!("quality: {name}: {e}");
                    continue;
                }
            };
            if last.get(&name) == Some(&snap) {
                continue;
            }
            match s
                .lens
                .check(&s.contracts, None, Some(&name), cred, corr)
                .await
            {
                Ok(reports) => {
                    s.sinks
                        .emit(&reports, s.lens.catalog().base().as_str())
                        .await;
                    last.insert(name, snap);
                }
                Err(e) => tracing::warn!("quality: {name}: {e}"),
            }
        }
    }
}

#[derive(Deserialize)]
struct MetricsListQuery {
    model: Option<String>,
}

async fn metrics_list(State(s): State<AppState>, Query(q): Query<MetricsListQuery>) -> Response {
    Json(serde_json::json!({ "metrics": semantic::list(&s.models, q.model.as_deref()) }))
        .into_response()
}

fn metric_body(
    body: &serde_json::Value,
) -> std::result::Result<(Option<String>, MetricQuery), Error> {
    let mut b = body.clone();
    let model = b
        .as_object_mut()
        .and_then(|o| o.remove("model"))
        .and_then(|v| v.as_str().map(str::to_string));
    Ok((model, MetricQuery::from_json(&b)?))
}

async fn metrics_explain(
    State(s): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Response {
    let corr = Correlation::new(
        None,
        headers.get("x-request-id").and_then(|v| v.to_str().ok()),
    );
    match metric_body(&body).and_then(|(m, q)| semantic::explain(&s.models, m.as_deref(), &q)) {
        Ok((model, l)) => Json(serde_json::json!({"model": model, "sql": l.sql, "columns": l.columns, "branches": l.branches, "notes": l.notes})).into_response(),
        Err(e) => Problem::new(e, &corr).into_response(),
    }
}

async fn metrics_query(
    State(s): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Response {
    let (corr, cred) = match s.caller(&headers).await {
        Ok(v) => v,
        Err(p) => return p.into_response(),
    };
    let _slot = match s.slot(&corr).await {
        Ok(p) => p,
        Err(p) => return p.into_response(),
    };
    let (model, q) = match metric_body(&body) {
        Ok(v) => v,
        Err(e) => return Problem::new(e, &corr).into_response(),
    };
    match s
        .lens
        .metric(&s.models, model.as_deref(), &q, cred, corr.clone())
        .await
    {
        Ok(a) => {
            let body = serde_json::json!({
                "columns": a.output.schema.fields().iter().map(|f| serde_json::json!({"name": f.name(), "type": f.data_type().to_string()})).collect::<Vec<_>>(),
                "rows": rows_json(&a.output.schema, &a.output.batches),
                "provenance": a.output.provenance,
                "sql": a.lowered.sql,
                "notes": a.lowered.notes,
            });
            with_correlation(Json(body).into_response(), &corr)
        }
        Err(e) => Problem::new(e, &corr).into_response(),
    }
}

/// Serve until Ctrl-C.
pub async fn serve(cfg: Config) -> Result<()> {
    check_listen(&cfg)?;
    let state = AppState::new(&cfg)?;
    let listener = tokio::net::TcpListener::bind(cfg.server.listen)
        .await
        .map_err(|e| Error::Config(format!("cannot listen on {}: {e}", cfg.server.listen)))?;
    let addr = listener
        .local_addr()
        .map_err(|e| Error::Config(e.to_string()))?;
    let catalog = state.lens.catalog().base().to_string();
    let mode = state.lens.identity().mode().as_str();
    eprintln!(
        "🔭 berglens {} listening on http://{addr}",
        env!("CARGO_PKG_VERSION")
    );
    eprintln!("   catalog  {catalog}");
    eprintln!("   identity {mode}");
    let models = state
        .models
        .all()
        .iter()
        .map(|m| m.name.as_str())
        .collect::<Vec<_>>();
    eprintln!(
        "   models   {}",
        if models.is_empty() {
            "none (set metrics.models)".to_string()
        } else {
            models.join(", ")
        }
    );
    if state.mcp_enabled() {
        eprintln!("   mcp      http://{addr}/mcp");
    } else if cfg.mcp.enabled {
        eprintln!(
            "   mcp      off — needs --identity exchange or service (MCP forbids token passthrough)"
        );
    }
    if let Some(every) = cfg.quality.interval {
        if state.lens.identity().mode() == IdentityMode::Service && !state.contracts.is_empty() {
            eprintln!(
                "   quality  every {} ({} contract(s))",
                humantime::format_duration(every),
                state.contracts.all().len()
            );
            tokio::spawn(schedule_checks(state.clone(), every));
        } else {
            eprintln!("   quality  schedule off — needs --identity service and quality.contracts");
        }
    }
    if let Some(f) = cfg.flight.listen {
        let lens = state.lens.clone();
        let n = cfg.server.max_concurrent;
        eprintln!("   flight   grpc://{f}  (Arrow Flight SQL)");
        tokio::spawn(async move {
            if let Err(e) = crate::flight::serve(lens, f, n).await {
                tracing::error!("flight sql stopped: {e}");
            }
        });
    }
    let probe = state.clone();
    tokio::spawn(async move { probe_ready(probe).await });
    axum::serve(listener, router(state))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .map_err(|e| Error::Upstream(e.to_string()))
}

async fn probe_ready(state: AppState) {
    use crate::config::IdentityMode;
    // Only a service identity can probe the catalog on its own; otherwise ready = listening.
    if state.lens.identity().mode() != IdentityMode::Service {
        state.ready.store(true, Ordering::Relaxed);
        return;
    }
    loop {
        let corr = Correlation::new(None, None);
        if let Ok(c) = state.lens.identity().for_cli(&corr).await {
            let deadline = Instant::now() + state.lens.budget().timeout;
            if state
                .lens
                .catalog()
                .session(c, corr, deadline)
                .await
                .is_ok()
            {
                state.ready.store(true, Ordering::Relaxed);
                return;
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

async fn readyz(State(s): State<AppState>) -> Response {
    if s.ready.load(Ordering::Relaxed) {
        (StatusCode::OK, "ready").into_response()
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "catalog not reached yet").into_response()
    }
}

#[derive(Deserialize)]
struct QueryRequest {
    sql: String,
}

async fn query(
    State(s): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<QueryRequest>,
) -> Response {
    let (corr, cred) = match s.caller(&headers).await {
        Ok(v) => v,
        Err(p) => return p.into_response(),
    };
    let _slot = match s.slot(&corr).await {
        Ok(p) => p,
        Err(p) => return p.into_response(),
    };
    let started = Instant::now();
    let result = s.lens.query(cred, corr.clone(), &req.sql).await;
    let status = match &result {
        Ok(_) => 200,
        Err(e) => e.problem().0,
    };
    tracing::info!(request_id = %corr.request_id, status, elapsed_ms = started.elapsed().as_millis() as u64, "query");
    match result {
        Ok(out) => {
            let body = serde_json::json!({
                "columns": out.schema.fields().iter().map(|f| serde_json::json!({"name": f.name(), "type": f.data_type().to_string()})).collect::<Vec<_>>(),
                "rows": rows_json(&out.schema, &out.batches),
                "provenance": out.provenance,
            });
            with_correlation(Json(body).into_response(), &corr)
        }
        Err(e) => Problem::new(e, &corr).into_response(),
    }
}

/// Rows as JSON arrays, column order preserved.
pub fn rows_json(
    schema: &arrow::datatypes::SchemaRef,
    batches: &[arrow::array::RecordBatch],
) -> Vec<Vec<serde_json::Value>> {
    let mut buf = Vec::new();
    {
        let mut w = arrow::json::ArrayWriter::new(&mut buf);
        let refs: Vec<&arrow::array::RecordBatch> = batches.iter().collect();
        let _ = w.write_batches(&refs);
        let _ = w.finish();
    }
    let objs: Vec<serde_json::Map<String, serde_json::Value>> = if buf.is_empty() {
        vec![]
    } else {
        serde_json::from_slice(&buf).unwrap_or_default()
    };
    objs.into_iter()
        .map(|o| {
            schema
                .fields()
                .iter()
                .map(|f| o.get(f.name()).cloned().unwrap_or(serde_json::Value::Null))
                .collect()
        })
        .collect()
}

#[derive(Deserialize)]
struct TablesQuery {
    namespace: Option<String>,
}

async fn tables(
    State(s): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<TablesQuery>,
) -> Response {
    let (corr, cred) = match s.caller(&headers).await {
        Ok(v) => v,
        Err(p) => return p.into_response(),
    };
    let ns = q
        .namespace
        .map(|n| n.split('.').map(str::to_string).collect());
    match s.lens.tables(cred, corr.clone(), ns).await {
        Ok(t) => with_correlation(
            Json(serde_json::json!({ "tables": t })).into_response(),
            &corr,
        ),
        Err(e) => Problem::new(e, &corr).into_response(),
    }
}

fn with_correlation(mut r: Response, corr: &Correlation) -> Response {
    if let Ok(v) = HeaderValue::from_str(&corr.request_id) {
        r.headers_mut().insert("x-request-id", v);
    }
    if let Ok(v) = HeaderValue::from_str(&corr.traceparent) {
        r.headers_mut().insert("traceparent", v);
    }
    r
}

/// An RFC 9457 problem response.
#[derive(Debug)]
pub struct Problem {
    error: Box<Error>,
    corr: Correlation,
}

impl Problem {
    /// Wrap an error.
    pub fn new(error: Error, corr: &Correlation) -> Self {
        Self {
            error: Box::new(error),
            corr: corr.clone(),
        }
    }

    /// The error.
    pub fn error(&self) -> &Error {
        &self.error
    }
}

impl IntoResponse for Problem {
    fn into_response(self) -> Response {
        let (status, kind) = self.error.problem();
        let body = serde_json::json!({
            "type": format!("https://hupe1980.github.io/berglens/problems/{kind}"),
            "title": self.error.title(),
            "status": status,
            "detail": self.error.to_string(),
            "request_id": self.corr.request_id,
        });
        let mut r = (
            StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            Json(body),
        )
            .into_response();
        r.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/problem+json"),
        );
        if status == 401 {
            r.headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        with_correlation(r, &self.corr)
    }
}
