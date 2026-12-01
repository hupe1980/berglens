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

use crate::config::Config;
use crate::error::{Error, Result};
use crate::identity::CatalogCredential;
use crate::session::Lens;
use crate::trace::Correlation;

/// Shared server state.
#[derive(Clone)]
pub struct AppState {
    /// The lens.
    pub lens: Lens,
    slots: Arc<Semaphore>,
    ready: Arc<AtomicBool>,
}

impl AppState {
    /// Build state from configuration.
    pub fn new(cfg: &Config) -> Result<Self> {
        Ok(Self {
            lens: Lens::new(cfg)?,
            slots: Arc::new(Semaphore::new(cfg.server.max_concurrent.max(1))),
            ready: Arc::new(AtomicBool::new(false)),
        })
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
    let ip = cfg.server.listen.ip();
    if !ip.is_loopback() && cfg.identity.mode.is_none() {
        return Err(Error::Config(format!(
            "refusing to listen on {} without an identity mode: set --identity (direct, exchange or service) or identity.mode",
            cfg.server.listen
        )));
    }
    cfg.catalog_url()?;
    Ok(())
}

/// The router.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(readyz))
        .route("/v1/query", post(query))
        .route("/v1/tables", get(tables))
        .with_state(state)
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
