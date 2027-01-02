//! `berglens serve`: the HTTP API (`/v1/…`), the MCP endpoint (`/mcp`), the UI (`/ui/`), health and
//! readiness, and the optional quality scheduler. Every request resolves its caller first; nothing
//! about one caller outlives the request.

mod guard;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use axum::extract::{FromRequest, FromRequestParts, Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use crate::config::{Config, IdentityMode, McpSettings};
use crate::config::{McpServer, ToolGroup};
use crate::error::{Error, Result};
use crate::identity::CatalogCredential;
use crate::mcp::{McpCaller, McpService, SQL_SCOPE};
use crate::output::answer_json;
use crate::semantic::{self, MetricQuery, Models};
use crate::session::Lens;
use crate::trace::Correlation;

/// Definitions that reload while serving; [`Live::get`] is the current version.
#[derive(Debug)]
pub struct Live<T>(tokio::sync::watch::Sender<Arc<T>>);

impl<T> Live<T> {
    fn new(v: T) -> Self {
        Self(tokio::sync::watch::Sender::new(Arc::new(v)))
    }

    /// The current version.
    pub fn get(&self) -> Arc<T> {
        self.0.borrow().clone()
    }

    fn set(&self, v: T) {
        self.0.send_replace(Arc::new(v));
    }
}

/// Everything loaded from definition files.
#[derive(Debug, Default)]
pub struct Definitions {
    /// Ossie models.
    pub models: Models,
    /// ODCS contracts.
    pub contracts: crate::quality::Contracts,
    /// ODPS products.
    pub products: crate::products::Products,
}

/// Shared server state.
#[derive(Clone)]
pub struct AppState {
    /// The lens.
    pub lens: Lens,
    /// Models, contracts and products — one snapshot, swapped whole on reload (see
    /// [`watch_definitions`]).
    pub defs: Arc<Live<Definitions>>,
    /// The MCP servers.
    pub mcp_servers: Arc<Vec<Arc<crate::config::McpServer>>>,
    sources: Arc<[Vec<std::path::PathBuf>; 3]>,
    /// Lineage sinks.
    pub sinks: Arc<crate::lineage::Sinks>,
    /// Failure notices to product owners.
    pub alerts: Arc<crate::alerts::Alerts>,
    mcp: McpSettings,
    guard: Arc<guard::Guard>,
    public_url: Option<String>,
    issuer: Option<String>,
    slots: Arc<Semaphore>,
    ready: Arc<AtomicBool>,
}

impl AppState {
    /// Build state from configuration (loads the Ossie models; an invalid model is an error).
    pub fn new(cfg: &Config) -> Result<Self> {
        let lens = Lens::new(cfg)?;
        cfg.mcp.validate(lens.identity().mode())?;
        let models = Models::load(&cfg.metrics.models)?;
        let servers: Vec<Arc<McpServer>> = cfg
            .mcp
            .effective(lens.identity().mode())
            .into_iter()
            .map(Arc::new)
            .collect();
        check_models(&servers, &models)?;
        if cfg.quality.interval.is_some_and(|d| d.is_zero()) {
            return Err(Error::Config(
                "quality.interval must be longer than 0s; leave it out to check on request only"
                    .into(),
            ));
        }
        Ok(Self {
            lens,
            defs: Arc::new(Live::new(Definitions {
                models,
                contracts: crate::quality::Contracts::load(&cfg.quality.contracts)?,
                products: crate::products::Products::load(&cfg.quality.products)?,
            })),
            mcp_servers: Arc::new(servers),
            sources: Arc::new([
                cfg.metrics.models.clone(),
                cfg.quality.contracts.clone(),
                cfg.quality.products.clone(),
            ]),
            sinks: Arc::new(crate::lineage::Sinks::new(&cfg.lineage)?),
            alerts: Arc::new(crate::alerts::Alerts::default()),
            mcp: cfg.mcp.clone(),
            guard: Arc::new(guard::Guard::new(&cfg.server)?),
            public_url: cfg.server.public_url.clone(),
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
        if let Some(theirs) = &corr.client_request_id {
            tracing::info!(request_id = %corr.request_id, client_request_id = %theirs, "request");
        }
        match self.lens.identity().for_request(bearer, &corr).await {
            Ok(c) => Ok((corr, c)),
            Err(e) => Err(Problem::new(e, &corr)),
        }
    }

    /// Of `tables` (`ns.table`), those `credential` can load — eight at a time. Used wherever a
    /// listing would otherwise name a table the caller's catalog hides from them. A catalog that
    /// does not answer is an error, not a table nobody may see.
    pub async fn loadable(
        &self,
        credential: &CatalogCredential,
        corr: &Correlation,
        tables: Vec<String>,
    ) -> Result<Vec<String>> {
        let mut out = Vec::new();
        for chunk in tables.chunks(8) {
            let loads = futures::future::join_all(chunk.iter().map(|t| {
                let (ns, name) = t.rsplit_once('.').unwrap_or(("", t));
                let ns: Vec<String> = ns.split('.').map(str::to_string).collect();
                let (cred, corr) = (credential.clone(), corr.clone());
                let name = name.to_string();
                async move { self.lens.load_table(cred, corr, &ns, &name).await }
            }))
            .await;
            for (t, loaded) in chunk.iter().zip(loads) {
                match loaded {
                    Ok(_) => out.push(t.clone()),
                    Err(e) if e.hides() || matches!(e, Error::Restriction { .. }) => {}
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(out)
    }

    /// Products as `product_json`, tables filtered by what `credential` can load.
    pub async fn products_json(
        &self,
        credential: &CatalogCredential,
        corr: &Correlation,
        only: Option<&str>,
    ) -> Result<Vec<Value>> {
        let defs = self.defs.get();
        let (products, contracts) = (&defs.products, &defs.contracts);
        let chosen: Vec<&crate::products::Product> = products
            .all()
            .iter()
            .filter(|p| only.is_none_or(|id| p.id == id))
            .collect();
        let mut tables: Vec<String> = chosen.iter().flat_map(|p| p.tables(contracts)).collect();
        tables.sort();
        tables.dedup();
        let visible: std::collections::HashSet<String> = self
            .loadable(credential, corr, tables)
            .await?
            .into_iter()
            .collect();
        Ok(chosen
            .iter()
            .map(|p| product_json(p, contracts, &visible))
            .collect())
    }

    /// After a check run: its lineage events, and notices to the owners of failing tables. What
    /// goes over the network goes in the background, so a slow receiver never holds the caller or a
    /// slot; the handle yields how many notices have not arrived.
    pub fn report(
        &self,
        reports: &[crate::quality::TableReport],
    ) -> tokio::task::JoinHandle<usize> {
        crate::telemetry::record_reports(reports);
        let base = self.lens.catalog().base().as_str();
        let (sinks, events) = (self.sinks.clone(), self.sinks.record(reports, base));
        // One definitions snapshot for the whole report.
        let (alerts, defs, reports) = (self.alerts.clone(), self.defs.get(), reports.to_vec());
        tokio::spawn(async move {
            let notices = alerts.notify(&reports, &defs.products, &defs.contracts);
            tokio::join!(notices, sinks.send(&events)).0
        })
    }

    /// Wait for a query slot, within the time budget.
    pub async fn slot(&self) -> Result<tokio::sync::OwnedSemaphorePermit> {
        let t = self.lens.budget().timeout;
        match tokio::time::timeout(t, self.slots.clone().acquire_owned()).await {
            Ok(Ok(p)) => Ok(p),
            _ => Err(Error::Busy(t)),
        }
    }
}

/// A product as shown: its text, owners and output ports, with only `visible` tables.
fn product_json(
    p: &crate::products::Product,
    contracts: &crate::quality::Contracts,
    visible: &std::collections::HashSet<String>,
) -> Value {
    let ports: Vec<Value> = p
        .resolve(contracts)
        .into_iter()
        .map(|mut r| {
            r.tables.retain(|t| visible.contains(t));
            json!(r)
        })
        .collect();
    json!({
        "id": p.id,
        "name": p.name.clone().unwrap_or_else(|| p.id.clone()),
        "version": p.version,
        "status": p.status,
        "domain": p.domain,
        "type": p.kind_of,
        "description": p.description,
        "tags": p.tags,
        "owners": p.owners(),
        "team": p.team,
        "support": p.support,
        "input_ports": p.input_ports,
        "output_ports": ports,
        "alerts": !p.alert_urls().is_empty(),
    })
}

/// Reload models, contracts and products when their files change, polling every `every`. All load
/// or none is swapped: a broken edit keeps the previous definitions and is logged.
pub async fn watch_definitions(s: AppState, every: std::time::Duration) {
    let stamp = |paths: &[std::path::PathBuf]| -> Vec<(std::path::PathBuf, Option<std::time::SystemTime>, u64)> {
        let mut out = Vec::new();
        let mut todo: Vec<std::path::PathBuf> = paths.to_vec();
        while let Some(f) = todo.pop() {
            if let Ok(rd) = std::fs::read_dir(&f) {
                todo.extend(rd.flatten().map(|e| e.path()));
            }
            let m = std::fs::metadata(&f).ok();
            out.push((f, m.as_ref().and_then(|m| m.modified().ok()), m.map_or(0, |m| m.len())));
        }
        out.sort();
        out
    };
    let [models, contracts, products] = &*s.sources;
    let mut last = (stamp(models), stamp(contracts), stamp(products));
    let mut tick = tokio::time::interval(every);
    loop {
        tick.tick().await;
        let now = (stamp(models), stamp(contracts), stamp(products));
        if now == last {
            continue;
        }
        last = now;
        match (
            Models::load(models).and_then(|m| check_models(&s.mcp_servers, &m).map(|()| m)),
            crate::quality::Contracts::load(contracts),
            crate::products::Products::load(products),
        ) {
            (Ok(models), Ok(contracts), Ok(products)) => {
                // Gauges of contracts that are gone go with them.
                let targets: std::collections::HashSet<(String, String)> = contracts
                    .targets(None, None)
                    .into_iter()
                    .map(|(c, _, ns, t)| {
                        let id = c.id.clone();
                        (format!("{}.{t}", ns.join(".")), id)
                    })
                    .collect();
                crate::telemetry::retain_publishable(|k| targets.contains(k));
                s.defs.set(Definitions {
                    models,
                    contracts,
                    products,
                });
                crate::telemetry::record_reload(true);
                tracing::info!("definitions reloaded");
                eprintln!("   reloaded models, contracts and products");
            }
            (Err(e), _, _) | (_, Err(e), _) | (_, _, Err(e)) => {
                crate::telemetry::record_reload(false);
                tracing::warn!("definitions not reloaded: {e}");
                eprintln!("   not reloaded, keeping the previous definitions: {e}");
            }
        }
    }
}

/// Every model an MCP server names exists.
fn check_models(servers: &[Arc<McpServer>], models: &Models) -> Result<()> {
    for srv in servers {
        if let Some(m) = srv.models.iter().find(|m| models.get(Some(m)).is_err()) {
            return Err(Error::Config(format!(
                "mcp server {}: no model named {m}",
                srv.name
            )));
        }
    }
    Ok(())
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
        .route("/v1/tables/{namespace}/{table}", get(table_facts))
        .route("/v1/metrics", get(metrics_list))
        .route("/v1/metrics/query", post(metrics_query))
        .route("/v1/metrics/explain", post(metrics_explain))
        .route("/v1/quality/check", post(quality_check))
        .route("/v1/quality/verdict", get(quality_verdict))
        .route(
            "/v1/quality/last-publishable",
            get(quality_last_publishable),
        )
        .route("/v1/erasure", post(erasure_check))
        .route("/v1/products", get(products_list))
        .route("/v1/products/{id}", get(product_one));
    if state.mcp_enabled() {
        use rmcp::transport::streamable_http_server::session::never::NeverSessionManager;
        use rmcp::transport::streamable_http_server::{
            StreamableHttpServerConfig, StreamableHttpService,
        };
        let mut cfg = StreamableHttpServerConfig::default();
        cfg.legacy_session_mode = false;
        cfg.json_response = true;
        // Hosts and origins are the guard's, for every route alike.
        cfg.allowed_hosts = vec![];
        cfg.allowed_origins = vec![];
        for srv in state.mcp_servers.iter() {
            let (svc_state, svc_server) = (state.clone(), srv.clone());
            let mcp = StreamableHttpService::new(
                move || Ok(McpService::new(svc_state.clone(), svc_server.clone())),
                Arc::new(NeverSessionManager::default()),
                cfg.clone(),
            );
            let path = srv.path();
            let meta = srv.clone();
            let meta_handler = move |State(s): State<AppState>, headers: HeaderMap| {
                let srv = meta.clone();
                async move { protected_resource(&s, &headers, &srv) }
            };
            if srv.name.is_empty() {
                r = r.route(
                    "/.well-known/oauth-protected-resource",
                    get(meta_handler.clone()),
                );
            }
            r = r
                .route(
                    &format!("/.well-known/oauth-protected-resource{path}"),
                    get(meta_handler),
                )
                .nest_service(
                    &path,
                    tower::ServiceBuilder::new()
                        .layer(axum::middleware::from_fn_with_state(
                            (state.clone(), srv.clone()),
                            mcp_auth,
                        ))
                        .service(mcp),
                );
        }
    }
    #[cfg(feature = "ui")]
    {
        r = r.merge(crate::ui::routes());
    }
    let guarded = axum::middleware::from_fn_with_state(state.guard.clone(), guard::guard);
    r.with_state(state).layer(guarded)
}

fn base_url(s: &AppState, headers: &HeaderMap) -> String {
    if let Some(u) = &s.public_url {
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

/// RFC 9728 protected-resource metadata for one MCP server.
fn protected_resource(s: &AppState, headers: &HeaderMap, srv: &McpServer) -> Response {
    let base = base_url(s, headers);
    // Only scopes that are checked.
    let mut scopes: Vec<String> = srv.scope.iter().cloned().collect();
    if srv.has(ToolGroup::Sql) {
        scopes.push(SQL_SCOPE.into());
    }
    let name = if srv.name.is_empty() {
        "berglens".to_string()
    } else {
        format!("berglens {}", srv.name)
    };
    Json(json!({
        "resource": format!("{base}{}", srv.path()),
        "authorization_servers": s.issuer.iter().collect::<Vec<_>>(),
        "scopes_supported": scopes,
        "bearer_methods_supported": ["header"],
        "resource_name": name,
    }))
    .into_response()
}

/// Authenticate every MCP request before rmcp sees it: the caller, the server's scope, and
/// whether `query_sql` is theirs.
async fn mcp_auth(
    State((s, srv)): State<(AppState, Arc<McpServer>)>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let headers = req.headers().clone();
    let meta = format!(
        "{}/.well-known/oauth-protected-resource{}",
        base_url(&s, &headers),
        srv.path()
    );
    let challenge = |mut r: Response, error: &str, scope: Option<&str>| {
        let scope = scope
            .map(|x| format!(", scope=\"{x}\""))
            .unwrap_or_default();
        if let Ok(v) = HeaderValue::from_str(&format!(
            "Bearer resource_metadata=\"{meta}\", error=\"{error}\"{scope}"
        )) {
            r.headers_mut().insert(header::WWW_AUTHENTICATE, v);
        }
        r
    };
    let (corr, credential) = match s.caller(&headers).await {
        Ok(v) => v,
        Err(p) => {
            let r = p.into_response();
            if r.status() != StatusCode::UNAUTHORIZED {
                return r;
            }
            // RFC 6750 §3.1: no error code when the request carried no token at all.
            let presented = headers.contains_key(header::AUTHORIZATION);
            return if presented {
                challenge(r, "invalid_token", None)
            } else {
                let mut r = r;
                if let Ok(v) =
                    HeaderValue::from_str(&format!("Bearer resource_metadata=\"{meta}\""))
                {
                    r.headers_mut().insert(header::WWW_AUTHENTICATE, v);
                }
                r
            };
        }
    };
    if let (Some(scope), IdentityMode::Exchange) = (&srv.scope, credential.mode)
        && !credential.scopes.iter().any(|x| x == scope)
    {
        let p = Problem::refusal(
            StatusCode::FORBIDDEN,
            "forbidden",
            "Access refused",
            format!("this MCP server needs the {scope} scope"),
            &corr,
        );
        return challenge(p.into_response(), "insufficient_scope", Some(scope));
    }
    let sql = srv.has(ToolGroup::Sql)
        && match credential.mode {
            IdentityMode::Exchange => credential.scopes.iter().any(|x| x == SQL_SCOPE),
            IdentityMode::Service => true,
            IdentityMode::Direct => false,
        };
    tracing::info!(request_id = %corr.request_id, server = %srv.path(), "mcp request");
    let mut req = req;
    req.extensions_mut().insert(McpCaller {
        credential,
        correlation: corr,
        sql,
    });
    next.run(req).await
}

/// The caller of one HTTP request. Extracted before the body, so nobody unknown learns whether a
/// request is well-formed.
struct Caller {
    corr: Correlation,
    cred: CatalogCredential,
}

impl FromRequestParts<AppState> for Caller {
    type Rejection = Problem;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        s: &AppState,
    ) -> std::result::Result<Self, Problem> {
        let (corr, cred) = s.caller(&parts.headers).await?;
        parts.extensions.insert(corr.clone());
        Ok(Self { corr, cred })
    }
}

impl Caller {
    fn problem(&self, e: Error) -> Problem {
        Problem::new(e, &self.corr)
    }

    async fn slot(&self, s: &AppState) -> Answer<tokio::sync::OwnedSemaphorePermit> {
        s.slot().await.map_err(|e| self.problem(e))
    }

    /// `v`, or why not, under this request's ids.
    fn json<T: serde::Serialize>(&self, v: Result<T>) -> Answer {
        let v = v.map_err(|e| self.problem(e))?;
        Ok(with_correlation(Json(v).into_response(), &self.corr))
    }
}

type Answer<T = Response> = std::result::Result<T, Problem>;

/// A JSON body. One that is missing, malformed or says something `T` does not know is a problem
/// response like any other.
struct Body<T>(T);

impl<T: DeserializeOwned> FromRequest<AppState> for Body<T> {
    type Rejection = Problem;

    async fn from_request(req: Request, s: &AppState) -> Answer<Self> {
        let corr = req.extensions().get().cloned();
        match Json::from_request(req, s).await {
            Ok(Json(v)) => Ok(Self(v)),
            Err(e) => Err(Problem::invalid(e.status(), e.body_text(), corr)),
        }
    }
}

/// A query string, refused like a [`Body`].
struct Params<T>(T);

impl<T: DeserializeOwned> FromRequestParts<AppState> for Params<T> {
    type Rejection = Problem;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        s: &AppState,
    ) -> Answer<Self> {
        match Query::from_request_parts(parts, s).await {
            Ok(Query(v)) => Ok(Self(v)),
            Err(e) => {
                let corr = parts.extensions.get().cloned();
                Err(Problem::invalid(e.status(), e.body_text(), corr))
            }
        }
    }
}

// What a caller can ask, over HTTP and as MCP tool arguments alike. An unknown key is refused: a
// mistyped `ref` must not answer about `main`.

/// One SQL statement.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SqlRequest {
    pub sql: String,
}

/// One SQL statement and the values of its parameters.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct QueryRequest {
    sql: String,
    /// An array for `$1`, `$2`, …, an object for `$name`.
    params: Option<Value>,
}

/// Which metrics to list.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MetricsRequest {
    pub model: Option<String>,
}

/// One table's verdict, on its current snapshot or on a branch, tag or snapshot id.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct VerdictRequest {
    pub table: String,
    #[serde(rename = "ref")]
    pub reference: Option<String>,
}

/// The newest snapshot of `main` that passes.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LastPublishableRequest {
    pub table: String,
    /// How many snapshots to look back.
    #[serde(default = "default_depth")]
    pub depth: usize,
}

fn default_depth() -> usize {
    20
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckRequest {
    contract: Option<String>,
    table: Option<String>,
    #[serde(rename = "ref")]
    reference: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ErasureRequest {
    table: String,
    #[serde(rename = "where")]
    predicate: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TablesRequest {
    namespace: Option<String>,
}

/// A metric query and the model it names (`{"model": …, "metrics": […], …}`).
pub(crate) fn metric_request(mut body: Value) -> Result<(Option<String>, MetricQuery)> {
    let model = match body.as_object_mut().and_then(|o| o.remove("model")) {
        None => None,
        Some(Value::String(m)) => Some(m),
        Some(_) => {
            return Err(Error::Metric {
                code: "E_INVALID_QUERY",
                message: "model must be a string".into(),
            });
        }
    };
    Ok((model, MetricQuery::from_json(&body)?))
}

/// Where rows matching a predicate are still readable: main and every retained snapshot.
async fn erasure_check(
    State(s): State<AppState>,
    c: Caller,
    Body(req): Body<ErasureRequest>,
) -> Answer {
    let _slot = c.slot(&s).await?;
    c.json(
        s.lens
            .erasure(&req.table, &req.predicate, c.cred.clone(), c.corr.clone())
            .await,
    )
}

/// The newest snapshot of `main` that passes the table's contracts. Not reported: history.
async fn quality_last_publishable(
    State(s): State<AppState>,
    c: Caller,
    Params(q): Params<LastPublishableRequest>,
) -> Answer {
    let _slot = c.slot(&s).await?;
    let defs = s.defs.get();
    c.json(
        s.lens
            .last_publishable(
                &defs.contracts,
                &q.table,
                q.depth,
                c.cred.clone(),
                c.corr.clone(),
            )
            .await,
    )
}

/// Every data product, with the tables behind its ports that the caller can load.
async fn products_list(State(s): State<AppState>, c: Caller) -> Answer {
    let _slot = c.slot(&s).await?;
    let products = s
        .products_json(&c.cred, &c.corr, None)
        .await
        .map_err(|e| c.problem(e))?;
    c.json(Ok(json!({ "products": products })))
}

/// One data product.
async fn product_one(State(s): State<AppState>, c: Caller, Path(id): Path<String>) -> Answer {
    let _slot = c.slot(&s).await?;
    let found = s.products_json(&c.cred, &c.corr, Some(&id)).await;
    match found.map_err(|e| c.problem(e))?.pop() {
        Some(p) => c.json(Ok(p)),
        None => Err(Problem::refusal(
            StatusCode::NOT_FOUND,
            "not-found",
            "Product not found",
            format!("no data product {id}"),
            &c.corr,
        )),
    }
}

/// Everything the table page shows, loaded under the caller's identity.
async fn table_facts(
    State(s): State<AppState>,
    c: Caller,
    Path((namespace, table)): Path<(String, String)>,
) -> Answer {
    let _slot = c.slot(&s).await?;
    let ns: Vec<String> = namespace.split('.').map(str::to_string).collect();
    let t = s
        .lens
        .load_table(c.cred.clone(), c.corr.clone(), &ns, &table)
        .await
        .map_err(|e| c.problem(e))?;
    let md = &t.metadata;
    let schema: Vec<Value> = md
        .current_schema()
        .as_struct()
        .fields()
        .iter()
        .map(|f| json!({"id": f.id, "name": f.name, "type": f.field_type.to_string(), "required": f.required, "doc": f.doc}))
        .collect();
    // Counts in the metadata are of the whole table: who sees only some rows does not get them.
    let counts = t.restrictions.row_filter.is_none();
    let snapshot = md.current_snapshot().map(|sn| {
        json!({
            "id": sn.snapshot_id().to_string(),
            "timestamp_ms": sn.timestamp_ms(),
            "operation": format!("{:?}", sn.summary().operation).to_lowercase(),
            "summary": counts.then(|| &sn.summary().additional_properties),
        })
    });
    // Branches and tags (TableMetadata keeps refs private; its JSON form has them). `main` first.
    let mut refs: Vec<Value> = serde_json::to_value(md.as_ref())
        .ok()
        .and_then(|j| j.get("refs").and_then(|r| r.as_object()).cloned())
        .unwrap_or_default()
        .into_iter()
        .map(|(name, r)| {
            let id = r["snapshot-id"].as_i64();
            let sn = id.and_then(|id| md.snapshot_by_id(id));
            json!({
                "name": name,
                "type": r["type"],
                "snapshot_id": id.map(|i| i.to_string()),
                "timestamp_ms": sn.map(|s| s.timestamp_ms()),
                "records": sn.filter(|_| counts).and_then(|s| s.summary().additional_properties.get("total-records").cloned()),
            })
        })
        .collect();
    refs.sort_by_key(|r| {
        (
            r["name"] != "main",
            r["name"].as_str().unwrap_or("").to_string(),
        )
    });
    let props = md.properties();
    let pick = |k: &str| props.get(k).cloned();
    let full = t.display_name();
    let contracts: Vec<Value> = s
        .defs
        .get()
        .contracts
        .targets(None, Some(&full))
        .into_iter()
        .map(|(c, o, _, _)| {
            let rules = o.quality.len()
                + c.checked_slas(o)
                + o.properties
                    .iter()
                    .map(|p| p.quality.len() + usize::from(p.required) + usize::from(p.unique))
                    .sum::<usize>();
            json!({"id": c.id, "version": c.version, "object": o.name, "rules": rules})
        })
        .collect();
    let owner = pick("owner").or_else(|| pick("comment.owner"));
    let metrics: Vec<String> = s
        .defs
        .get()
        .models
        .all()
        .iter()
        .flat_map(|m| {
            m.datasets
                .iter()
                .filter(|d| d.source == full)
                .flat_map(|d| {
                    d.metrics
                        .iter()
                        .map(move |x| format!("{}.{}", d.name, x.name))
                })
        })
        .collect();
    let lineage = match s.sinks.jsonl_path().map(std::path::Path::to_path_buf) {
        Some(path) => {
            let table = full.clone();
            tokio::task::spawn_blocking(move || recent_lineage(&path, &table, 10))
                .await
                .unwrap_or_default()
        }
        None => vec![],
    };
    let products: Vec<Value> = s
        .defs
        .get()
        .products
        .offering(&full, &s.defs.get().contracts)
        .into_iter()
        .map(|p| json!({"id": p.id, "name": p.name.clone().unwrap_or_else(|| p.id.clone())}))
        .collect();
    let body = json!({
        "table": full,
        "table_uuid": t.uuid(),
        "namespace": t.namespace,
        "name": t.name,
        "format_version": format!("{:?}", md.format_version()),
        "location": md.location(),
        "schema": schema,
        "snapshot": snapshot,
        "snapshots": md.snapshots().count(),
        "refs": refs,
        "owner": owner,
        "retention": {
            "max_snapshot_age_ms": pick("history.expire.max-snapshot-age-ms"),
            "min_snapshots_to_keep": pick("history.expire.min-snapshots-to-keep"),
            "max_ref_age_ms": pick("history.expire.max-ref-age-ms"),
        },
        "planning": t.planning,
        "restrictions": t.restrictions.summary(),
        "contracts": contracts,
        "metrics": metrics,
        "lineage": lineage,
        "products": products,
    });
    c.json(Ok(body))
}

/// How much of the lineage file's end is searched for a table's latest events.
const LINEAGE_TAIL: u64 = 4 * 1024 * 1024;

/// The last `n` lineage events for a table from the JSON-lines sink, newest first. Reads only the
/// file's end: the file grows with every check and is never cut.
fn recent_lineage(path: &std::path::Path, table: &str, n: usize) -> Vec<Value> {
    use std::io::{Read, Seek, SeekFrom};
    let read = || -> std::io::Result<Vec<u8>> {
        let mut f = std::fs::File::open(path)?;
        let skip = f.metadata()?.len().saturating_sub(LINEAGE_TAIL);
        f.seek(SeekFrom::Start(skip))?;
        let mut tail = Vec::new();
        f.take(LINEAGE_TAIL).read_to_end(&mut tail)?;
        if skip > 0 {
            // The first line is most likely cut in half.
            let end = tail
                .iter()
                .position(|b| *b == b'\n')
                .map_or(tail.len(), |i| i + 1);
            tail.drain(..end);
        }
        Ok(tail)
    };
    let tail = read().unwrap_or_default();
    let named = json!(table).to_string();
    String::from_utf8_lossy(&tail)
        .lines()
        .rev()
        // Only lines that mention the table are worth parsing.
        .filter(|l| l.contains(&named))
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|e| {
            e["inputs"]
                .as_array()
                .is_some_and(|a| a.iter().any(|i| i["name"] == table))
        })
        .take(n)
        .map(|e| {
            let assertions = e["inputs"][0]["inputFacets"]["dataQualityAssertions"]["assertions"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            json!({
                "time": e["eventTime"],
                "type": e["eventType"],
                "job": e["job"]["name"],
                "run": e["run"]["runId"],
                "version": e["inputs"][0]["facets"]["version"]["datasetVersion"],
                "passed": assertions.iter().filter(|a| a["success"] == true).count(),
                "failed": assertions.iter().filter(|a| a["status"] == "fail").count(),
            })
        })
        .collect()
}

async fn run_checks(
    s: &AppState,
    c: &Caller,
    contract: Option<&str>,
    table: Option<&str>,
    reference: Option<&str>,
) -> Answer<Vec<crate::quality::TableReport>> {
    let _slot = c.slot(s).await?;
    let reports = s
        .lens
        .check(
            &s.defs.get().contracts,
            contract,
            table,
            reference,
            c.cred.clone(),
            c.corr.clone(),
        )
        .await
        .map_err(|e| c.problem(e))?;
    // Nobody waits for the notices.
    drop(s.report(&reports));
    Ok(reports)
}

async fn quality_check(
    State(s): State<AppState>,
    c: Caller,
    Body(q): Body<CheckRequest>,
) -> Answer {
    let (contract, table) = (q.contract.as_deref(), q.table.as_deref());
    let mut reports = run_checks(&s, &c, contract, table, q.reference.as_deref()).await?;
    let all = reports.len();
    // A table the caller named is answered; others the catalog hides from them are only counted.
    if table.is_none() {
        reports.retain(|r| !r.hidden);
    }
    c.json(Ok(
        json!({ "hidden": all - reports.len(), "reports": reports }),
    ))
}

/// Is the table's current snapshot — or the snapshot of `ref`, for write-audit-publish —
/// publishable under its contracts?
async fn quality_verdict(
    State(s): State<AppState>,
    c: Caller,
    Params(q): Params<VerdictRequest>,
) -> Answer {
    let reference = q.reference.as_deref();
    let reports = run_checks(&s, &c, None, Some(&q.table), reference).await?;
    c.json(Ok(verdict_json(&q.table, reference, &reports)))
}

/// A verdict: is the checked snapshot publishable, and which blocking rules say no. Shared by the
/// HTTP verdict and the MCP `check_table` tool.
pub fn verdict_json(
    table: &str,
    reference: Option<&str>,
    reports: &[crate::quality::TableReport],
) -> Value {
    use crate::quality::Status;
    let failed: Vec<&crate::quality::RuleResult> = reports
        .iter()
        .flat_map(|r| r.results.iter())
        .filter(|x| x.blocking && matches!(x.status, Status::Failed | Status::Error))
        .collect();
    // Each contract loads the table: one UUID is named only if all saw the same table.
    let uuid = reports.first().and_then(|r| r.table_uuid.as_ref());
    json!({
        "table": table,
        "ref": reference,
        "snapshot_id": reports.first().and_then(|r| r.snapshot_id).map(|s| s.to_string()),
        "table_uuid": uuid.filter(|u| reports.iter().all(|r| r.table_uuid.as_ref() == Some(u))),
        "coverage": reports.iter().map(|r| r.coverage).min(),
        "publishable": failed.is_empty(),
        "failed": failed,
        "skipped": reports
            .iter()
            .flat_map(|r| &r.results)
            .filter(|x| x.status == Status::Skipped)
            .map(|x| &x.rule)
            .collect::<Vec<_>>(),
        "contracts": reports.iter().map(|r| &r.contract).collect::<Vec<_>>(),
    })
}

/// Re-check tables whose snapshot changed, or that were created again — and tables with a freshness SLA every time — as the
/// service identity. A snapshot is done when its rules ran and its notices arrived; until then every
/// tick checks it again. Reloaded definitions are checked at once, on every table: a new rule says
/// something new about an old snapshot.
pub async fn schedule_checks(s: AppState, every: std::time::Duration) {
    // The table's UUID and snapshot, by name.
    let mut last: std::collections::HashMap<String, (Option<String>, Option<i64>)> =
        Default::default();
    let mut tick = tokio::time::interval(every);
    // A run that takes longer than `every` is not followed by the ticks it missed.
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut definitions = s.defs.0.subscribe();
    let mut checked = definitions.borrow_and_update().clone();
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            Ok(()) = definitions.changed() => {}
        }
        let defs = definitions.borrow_and_update().clone();
        if !Arc::ptr_eq(&defs, &checked) {
            last.clear();
            checked = defs.clone();
        }
        // One check covers every contract of a table. Freshness changes while nothing commits: a
        // table with such an SLA is checked every tick.
        let mut tables: std::collections::BTreeMap<String, (Vec<String>, String, bool)> =
            Default::default();
        for (c, o, ns, tbl) in defs.contracts.targets(None, None) {
            let timely = c.has_timeliness(o);
            tables
                .entry(format!("{}.{tbl}", ns.join(".")))
                .or_insert((ns, tbl, false))
                .2 |= timely;
        }
        for (name, (ns, tbl, timely)) in tables {
            let corr = Correlation::new(None, None);
            let Ok(cred) = s.lens.identity().for_cli(&corr).await else {
                continue;
            };
            let snap = match s
                .lens
                .load_table(cred.clone(), corr.clone(), &ns, &tbl)
                .await
            {
                Ok(t) => (
                    t.uuid(),
                    t.metadata.current_snapshot().map(|x| x.snapshot_id()),
                ),
                Err(e) => {
                    tracing::warn!("quality: {name}: {e}");
                    continue;
                }
            };
            if !timely && last.get(&name) == Some(&snap) {
                continue;
            }
            match s
                .lens
                .check(&defs.contracts, None, Some(&name), None, cred, corr)
                .await
            {
                Ok(reports) => {
                    let missing = s.report(&reports).await.unwrap_or(1);
                    let again = reports.iter().flat_map(|r| &r.results).any(|x| x.retry);
                    if missing == 0 && !again {
                        last.insert(name, snap);
                    }
                }
                Err(e) => tracing::warn!("quality: {name}: {e}"),
            }
        }
    }
}

async fn metrics_list(
    State(s): State<AppState>,
    c: Caller,
    Params(q): Params<MetricsRequest>,
) -> Answer {
    let defs = s.defs.get();
    c.json(Ok(metrics_json(&defs.models, q.model.as_deref())))
}

/// The metrics of `models` and the questions their owners verified.
pub(crate) fn metrics_json(models: &Models, model: Option<&str>) -> Value {
    json!({
        "metrics": semantic::list(models, model),
        "verified_queries": semantic::verified_queries(models, model),
    })
}

async fn metrics_explain(State(s): State<AppState>, c: Caller, Body(body): Body<Value>) -> Answer {
    c.json(explain_json(&s.defs.get().models, body))
}

/// How a metric query would run, without running it.
pub(crate) fn explain_json(models: &Models, body: Value) -> Result<Value> {
    let (model, q) = metric_request(body)?;
    let (model, l) = semantic::explain(models, model.as_deref(), &q)?;
    let verified = semantic::verified(models, Some(&model), &q);
    Ok(json!({
        "model": model,
        "sql": l.sql,
        "columns": l.columns,
        "branches": l.branches,
        "notes": l.notes,
        "verified": verified,
    }))
}

async fn metrics_query(State(s): State<AppState>, c: Caller, Body(body): Body<Value>) -> Answer {
    let (model, q) = metric_request(body).map_err(|e| c.problem(e))?;
    let _slot = c.slot(&s).await?;
    let models = &s.defs.get().models;
    let a = s
        .lens
        .metric(models, model.as_deref(), &q, c.cred.clone(), c.corr.clone())
        .await
        .map_err(|e| c.problem(e))?;
    c.json(answer_json(&a.output).map(|mut v| {
        v["sql"] = json!(a.lowered.sql);
        v["notes"] = json!(a.lowered.notes);
        v["verified"] = json!(a.verified);
        v
    }))
}

/// Bind `addr`, or say which address could not be had.
fn bind(addr: std::net::SocketAddr) -> Result<std::net::TcpListener> {
    std::net::TcpListener::bind(addr)
        .and_then(|l| l.set_nonblocking(true).map(|()| l))
        .map_err(|e| Error::Config(format!("cannot listen on {addr}: {e}")))
}

/// Resolves on Ctrl-C and, as container runtimes and service managers stop a process, SIGTERM.
fn stopped() -> std::io::Result<impl Future<Output = ()>> {
    #[cfg(unix)]
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    Ok(async move {
        #[cfg(unix)]
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
    })
}

/// Serve until Ctrl-C or SIGTERM; requests already running are answered first.
pub async fn serve(cfg: Config) -> Result<()> {
    check_listen(&cfg)?;
    let state = AppState::new(&cfg)?;
    // Every address is taken before any is announced.
    let config = |e: std::io::Error| Error::Config(e.to_string());
    let http = tokio::net::TcpListener::from_std(bind(cfg.server.listen)?).map_err(config)?;
    let addr = http.local_addr().map_err(config)?;
    let flight = cfg.flight.listen.map(bind).transpose()?;
    let telemetry = match cfg.telemetry.listen {
        Some(t) => Some(tokio::net::TcpListener::from_std(bind(t)?).map_err(config)?),
        None => None,
    };
    let stopped = stopped().map_err(config)?;
    let catalog = state.lens.catalog().base().to_string();
    let mode = state.lens.identity().mode().as_str();
    eprintln!(
        "🔭 berglens {} listening on http://{addr}",
        env!("CARGO_PKG_VERSION")
    );
    eprintln!("   catalog  {catalog}");
    eprintln!("   identity {mode}");
    let defs = state.defs.get();
    let loaded = &defs.models;
    let models = loaded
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
        for srv in state.mcp_servers.iter() {
            let tools: Vec<&str> = srv
                .tools
                .iter()
                .map(|t| match t {
                    ToolGroup::Metrics => "metrics",
                    ToolGroup::Check => "check",
                    ToolGroup::Sql => "sql",
                })
                .collect();
            eprintln!(
                "   mcp      http://{addr}{} ({})",
                srv.path(),
                tools.join(", ")
            );
        }
    } else if cfg.mcp.enabled {
        eprintln!(
            "   mcp      off — needs --identity exchange or service (MCP forbids token passthrough)"
        );
    }
    if let Some(every) = cfg.quality.interval {
        if state.lens.identity().mode() == IdentityMode::Service
            && !cfg.quality.contracts.is_empty()
        {
            eprintln!(
                "   quality  every {} ({} contract(s))",
                humantime::format_duration(every),
                state.defs.get().contracts.all().len()
            );
            tokio::spawn(schedule_checks(state.clone(), every));
        } else {
            eprintln!("   quality  schedule off — needs --identity service and quality.contracts");
        }
    }
    if let Some(l) = flight {
        let at = l.local_addr().map_err(config)?;
        eprintln!("   flight   grpc://{at}  (Arrow Flight SQL)");
        let (lens, slots) = (state.lens.clone(), state.slots.clone());
        tokio::spawn(async move {
            if let Err(e) = crate::flight::serve(lens, l, slots).await {
                tracing::error!("flight sql stopped: {e}");
            }
        });
    }
    if let Some(l) = telemetry {
        let at = l.local_addr().map_err(config)?;
        eprintln!("   metrics  http://{at}/metrics  (Prometheus)");
        tokio::spawn(async move {
            if let Err(e) = crate::telemetry::serve(l).await {
                tracing::error!("telemetry stopped: {e}");
            }
        });
    }
    let probe = state.clone();
    tokio::spawn(async move { probe_ready(probe).await });
    tokio::spawn(watch_definitions(
        state.clone(),
        std::time::Duration::from_secs(2),
    ));
    axum::serve(http, router(state))
        .with_graceful_shutdown(stopped)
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

async fn query(State(s): State<AppState>, c: Caller, Body(req): Body<QueryRequest>) -> Answer {
    let _slot = c.slot(&s).await?;
    let started = Instant::now();
    let mut statement = crate::session::Statement::new(req.sql);
    if let Some(params) = &req.params {
        statement = statement.bind_json(params).map_err(|e| c.problem(e))?;
    }
    let answer = s
        .lens
        .sql(
            &s.defs.get().models,
            statement,
            c.cred.clone(),
            c.corr.clone(),
        )
        .await
        .and_then(|a| {
            let mut v = answer_json(&a.output)?;
            // With measures expanded: the statement that ran.
            v["sql"] = json!(a.sql);
            Ok(v)
        });
    let status = answer.as_ref().map_or_else(|e| e.problem().0, |_| 200);
    tracing::info!(request_id = %c.corr.request_id, status, elapsed_ms = started.elapsed().as_millis() as u64, "query");
    c.json(answer)
}

async fn tables(State(s): State<AppState>, c: Caller, Params(q): Params<TablesRequest>) -> Answer {
    let _slot = c.slot(&s).await?;
    let ns = q
        .namespace
        .map(|n| n.split('.').map(str::to_string).collect());
    let tables = s.lens.tables(c.cred.clone(), c.corr.clone(), ns).await;
    c.json(tables.map(|t| json!({ "tables": t })))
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
pub struct Problem(Box<Details>);

#[derive(Debug)]
struct Details {
    status: StatusCode,
    kind: &'static str,
    title: &'static str,
    detail: String,
    corr: Correlation,
}

impl Problem {
    /// An error, as what it is.
    pub fn new(error: Error, corr: &Correlation) -> Self {
        let (status, kind) = error.problem();
        let status = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        Self::refusal(status, kind, error.title(), error.to_string(), corr)
    }

    /// A request refused before anything ran.
    fn refusal(
        status: StatusCode,
        kind: &'static str,
        title: &'static str,
        detail: String,
        corr: &Correlation,
    ) -> Self {
        Self(Box::new(Details {
            status,
            kind,
            title,
            detail,
            corr: corr.clone(),
        }))
    }

    /// A body or query string that is not what the route takes.
    fn invalid(status: StatusCode, detail: String, corr: Option<Correlation>) -> Self {
        let corr = corr.unwrap_or_else(|| Correlation::new(None, None));
        Self::refusal(status, "invalid-request", "Invalid request", detail, &corr)
    }
}

impl IntoResponse for Problem {
    fn into_response(self) -> Response {
        let p = *self.0;
        let body = json!({
            "type": format!("https://hupe1980.github.io/berglens/problems/{}", p.kind),
            "title": p.title,
            "status": p.status.as_u16(),
            "detail": p.detail,
            "request_id": p.corr.request_id,
        });
        let mut r = (p.status, Json(body)).into_response();
        r.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/problem+json"),
        );
        if p.status == StatusCode::UNAUTHORIZED {
            r.headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        with_correlation(r, &p.corr)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The lineage file only grows; the table page reads its end.
    #[test]
    fn recent_lineage_reads_the_end_of_a_long_file() {
        let f = tempfile::NamedTempFile::new().unwrap();
        let line = |t: &str, run: usize| {
            json!({"eventTime": "t", "eventType": "COMPLETE", "job": {"name": "j"},
                   "run": {"runId": run.to_string()}, "inputs": [{"name": t}]})
            .to_string()
        };
        let mut text = line("sales.old", 0) + "\n";
        let mut run = 0;
        while (text.len() as u64) < LINEAGE_TAIL + 1000 {
            run += 1;
            text += &(line("sales.orders", run) + "\n");
        }
        std::fs::write(f.path(), text).unwrap();
        let last = recent_lineage(f.path(), "sales.orders", 3);
        let runs: Vec<&str> = last.iter().map(|e| e["run"].as_str().unwrap()).collect();
        assert_eq!(
            runs,
            [run, run - 1, run - 2].map(|r| r.to_string()),
            "newest first"
        );
        assert!(recent_lineage(f.path(), "sales.old", 3).is_empty());
        assert!(recent_lineage(f.path(), "orders", 3).is_empty());
    }
}
