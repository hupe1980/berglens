//! `berglens serve`: the HTTP API (`/v1/…`), the MCP endpoint (`/mcp`), the UI (`/ui/`), health and
//! readiness, and the optional quality scheduler. Every request resolves its caller first; nothing
//! about one caller outlives the request.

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
use crate::config::{McpServer, ToolGroup};
use crate::error::{Error, Result};
use crate::identity::CatalogCredential;
use crate::mcp::{McpCaller, McpService, SQL_SCOPE};
use crate::semantic::{self, MetricQuery, Models};
use crate::session::Lens;
use crate::trace::Correlation;

/// Definitions that reload while serving; [`Live::get`] is the current version.
#[derive(Debug)]
pub struct Live<T>(std::sync::RwLock<Arc<T>>);

impl<T> Live<T> {
    fn new(v: T) -> Self {
        Self(std::sync::RwLock::new(Arc::new(v)))
    }

    /// The current version.
    pub fn get(&self) -> Arc<T> {
        self.0.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn set(&self, v: T) {
        *self.0.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(v);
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
    server: ServerSettings,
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
        let servers = cfg.mcp.effective(lens.identity().mode());
        for srv in &servers {
            for m in &srv.models {
                if models.get(Some(m)).is_err() {
                    return Err(Error::Config(format!(
                        "mcp server {}: no model named {m}",
                        srv.name
                    )));
                }
            }
        }
        Ok(Self {
            lens,
            defs: Arc::new(Live::new(Definitions {
                models,
                contracts: crate::quality::Contracts::load(&cfg.quality.contracts)?,
                products: crate::products::Products::load(&cfg.quality.products)?,
            })),
            mcp_servers: Arc::new(servers.into_iter().map(Arc::new).collect()),
            sources: Arc::new([
                cfg.metrics.models.clone(),
                cfg.quality.contracts.clone(),
                cfg.quality.products.clone(),
            ]),
            sinks: Arc::new(crate::lineage::Sinks::new(&cfg.lineage)?),
            alerts: Arc::new(crate::alerts::Alerts::default()),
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

    /// Of `tables` (`ns.table`), those `credential` can load — eight at a time. Used wherever a
    /// listing would otherwise name a table the caller's catalog hides from them.
    pub async fn loadable(
        &self,
        credential: &CatalogCredential,
        corr: &Correlation,
        tables: Vec<String>,
    ) -> Vec<String> {
        let mut out = Vec::new();
        for chunk in tables.chunks(8) {
            let loads = futures::future::join_all(chunk.iter().map(|t| {
                let (ns, name) = t.rsplit_once('.').unwrap_or(("", t));
                let ns: Vec<String> = ns.split('.').map(str::to_string).collect();
                let (cred, corr) = (credential.clone(), corr.clone());
                let name = name.to_string();
                async move { self.lens.load_table(cred, corr, &ns, &name).await.is_ok() }
            }))
            .await;
            out.extend(
                chunk
                    .iter()
                    .zip(loads)
                    .filter(|(_, ok)| *ok)
                    .map(|(t, _)| t.clone()),
            );
        }
        out
    }

    /// A product as shown: its text, owners and output ports, with only `visible` tables.
    pub fn product_json(
        &self,
        p: &crate::products::Product,
        visible: &std::collections::HashSet<String>,
    ) -> serde_json::Value {
        let defs = self.defs.get();
        let contracts = &defs.contracts;
        let ports: Vec<serde_json::Value> = p
            .resolve(contracts)
            .into_iter()
            .map(|mut r| {
                r.tables.retain(|t| visible.contains(t));
                serde_json::json!(r)
            })
            .collect();
        serde_json::json!({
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

    /// Products as `product_json`, tables filtered by what `credential` can load.
    pub async fn products_json(
        &self,
        credential: &CatalogCredential,
        corr: &Correlation,
        only: Option<&str>,
    ) -> Vec<serde_json::Value> {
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
            .await
            .into_iter()
            .collect();
        chosen
            .iter()
            .map(|p| self.product_json(p, &visible))
            .collect()
    }

    /// After a check run: its lineage events, then notices to the owners of failing tables.
    pub async fn report(&self, reports: &[crate::quality::TableReport]) {
        crate::telemetry::record_reports(reports);
        self.sinks
            .emit(reports, self.lens.catalog().base().as_str())
            .await;
        // Notices go out in the background: a slow receiver never holds the caller or a slot.
        // One definitions snapshot for the whole report.
        let (alerts, defs, reports) = (self.alerts.clone(), self.defs.get(), reports.to_vec());
        tokio::spawn(async move {
            alerts
                .notify(&reports, &defs.products, &defs.contracts)
                .await;
        });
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
            Models::load(models),
            crate::quality::Contracts::load(contracts),
            crate::products::Products::load(products),
        ) {
            (Ok(models), Ok(contracts), Ok(products)) => {
                // Gauges of contracts that are gone go with them.
                let targets: std::collections::HashSet<(String, String)> = contracts
                    .targets(None, None)
                    .into_iter()
                    .map(|(c, _, ns, t)| {
                        let id = c.id.clone().or_else(|| c.name.clone()).unwrap_or_default();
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
        cfg.allowed_hosts = state.server.allowed_hosts.clone();
        cfg.allowed_origins = state.server.allowed_origins.clone();
        if state.server.allowed_origins.is_empty() {
            // No browser origin is trusted unless configured (DNS rebinding, cross-site calls).
            cfg = cfg.enforce_origin_validation();
        }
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

/// RFC 9728 protected-resource metadata for one MCP server.
fn protected_resource(s: &AppState, headers: &HeaderMap, srv: &McpServer) -> Response {
    let base = base_url(s, headers);
    let mut scopes = vec![
        srv.scope
            .clone()
            .unwrap_or_else(|| "berglens:metrics".into()),
    ];
    if srv.has(ToolGroup::Sql) {
        scopes.push(SQL_SCOPE.into());
    }
    let name = if srv.name.is_empty() {
        "berglens".to_string()
    } else {
        format!("berglens {}", srv.name)
    };
    Json(serde_json::json!({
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
        let p = Problem::new(
            Error::Unauthorized(format!("this MCP server needs the {scope} scope")),
            &corr,
        );
        let mut r = p.into_response();
        *r.status_mut() = StatusCode::FORBIDDEN;
        return challenge(r, "insufficient_scope", Some(scope));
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

#[derive(Deserialize)]
struct ErasureRequest {
    table: String,
    #[serde(rename = "where")]
    predicate: String,
}

/// Where rows matching a predicate are still readable: main and every retained snapshot.
async fn erasure_check(
    State(s): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<ErasureRequest>,
) -> Response {
    let (corr, cred) = match s.caller(&headers).await {
        Ok(v) => v,
        Err(p) => return p.into_response(),
    };
    let _slot = match s.slot(&corr).await {
        Ok(p) => p,
        Err(p) => return p.into_response(),
    };
    match s
        .lens
        .erasure(&req.table, &req.predicate, cred, corr.clone())
        .await
    {
        Ok(v) => with_correlation(Json(v).into_response(), &corr),
        Err(e) => Problem::new(e, &corr).into_response(),
    }
}

#[derive(Deserialize)]
struct LastPublishableQuery {
    table: String,
    depth: Option<usize>,
}

/// The newest snapshot of `main` that passes the table's contracts. Not reported: history.
async fn quality_last_publishable(
    State(s): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<LastPublishableQuery>,
) -> Response {
    let (corr, cred) = match s.caller(&headers).await {
        Ok(v) => v,
        Err(p) => return p.into_response(),
    };
    let _slot = match s.slot(&corr).await {
        Ok(p) => p,
        Err(p) => return p.into_response(),
    };
    let defs = s.defs.get();
    match s
        .lens
        .last_publishable(
            &defs.contracts,
            &q.table,
            q.depth.unwrap_or(20),
            cred,
            corr.clone(),
        )
        .await
    {
        Ok(v) => with_correlation(Json(v).into_response(), &corr),
        Err(e) => Problem::new(e, &corr).into_response(),
    }
}

/// Every data product, with the tables behind its ports that the caller can load.
async fn products_list(State(s): State<AppState>, headers: HeaderMap) -> Response {
    let (corr, cred) = match s.caller(&headers).await {
        Ok(v) => v,
        Err(p) => return p.into_response(),
    };
    let products = s.products_json(&cred, &corr, None).await;
    with_correlation(
        Json(serde_json::json!({ "products": products })).into_response(),
        &corr,
    )
}

/// One data product.
async fn product_one(
    State(s): State<AppState>,
    headers: HeaderMap,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Response {
    let (corr, cred) = match s.caller(&headers).await {
        Ok(v) => v,
        Err(p) => return p.into_response(),
    };
    match s.products_json(&cred, &corr, Some(&id)).await.pop() {
        Some(p) => with_correlation(Json(p).into_response(), &corr),
        None => {
            let mut r =
                Problem::new(Error::Config(format!("no data product {id}")), &corr).into_response();
            *r.status_mut() = StatusCode::NOT_FOUND;
            r
        }
    }
}

/// Everything the table page shows, loaded under the caller's identity.
async fn table_facts(
    State(s): State<AppState>,
    headers: HeaderMap,
    axum::extract::Path((namespace, table)): axum::extract::Path<(String, String)>,
) -> Response {
    let (corr, cred) = match s.caller(&headers).await {
        Ok(v) => v,
        Err(p) => return p.into_response(),
    };
    let ns: Vec<String> = namespace.split('.').map(str::to_string).collect();
    let t = match s.lens.load_table(cred, corr.clone(), &ns, &table).await {
        Ok(t) => t,
        Err(e) => return Problem::new(e, &corr).into_response(),
    };
    let md = &t.metadata;
    let schema: Vec<serde_json::Value> = md
        .current_schema()
        .as_struct()
        .fields()
        .iter()
        .map(|f| serde_json::json!({"id": f.id, "name": f.name, "type": f.field_type.to_string(), "required": f.required, "doc": f.doc}))
        .collect();
    let snapshot = md.current_snapshot().map(|sn| {
        serde_json::json!({
            "id": sn.snapshot_id().to_string(),
            "timestamp_ms": sn.timestamp_ms(),
            "operation": format!("{:?}", sn.summary().operation).to_lowercase(),
            "summary": sn.summary().additional_properties,
        })
    });
    // Branches and tags (TableMetadata keeps refs private; its JSON form has them). `main` first.
    let mut refs: Vec<serde_json::Value> = serde_json::to_value(md.as_ref())
        .ok()
        .and_then(|j| j.get("refs").and_then(|r| r.as_object()).cloned())
        .unwrap_or_default()
        .into_iter()
        .map(|(name, r)| {
            let id = r["snapshot-id"].as_i64();
            let sn = id.and_then(|id| md.snapshot_by_id(id));
            serde_json::json!({
                "name": name,
                "type": r["type"],
                "snapshot_id": id.map(|i| i.to_string()),
                "timestamp_ms": sn.map(|s| s.timestamp_ms()),
                "records": sn.and_then(|s| s.summary().additional_properties.get("total-records").cloned()),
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
    let contracts: Vec<serde_json::Value> = s
        .defs.get().contracts
        .targets(None, Some(&full))
        .into_iter()
        .map(|(c, o, _, _)| {
            let rules = o.quality.len() + c.checked_slas(o) + o.properties.iter().map(|p| p.quality.len() + usize::from(p.required) + usize::from(p.unique)).sum::<usize>();
            serde_json::json!({"id": c.id.clone().or_else(|| c.name.clone()), "version": c.version, "object": o.name, "rules": rules})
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
    let lineage = recent_lineage(&s, &full, 10);
    let products: Vec<serde_json::Value> = s
        .defs
        .get()
        .products
        .offering(&full, &s.defs.get().contracts)
        .into_iter()
        .map(|p| serde_json::json!({"id": p.id, "name": p.name.clone().unwrap_or_else(|| p.id.clone())}))
        .collect();
    let body = serde_json::json!({
        "table": full,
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
    with_correlation(Json(body).into_response(), &corr)
}

/// The last `n` lineage events for a table from the JSON-lines sink, newest first.
fn recent_lineage(s: &AppState, table: &str, n: usize) -> Vec<serde_json::Value> {
    let Some(path) = s.sinks.jsonl_path() else {
        return vec![];
    };
    let Ok(text) = std::fs::read_to_string(path) else {
        return vec![];
    };
    text.lines()
        .rev()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .filter(|e| {
            e["inputs"]
                .as_array()
                .is_some_and(|a| a.iter().any(|i| i["name"] == table))
        })
        .take(n)
        .map(|e| {
            let assertions = e["inputs"][0]["facets"]["dataQualityAssertions"]["assertions"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            serde_json::json!({
                "time": e["eventTime"],
                "type": e["eventType"],
                "job": e["job"]["name"],
                "run": e["run"]["runId"],
                "version": e["inputs"][0]["facets"]["version"]["datasetVersion"],
                "passed": assertions.iter().filter(|a| a["success"] == true).count(),
                "failed": assertions.iter().filter(|a| a["success"] == false).count(),
            })
        })
        .collect()
}

#[derive(Deserialize, Default)]
struct CheckRequest {
    contract: Option<String>,
    table: Option<String>,
    /// Branch, tag or snapshot id; the current snapshot when absent.
    #[serde(rename = "ref")]
    reference: Option<String>,
}

async fn run_checks(
    s: &AppState,
    headers: &HeaderMap,
    contract: Option<&str>,
    table: Option<&str>,
    reference: Option<&str>,
) -> std::result::Result<(Correlation, Vec<crate::quality::TableReport>), Problem> {
    let (corr, cred) = s.caller(headers).await?;
    let _slot = s.slot(&corr).await?;
    let reports = s
        .lens
        .check(
            &s.defs.get().contracts,
            contract,
            table,
            reference,
            cred,
            corr.clone(),
        )
        .await
        .map_err(|e| Problem::new(e, &corr))?;
    s.report(&reports).await;
    Ok((corr, reports))
}

async fn quality_check(
    State(s): State<AppState>,
    headers: HeaderMap,
    body: Option<Json<CheckRequest>>,
) -> Response {
    let req = body.map(|b| b.0).unwrap_or_default();
    match run_checks(
        &s,
        &headers,
        req.contract.as_deref(),
        req.table.as_deref(),
        req.reference.as_deref(),
    )
    .await
    {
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
    #[serde(rename = "ref")]
    reference: Option<String>,
}

/// Is the table's current snapshot — or the snapshot of `ref`, for write-audit-publish —
/// publishable under its contracts?
async fn quality_verdict(
    State(s): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<VerdictQuery>,
) -> Response {
    match run_checks(&s, &headers, None, Some(&q.table), q.reference.as_deref()).await {
        Ok((corr, reports)) => {
            let body = verdict_json(&q.table, q.reference.as_deref(), &reports);
            with_correlation(Json(body).into_response(), &corr)
        }
        Err(p) => p.into_response(),
    }
}

/// A verdict: is the checked snapshot publishable, and which blocking rules say no. Shared by the
/// HTTP verdict and the MCP `check_table` tool.
pub fn verdict_json(
    table: &str,
    reference: Option<&str>,
    reports: &[crate::quality::TableReport],
) -> serde_json::Value {
    use crate::quality::Status;
    let failed: Vec<&crate::quality::RuleResult> = reports
        .iter()
        .flat_map(|r| r.results.iter())
        .filter(|x| x.blocking && matches!(x.status, Status::Failed | Status::Error))
        .collect();
    serde_json::json!({
        "table": table,
        "ref": reference,
        "snapshot_id": reports.first().and_then(|r| r.snapshot_id).map(|s| s.to_string()),
        "publishable": failed.is_empty(),
        "failed": failed,
        "contracts": reports.iter().map(|r| &r.contract).collect::<Vec<_>>(),
    })
}

/// Re-check tables whose snapshot changed — and tables with a freshness SLA every time — as the
/// service identity.
pub async fn schedule_checks(s: AppState, every: std::time::Duration) {
    let mut last: std::collections::HashMap<String, Option<i64>> = Default::default();
    let mut tick = tokio::time::interval(every);
    loop {
        tick.tick().await;
        for (c, o, ns, tbl) in s.defs.get().contracts.targets(None, None) {
            let name = format!("{}.{tbl}", ns.join("."));
            // Freshness changes while nothing commits: such tables are checked every tick.
            let timely = c.has_timeliness(o);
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
            if !timely && last.get(&name) == Some(&snap) {
                continue;
            }
            match s
                .lens
                .check(&s.defs.get().contracts, None, Some(&name), None, cred, corr)
                .await
            {
                Ok(reports) => {
                    s.report(&reports).await;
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
    let defs = s.defs.get();
    Json(serde_json::json!({
        "metrics": semantic::list(&defs.models, q.model.as_deref()),
        "verified_queries": semantic::verified_queries(&defs.models, q.model.as_deref()),
    }))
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
    match metric_body(&body).and_then(|(m, q)| {
        let defs = s.defs.get();
        semantic::explain(&defs.models, m.as_deref(), &q).map(|(model, l)| {
            let verified = semantic::verified(&defs.models, Some(&model), &q);
            (model, l, verified)
        })
    }) {
        Ok((model, l, verified)) => Json(serde_json::json!({"model": model, "sql": l.sql, "columns": l.columns, "branches": l.branches, "notes": l.notes, "verified": verified})).into_response(),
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
        .metric(
            &s.defs.get().models,
            model.as_deref(),
            &q,
            cred,
            corr.clone(),
        )
        .await
    {
        Ok(a) => {
            let body = serde_json::json!({
                "columns": a.output.schema.fields().iter().map(|f| serde_json::json!({"name": f.name(), "type": f.data_type().to_string()})).collect::<Vec<_>>(),
                "rows": rows_json(&a.output.schema, &a.output.batches),
                "provenance": a.output.provenance,
                "sql": a.lowered.sql,
                "notes": a.lowered.notes,
                "verified": a.verified,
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
            && !state.defs.get().contracts.is_empty()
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
    if let Some(t) = cfg.telemetry.listen {
        eprintln!("   metrics  http://{t}/metrics  (Prometheus)");
        tokio::spawn(async move {
            if let Err(e) = crate::telemetry::serve(t).await {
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
    // Measures (`AGG()` over model relations) expand into the statement that runs.
    let expanded = match crate::semantic::relational::expand(
        &s.defs.get().models,
        &req.sql,
        crate::session::CATALOG_NAME,
    ) {
        Ok(x) => x.map(|x| x.sql),
        Err(e) => return Problem::new(e, &corr).into_response(),
    };
    let ran = expanded.as_deref().unwrap_or(&req.sql);
    let result = s.lens.query(cred, corr.clone(), ran).await;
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
                "sql": ran,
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
