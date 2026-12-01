//! Arrow Flight SQL for notebooks (ADBC), pandas/Polars and BI tools.
//!
//! Every call builds a fresh governed session for the caller named by its `authorization`
//! metadata ([`Lens::session_state`]): the same identity modes, restrictions, read-only planning
//! and budgets as HTTP and MCP. Nothing is shared between calls.

use std::net::SocketAddr;

use async_trait::async_trait;
use datafusion::execution::SessionState;
use datafusion::prelude::SQLOptions;
use datafusion_flight_sql_server::service::FlightSqlService;
use datafusion_flight_sql_server::session::SessionStateProvider;
use tonic::{Request, Status};

use crate::error::{Error, Result};
use crate::session::Lens;
use crate::trace::Correlation;

/// Builds a session per Flight SQL call.
pub struct LensSessions {
    lens: Lens,
    slots: std::sync::Arc<tokio::sync::Semaphore>,
}

impl LensSessions {
    /// Sessions over a lens, at most `max_concurrent` building at once.
    pub fn new(lens: Lens, max_concurrent: usize) -> Self {
        Self {
            lens,
            slots: std::sync::Arc::new(tokio::sync::Semaphore::new(max_concurrent.max(1))),
        }
    }
}

fn status(e: Error) -> Status {
    match e {
        Error::Unauthorized(m) => Status::unauthenticated(m),
        Error::Forbidden(m) => {
            Status::permission_denied(format!("the catalog refused access to {m}"))
        }
        Error::Budget(b) => Status::resource_exhausted(b.to_string()),
        Error::Restriction { .. } => Status::failed_precondition(e.to_string()),
        Error::Config(m) | Error::Sql(m) => Status::invalid_argument(m),
        other => Status::unavailable(other.to_string()),
    }
}

#[async_trait]
impl SessionStateProvider for LensSessions {
    async fn new_context(
        &self,
        request: &Request<()>,
    ) -> std::result::Result<SessionState, Status> {
        let md = request.metadata();
        let get = |k: &str| md.get(k).and_then(|v| v.to_str().ok());
        let corr = Correlation::new(get("traceparent"), get("x-request-id"));
        let bearer = get("authorization")
            .and_then(|v| v.split_once(' '))
            .filter(|(s, _)| s.eq_ignore_ascii_case("bearer"))
            .map(|(_, t)| t.trim());
        let _permit = self
            .slots
            .acquire()
            .await
            .map_err(|_| Status::unavailable("shutting down"))?;
        let cred = self
            .lens
            .identity()
            .for_request(bearer, &corr)
            .await
            .map_err(status)?;
        tracing::info!(request_id = %corr.request_id, "flight sql call");
        self.lens.session_state(cred, corr).await.map_err(status)
    }
}

/// The Flight SQL service: read-only statements only.
pub fn service(lens: Lens, max_concurrent: usize) -> FlightSqlService {
    FlightSqlService::new_with_provider(Box::new(LensSessions::new(lens, max_concurrent)))
        .with_sql_options(
            SQLOptions::new()
                .with_allow_ddl(false)
                .with_allow_dml(false)
                .with_allow_statements(false),
        )
}

/// Serve Flight SQL on `addr` until the process exits.
pub async fn serve(lens: Lens, addr: SocketAddr, max_concurrent: usize) -> Result<()> {
    let listener = std::net::TcpListener::bind(addr)
        .map_err(|e| Error::Config(format!("cannot listen on {addr}: {e}")))?;
    listener
        .set_nonblocking(true)
        .map_err(|e| Error::Config(e.to_string()))?;
    service(lens, max_concurrent)
        .serve_with_listener(listener)
        .await
        .map_err(|e| Error::Upstream(format!("flight sql: {e}")))
}
