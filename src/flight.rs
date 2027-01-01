//! Arrow Flight SQL for notebooks (ADBC), pandas/Polars and BI tools.
//!
//! Every call builds a fresh governed session for the caller named by its `authorization`
//! metadata ([`Lens::session_state`]): the same identity modes, restrictions, read-only planning
//! and budgets as HTTP and MCP. No session is shared between calls.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::execution::SessionState;
use datafusion::prelude::SQLOptions;
use datafusion_flight_sql_server::service::FlightSqlService;
use datafusion_flight_sql_server::session::SessionStateProvider;
use tokio::sync::Semaphore;
use tonic::{Request, Status};

use crate::error::{Error, Result};
use crate::session::Lens;
use crate::trace::Correlation;

/// Builds a session per Flight SQL call.
pub struct LensSessions {
    lens: Lens,
    slots: Arc<Semaphore>,
}

fn status(e: Error) -> Status {
    match e {
        Error::Unauthorized(m) => Status::unauthenticated(m),
        Error::Forbidden(m) => {
            Status::permission_denied(format!("the catalog refused access to {m}"))
        }
        Error::Budget(b) => Status::resource_exhausted(b.to_string()),
        Error::Busy(_) => Status::resource_exhausted(e.to_string()),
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
        // Who it is comes first: a slot is not given to, or waited for by, just anyone.
        let cred = self
            .lens
            .identity()
            .for_request(bearer, &corr)
            .await
            .map_err(status)?;
        // Held by the session's plans until their last batch is sent or their time is up.
        let wait = self.lens.budget().timeout;
        let slot = match tokio::time::timeout(wait, self.slots.clone().acquire_owned()).await {
            Ok(Ok(slot)) => slot,
            _ => return Err(status(Error::Busy(wait))),
        };
        tracing::info!(request_id = %corr.request_id, "flight sql call");
        self.lens
            .session_state(cred, corr, slot)
            .await
            .map_err(status)
    }
}

/// Serve Flight SQL, read-only statements only, until the process exits. A call holds one of
/// `slots` until its result is sent; the caller shares them with the other surfaces.
pub async fn serve(
    lens: Lens,
    listener: std::net::TcpListener,
    slots: Arc<Semaphore>,
) -> Result<()> {
    listener
        .set_nonblocking(true)
        .map_err(|e| Error::Config(e.to_string()))?;
    FlightSqlService::new_with_provider(Box::new(LensSessions { lens, slots }))
        .with_sql_options(
            SQLOptions::new()
                .with_allow_ddl(false)
                .with_allow_dml(false)
                .with_allow_statements(false),
        )
        .serve_with_listener(listener)
        .await
        .map_err(|e| Error::Upstream(format!("flight sql: {e}")))
}
