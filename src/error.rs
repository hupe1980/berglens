//! Error kinds, exit codes and HTTP problem details.

use std::time::Duration;

/// Result alias.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Everything berglens can fail with, grouped by what the caller should do about it.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Configuration or command-line usage is wrong.
    #[error("{0}")]
    Config(String),
    /// The statement is not a read.
    #[error("berglens is read-only: {0} is not allowed")]
    ReadOnly(String),
    /// The SQL is invalid, or names something that does not exist.
    #[error("{0}")]
    Sql(String),
    /// A table does not exist or is not visible to the caller.
    #[error("table {name} not found{suggestion}")]
    TableNotFound {
        /// The name as written.
        name: String,
        /// "; did you mean …?" or empty.
        suggestion: String,
    },
    /// A namespace does not exist or is not visible to the caller.
    #[error("namespace {0} not found")]
    NamespaceNotFound(String),
    /// The catalog returned a restriction berglens cannot apply in full; the query is refused.
    #[error("cannot apply the read restrictions on {table}: {reason}")]
    Restriction {
        /// Table identifier.
        table: String,
        /// What could not be applied.
        reason: String,
    },
    /// The caller is not authenticated or not allowed.
    #[error("{0}")]
    Unauthorized(String),
    /// The catalog refused access.
    #[error("the catalog refused access to {0}")]
    Forbidden(String),
    /// A budget was exceeded.
    #[error("{0}")]
    Budget(BudgetExceeded),
    /// The catalog, identity provider or object store failed.
    #[error("{0}")]
    Upstream(String),
    /// Anything the query engine reports.
    #[error("{0}")]
    Engine(String),
    /// Every query slot stayed taken for the whole time budget.
    #[error("the server is busy: all query slots were taken for {} (raise server.max_concurrent)", humantime::format_duration(*.0))]
    Busy(Duration),
    /// Data-contract checks failed (the report was printed).
    #[error("{0} blocking quality check(s) failed")]
    ChecksFailed(usize),
    /// Rows an erasure check looked for are still there, or could not be ruled out (the report was
    /// printed).
    #[error("not erased: rows are still readable, or some files could not be checked")]
    NotErased,
    /// A metric query violates Ossie's rules.
    #[error("{code}: {message}")]
    Metric {
        /// Ossie error code (`E_…`).
        code: &'static str,
        /// Explanation and remedy.
        message: String,
    },
}

/// Which budget was exceeded.
#[derive(Debug, Clone)]
pub enum BudgetExceeded {
    /// Wall-clock limit for the whole request.
    Time(Duration),
    /// Memory limit for the query.
    Memory(u64),
    /// Disk limit for what does not fit in memory.
    Spill(u64),
}

impl std::fmt::Display for BudgetExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Time(d) => write!(
                f,
                "query exceeded the time limit of {} (raise budget.timeout)",
                humantime::format_duration(*d)
            ),
            Self::Spill(b) => write!(
                f,
                "query exceeded the disk limit of {} MiB for data that does not fit in memory (raise budget.spill)",
                b / (1024 * 1024)
            ),
            Self::Memory(b) => write!(
                f,
                "query exceeded the memory limit of {} MiB (raise budget.memory)",
                b / (1024 * 1024)
            ),
        }
    }
}

impl Error {
    /// `table` is no longer the table this request loaded: dropped and created again meanwhile.
    pub(crate) fn replaced(table: &str) -> Self {
        Self::Upstream(format!(
            "{table} was replaced by another table of that name meanwhile: try again"
        ))
    }

    /// Process exit code for the CLI.
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Config(_) => 2,
            Self::Budget(_) => 3,
            Self::Restriction { .. } | Self::Unauthorized(_) | Self::Forbidden(_) => 4,
            _ => 1,
        }
    }

    /// Whether this is how a catalog hides a table from a caller: not found, or refused. Any other
    /// failure says nothing about what the caller may see.
    pub fn hides(&self) -> bool {
        matches!(
            self,
            Self::TableNotFound { .. } | Self::NamespaceNotFound(_) | Self::Forbidden(_)
        )
    }

    /// HTTP status and problem type slug.
    pub fn problem(&self) -> (u16, &'static str) {
        match self {
            Self::Config(_) => (400, "config"),
            Self::ReadOnly(_) => (400, "read-only"),
            Self::Sql(_) => (400, "sql"),
            Self::TableNotFound { .. } | Self::NamespaceNotFound(_) => (404, "not-found"),
            Self::Restriction { .. } => (422, "restriction-unapplicable"),
            Self::Unauthorized(_) => (401, "unauthorized"),
            Self::Forbidden(_) => (403, "forbidden"),
            Self::Budget(BudgetExceeded::Time(_)) => (408, "budget-exceeded"),
            Self::Budget(BudgetExceeded::Memory(_) | BudgetExceeded::Spill(_)) => {
                (413, "budget-exceeded")
            }
            Self::Upstream(_) => (502, "catalog-unavailable"),
            Self::Engine(_) => (500, "engine"),
            Self::Metric { .. } => (422, "metric-query"),
            Self::Busy(_) => (503, "busy"),
            Self::ChecksFailed(_) => (422, "checks-failed"),
            Self::NotErased => (422, "not-erased"),
        }
    }

    /// Short human title for the problem type.
    pub fn title(&self) -> &'static str {
        match self.problem().1 {
            "config" => "Invalid configuration",
            "read-only" => "Statement not allowed",
            "sql" => "Invalid query",
            "not-found" => "Table not found",
            "restriction-unapplicable" => "Read restriction cannot be applied",
            "unauthorized" => "Not authenticated",
            "forbidden" => "Access refused",
            "budget-exceeded" => "Budget exceeded",
            "busy" => "Server busy",
            "catalog-unavailable" => "Catalog unavailable",
            "metric-query" => "Invalid metric query",
            _ => "Query failed",
        }
    }
}

impl From<datafusion::error::DataFusionError> for Error {
    fn from(e: datafusion::error::DataFusionError) -> Self {
        use datafusion::error::DataFusionError as D;
        // An error raised inside our own scan crosses DataFusion as `External`; unwrap it so
        // its kind (restriction, upstream, forbidden) survives.
        match e {
            D::External(inner) => match inner.downcast::<Error>() {
                Ok(ours) => *ours,
                Err(other) => Error::Engine(other.to_string()),
            },
            D::Context(_, inner) => Error::from(*inner),
            D::Shared(inner) => match std::sync::Arc::try_unwrap(inner) {
                Ok(e) => Error::from(e),
                Err(arc) => Error::Engine(arc.to_string()),
            },
            D::ResourcesExhausted(_) => Error::Engine(e.to_string()),
            D::SQL(..) | D::Plan(_) | D::SchemaError(..) => {
                Error::Sql(strip_df_prefix(&e.to_string()))
            }
            other => {
                let m = strip_df_prefix(&other.to_string());
                // The guard of a decorrelated subquery (semantic::relational) fails a cast on
                // purpose; its text is the refusal.
                let code = crate::semantic::relational::AMBIGUOUS;
                match m.find(code) {
                    Some(i) => Error::Metric {
                        code,
                        message: m[i + code.len()..]
                            .trim_start_matches(": ")
                            .split('\'')
                            .next()
                            .unwrap_or_default()
                            .to_string(),
                    },
                    None => Error::Engine(m),
                }
            }
        }
    }
}

impl From<iceberg::Error> for Error {
    fn from(e: iceberg::Error) -> Self {
        Error::Upstream(e.to_string())
    }
}

fn strip_df_prefix(s: &str) -> String {
    for p in [
        "Error during planning: ",
        "SQL error: ",
        "Schema error: ",
        "Execution error: ",
    ] {
        if let Some(rest) = s.strip_prefix(p) {
            return rest.to_string();
        }
    }
    s.to_string()
}
