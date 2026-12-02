//! One statement, for one caller, inside one budget.
//!
//! [`Lens`] is long-lived and holds no caller state. Every [`Lens::query`] builds a fresh
//! DataFusion session around a fresh [`CatalogSession`]: table loads, plans, credentials and
//! results live exactly as long as the request, so nothing restricted for one identity can be
//! served to another.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider};
use datafusion::datasource::TableProvider;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};
use futures::StreamExt;

use crate::catalog::{Catalog, CatalogSession};
use crate::config::{Budget, Config};
use crate::error::{BudgetExceeded, Error, Result};
use crate::identity::{CatalogCredential, Identity};
use crate::provenance::Provenance;
use crate::restrict::actions::new_salt;
use crate::scan::{IcebergTableProvider, ReadContext, table_reads};
use crate::trace::Correlation;

/// The DataFusion catalog name tables live under: `iceberg.<namespace>.<table>`, or just
/// `<namespace>.<table>`.
pub const CATALOG_NAME: &str = "iceberg";

/// Rows, schema and provenance of one statement.
#[derive(Debug)]
pub struct QueryOutput {
    /// Result schema.
    pub schema: SchemaRef,
    /// Result rows, at most the row limit.
    pub batches: Vec<RecordBatch>,
    /// What was read and under which identity.
    pub provenance: Provenance,
}

/// A table visible to the caller.
#[derive(Debug, Clone, serde::Serialize)]
pub struct TableEntry {
    /// Namespace levels.
    pub namespace: Vec<String>,
    /// Table name.
    pub name: String,
    /// Whether the catalog restricts it for this caller; `None` if it could not be loaded.
    pub restricted: Option<bool>,
}

/// A catalog connection plus identity and budget. Cheap to share; holds no caller state.
#[derive(Debug, Clone)]
pub struct Lens {
    catalog: Arc<Catalog>,
    identity: Arc<Identity>,
    budget: Budget,
    http: reqwest::Client,
    /// `ns.table` patterns this lens may resolve; `None` is every table the caller can load.
    scope: Option<Arc<Vec<String>>>,
}

impl Lens {
    /// Storage access for reading a table's own metadata files (manifests). Never ambient
    /// credentials for a locked-down table; local files only with a loopback catalog.
    pub(crate) fn file_io(&self, t: &crate::catalog::LoadedTable) -> iceberg::io::FileIO {
        crate::storage::file_io(
            &t.properties,
            &t.storage_credentials,
            t.locked_down(),
            crate::config::is_loopback(self.catalog.base()),
            Default::default(),
            self.http.clone(),
        )
    }

    /// The request time limit.
    pub(crate) fn timeout(&self) -> std::time::Duration {
        self.budget.timeout
    }

    /// Build from configuration.
    pub fn new(cfg: &Config) -> Result<Self> {
        let catalog = Arc::new(Catalog::new(
            cfg.catalog_url()?,
            cfg.catalog.warehouse.clone(),
        )?);
        let identity = Identity::new(cfg)?;
        let http = reqwest::Client::builder()
            .user_agent(concat!("berglens/", env!("CARGO_PKG_VERSION")))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| Error::Config(format!("HTTP client: {e}")))?;
        Ok(Self {
            catalog,
            identity,
            budget: cfg.budget.clone(),
            http,
            scope: None,
        })
    }

    /// The identity resolver.
    pub fn identity(&self) -> &Arc<Identity> {
        &self.identity
    }

    /// The catalog.
    pub fn catalog(&self) -> &Arc<Catalog> {
        &self.catalog
    }

    /// The budget.
    pub fn budget(&self) -> &Budget {
        &self.budget
    }

    /// The same lens limited to tables matching `patterns` (see [`crate::config::table_matches`]):
    /// other tables do not exist for it — not in planning, `DESCRIBE`, `EXPLAIN`,
    /// `information_schema`, `SHOW` or error messages. Empty patterns change nothing.
    pub fn with_tables(&self, patterns: &[String]) -> Self {
        let mut l = self.clone();
        if !patterns.is_empty() {
            l.scope = Some(Arc::new(patterns.to_vec()));
        }
        l
    }

    /// Whether this lens may resolve `table` in the dotted namespace `ns`.
    fn allows(&self, ns: &str, table: &str) -> bool {
        let levels: Vec<String> = ns.split('.').map(str::to_string).collect();
        allows(self.scope.as_deref().map(Vec::as_slice), &levels, table)
    }

    /// The same lens with a lower row cap (never a higher one).
    pub fn with_rows(&self, rows: u64) -> Self {
        let mut l = self.clone();
        l.budget.rows = l.budget.rows.min(rows.max(1));
        l
    }

    /// Run one read statement.
    pub async fn query(
        &self,
        credential: CatalogCredential,
        corr: Correlation,
        sql: &str,
    ) -> Result<QueryOutput> {
        let started = Instant::now();
        let deadline = started + self.budget.timeout;
        let timeout = self.budget.timeout;
        let out =
            match tokio::time::timeout(timeout, self.run(credential, corr, sql, started, deadline))
                .await
            {
                Ok(r) => r.map_err(|e| match e {
                    Error::Budget(BudgetExceeded::Time(_)) => {
                        Error::Budget(BudgetExceeded::Time(timeout))
                    }
                    other => other,
                }),
                Err(_) => Err(Error::Budget(BudgetExceeded::Time(timeout))),
            };
        use crate::telemetry::{Outcome, record_query};
        match &out {
            Ok(o) => record_query(
                Outcome::Ok,
                started.elapsed(),
                o.provenance.rows,
                o.provenance.files(),
                o.provenance.bytes(),
            ),
            Err(Error::ReadOnly(_) | Error::Restriction { .. }) => {
                record_query(Outcome::Refused, started.elapsed(), 0, 0, 0)
            }
            Err(_) => record_query(Outcome::Error, started.elapsed(), 0, 0, 0),
        }
        out
    }

    async fn run(
        &self,
        credential: CatalogCredential,
        corr: Correlation,
        sql: &str,
        started: Instant,
        deadline: Instant,
    ) -> Result<QueryOutput> {
        let identity = credential.mode.as_str().to_string();
        let subject = credential.subject.clone();
        let session = Arc::new(
            self.catalog
                .session(credential, corr.clone(), deadline)
                .await?,
        );
        let ctx = self.context(session.clone(), sql).await?;
        let options = SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false)
            .with_allow_statements(false);
        let df = match ctx.sql_with_options(sql, options).await {
            Ok(df) => df,
            Err(e) => return Err(self.explain_error(e.into(), &session).await),
        };
        let plan: Arc<dyn ExecutionPlan> = df
            .create_physical_plan()
            .await
            .map_err(|e| self.map_err(e))?;
        let schema = plan.schema();
        let mut stream =
            execute_stream(plan.clone(), ctx.task_ctx()).map_err(|e| self.map_err(e))?;
        let limit = self.budget.rows;
        let mut rows = 0u64;
        let mut truncated = false;
        let mut batches = Vec::new();
        while let Some(b) = stream.next().await {
            let b = b.map_err(|e| self.map_err(e))?;
            let left = limit - rows;
            if (b.num_rows() as u64) > left {
                batches.push(b.slice(0, left as usize));
                rows = limit;
                truncated = true;
                break;
            }
            rows += b.num_rows() as u64;
            batches.push(b);
        }
        drop(stream);
        let provenance = Provenance {
            request_id: corr.request_id.clone(),
            trace_id: corr.trace_id().to_string(),
            identity,
            subject,
            tables: table_reads(&plan),
            rows,
            truncated,
            row_limit: limit,
            elapsed_ms: started.elapsed().as_millis() as u64,
        };
        Ok(QueryOutput {
            schema,
            batches,
            provenance,
        })
    }

    fn map_err(&self, e: datafusion::error::DataFusionError) -> Error {
        if matches!(
            e.find_root(),
            datafusion::error::DataFusionError::ResourcesExhausted(_)
        ) {
            return Error::Budget(BudgetExceeded::Memory(self.budget.memory));
        }
        let msg = e.to_string();
        match Error::from(e) {
            Error::Sql(_) | Error::Engine(_) if is_read_only_refusal(&msg) => {
                Error::ReadOnly(refused_kind(&msg))
            }
            other => other,
        }
    }

    /// Turn "table not found" into a suggestion of visible names.
    async fn explain_error(&self, e: Error, session: &CatalogSession) -> Error {
        let msg = e.to_string();
        if is_read_only_refusal(&msg) {
            return Error::ReadOnly(refused_kind(&msg));
        }
        let Some(name) = missing_table(&msg) else {
            return e;
        };
        let mut candidates = Vec::new();
        if let Ok(nss) = session.list_namespaces().await {
            for ns in nss.iter().take(50) {
                if let Ok(ts) = session.list_tables(ns).await {
                    candidates.extend(
                        ts.into_iter()
                            .map(|t| format!("{}.{}", t.namespace.join("."), t.name)),
                    );
                }
            }
        }
        let short = name.trim_start_matches(&format!("{CATALOG_NAME}."));
        let mut scored: Vec<(usize, String)> = candidates
            .into_iter()
            .map(|c| (edit_distance(short, &c), c))
            .collect();
        scored.sort();
        let close: Vec<String> = scored
            .into_iter()
            .filter(|(d, c)| {
                *d <= short.len().max(3) / 2 + 1
                    && c.rsplit_once('.').is_some_and(|(ns, t)| self.allows(ns, t))
            })
            .take(3)
            .map(|(_, c)| c)
            .collect();
        let suggestion = if close.is_empty() {
            String::new()
        } else {
            format!("; did you mean {}?", close.join(", "))
        };
        Error::TableNotFound {
            name: short.to_string(),
            suggestion,
        }
    }

    async fn context(&self, session: Arc<CatalogSession>, sql: &str) -> Result<SessionContext> {
        let lower = sql.to_ascii_lowercase();
        let listing =
            lower.contains("information_schema") || lower.trim_start().starts_with("show");
        let state = self.state(session, listing, None).await?;
        Ok(SessionContext::new_with_state(state))
    }

    /// The governed session state every query path shares: only the berglens catalog, restricted
    /// scans, no object stores, a memory pool, and — for paths that do not run their own budget
    /// loop — a root operator enforcing the deadline and row cap.
    async fn state(
        &self,
        session: Arc<CatalogSession>,
        listing: bool,
        budget: Option<crate::budget::BudgetRule>,
    ) -> Result<datafusion::execution::SessionState> {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(FairSpillPool::new(self.budget.memory as usize)))
            .with_object_store_registry(Arc::new(crate::budget::NoObjectStores))
            .build_arc()
            .map_err(|e| Error::Engine(e.to_string()))?;
        let config = SessionConfig::new()
            .with_information_schema(true)
            .with_create_default_catalog_and_schema(false)
            .with_default_catalog_and_schema(CATALOG_NAME, "default");
        let mut builder = SessionStateBuilder::new()
            .with_config(config)
            .with_runtime_env(runtime)
            .with_default_features();
        if let Some(rule) = budget {
            builder = builder.with_physical_optimizer_rule(Arc::new(rule));
        }
        let state = builder.build();
        let read = Arc::new(ReadContext {
            session: session.clone(),
            http: self.http.clone(),
            salt: new_salt(),
            allow_local_files: crate::config::is_loopback(self.catalog.base()),
        });
        let listing = if listing {
            let mut all = list_all(&session).await?;
            for (ns, tables) in all.iter_mut() {
                tables.retain(|t| self.allows(ns, t));
            }
            all.retain(|_, t| !t.is_empty() || self.scope.is_none());
            Some(all)
        } else {
            None
        };
        state.catalog_list().register_catalog(
            CATALOG_NAME.to_string(),
            Arc::new(LensCatalog {
                read,
                listing,
                loaded: Default::default(),
                scope: self.scope.clone(),
            }),
        );
        Ok(state)
    }

    /// A governed session for one call of a protocol that executes plans itself (Flight SQL):
    /// the caller's identity, restrictions, read-only planning by the caller, memory pool, and a
    /// root operator failing past the deadline or row cap. The namespace listing is pre-fetched so
    /// metadata calls see exactly what the caller can see.
    pub async fn session_state(
        &self,
        credential: CatalogCredential,
        corr: Correlation,
    ) -> Result<datafusion::execution::SessionState> {
        let deadline = Instant::now() + self.budget.timeout;
        let session = Arc::new(self.catalog.session(credential, corr, deadline).await?);
        self.state(
            session,
            true,
            Some(crate::budget::BudgetRule {
                deadline,
                rows: self.budget.rows,
            }),
        )
        .await
    }

    /// Load one table under the caller's identity (metadata, restrictions, planning mode).
    pub async fn load_table(
        &self,
        credential: CatalogCredential,
        corr: Correlation,
        namespace: &[String],
        name: &str,
    ) -> Result<crate::catalog::LoadedTable> {
        let deadline = Instant::now() + self.budget.timeout;
        let session = self.catalog.session(credential, corr, deadline).await?;
        session.load_table(namespace, name).await
    }

    /// Every table the caller can see, with whether it is restricted.
    pub async fn tables(
        &self,
        credential: CatalogCredential,
        corr: Correlation,
        namespace: Option<Vec<String>>,
    ) -> Result<Vec<TableEntry>> {
        let deadline = Instant::now() + self.budget.timeout;
        let session = self.catalog.session(credential, corr, deadline).await?;
        let nss = match namespace {
            Some(ns) => vec![ns],
            None => session.list_namespaces().await?,
        };
        let mut ids = Vec::new();
        for ns in &nss {
            ids.extend(session.list_tables(ns).await?);
        }
        let session = &session;
        let out = futures::stream::iter(ids)
            .map(|id| async move {
                let restricted = match session.load_table(&id.namespace, &id.name).await {
                    Ok(t) => Some(!t.restrictions.is_empty()),
                    Err(Error::Restriction { .. }) => Some(true),
                    Err(_) => None,
                };
                TableEntry {
                    namespace: id.namespace,
                    name: id.name,
                    restricted,
                }
            })
            .buffered(8)
            .collect()
            .await;
        Ok(out)
    }
}

async fn list_all(s: &CatalogSession) -> Result<HashMap<String, Vec<String>>> {
    let mut out = HashMap::new();
    for ns in s.list_namespaces().await? {
        let tables = s.list_tables(&ns).await?;
        out.insert(ns.join("."), tables.into_iter().map(|t| t.name).collect());
    }
    Ok(out)
}

fn is_read_only_refusal(msg: &str) -> bool {
    [
        "DDL not supported",
        "DML not supported",
        "Statement not supported",
        "Unsupported logical plan: Copy",
    ]
    .iter()
    .any(|p| msg.contains(p))
}

fn refused_kind(msg: &str) -> String {
    for (needle, what) in [
        ("DDL not supported", "DDL"),
        ("DML not supported", "a data change"),
        ("Statement not supported", "this statement"),
    ] {
        if msg.contains(needle) {
            return what.into();
        }
    }
    "this statement".into()
}

fn missing_table(msg: &str) -> Option<String> {
    let i = msg.find("table '")?;
    let rest = &msg[i + 7..];
    let end = rest.find('\'')?;
    msg[i..]
        .contains("not found")
        .then(|| rest[..end].to_string())
}

fn edit_distance(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.chars().enumerate() {
        let mut cur = vec![i + 1; b.len() + 1];
        for (j, cb) in b.iter().enumerate() {
            cur[j + 1] = (prev[j] + usize::from(ca != *cb))
                .min(prev[j + 1] + 1)
                .min(cur[j] + 1);
        }
        prev = cur;
    }
    prev[b.len()]
}

/// Tables loaded in this request, keyed by (namespace, name).
type Loaded = Arc<Mutex<HashMap<(String, String), Arc<dyn TableProvider>>>>;

/// The catalog as DataFusion sees it for one request.
#[derive(Debug)]
struct LensCatalog {
    read: Arc<ReadContext>,
    listing: Option<HashMap<String, Vec<String>>>,
    loaded: Loaded,
    scope: Option<Arc<Vec<String>>>,
}

/// Whether `table` in namespace `ns` is inside `scope` (no scope: everything).
fn allows(scope: Option<&[String]>, ns: &[String], table: &str) -> bool {
    let ns: Vec<&str> = ns.iter().map(String::as_str).collect();
    scope.is_none_or(|s| {
        s.iter()
            .any(|p| crate::config::table_matches_parts(p, &ns, table))
    })
}

impl CatalogProvider for LensCatalog {
    fn schema_names(&self) -> Vec<String> {
        let mut v: Vec<String> = self
            .listing
            .as_ref()
            .map(|l| l.keys().cloned().collect())
            .unwrap_or_default();
        v.sort();
        v
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        Some(Arc::new(LensSchema {
            namespace: name.split('.').map(str::to_string).collect(),
            key: name.to_string(),
            read: self.read.clone(),
            tables: self.listing.as_ref().and_then(|l| l.get(name).cloned()),
            loaded: self.loaded.clone(),
            scope: self.scope.clone(),
        }))
    }
}

#[derive(Debug)]
struct LensSchema {
    namespace: Vec<String>,
    key: String,
    read: Arc<ReadContext>,
    tables: Option<Vec<String>>,
    loaded: Loaded,
    scope: Option<Arc<Vec<String>>>,
}

#[async_trait]
impl SchemaProvider for LensSchema {
    fn table_names(&self) -> Vec<String> {
        self.tables.clone().unwrap_or_default()
    }

    async fn table(&self, name: &str) -> datafusion::error::Result<Option<Arc<dyn TableProvider>>> {
        // Outside the lens's scope a table does not exist — whatever the caller could load.
        // The base is what the ref fallback below loads: split at the same (last) `@`.
        let base = name.rsplit_once('@').map_or(name, |(b, _)| b);
        let scope = self.scope.as_deref().map(Vec::as_slice);
        if !allows(scope, &self.namespace, base) {
            return Ok(None);
        }
        // A table literally named `x@y` is looked up only when that name itself is in scope.
        let literal_ok = allows(scope, &self.namespace, name);
        let key = (self.key.clone(), name.to_string());
        if let Some(t) = self.loaded.lock().unwrap().get(&key) {
            return Ok(Some(t.clone()));
        }
        let ext = |e: Error| datafusion::error::DataFusionError::External(Box::new(e));
        // `orders@audit` reads a branch, tag or snapshot id — unless a table has that literal name.
        // `t@snapshot-id=<id>` is always a snapshot: no table of that literal name is looked up.
        let literal = if name.contains("@snapshot-id=") || !literal_ok {
            Err(Error::TableNotFound {
                name: name.into(),
                suggestion: String::new(),
            })
        } else {
            self.read.session.load_table(&self.namespace, name).await
        };
        let (table, at) = match literal {
            Ok(t) => (t, None),
            Err(Error::TableNotFound { .. }) => {
                let Some((base, at)) = name
                    .rsplit_once('@')
                    .filter(|(b, a)| !b.is_empty() && !a.is_empty())
                else {
                    return Ok(None);
                };
                match self.read.session.load_table(&self.namespace, base).await {
                    Ok(t) => (t, Some(at)),
                    Err(Error::TableNotFound { .. }) => return Ok(None),
                    Err(e) => return Err(ext(e)),
                }
            }
            Err(e) => return Err(ext(e)),
        };
        let provider = match at {
            None => IcebergTableProvider::try_new(table, self.read.clone()),
            Some(at) => IcebergTableProvider::at(table, self.read.clone(), at),
        };
        let provider: Arc<dyn TableProvider> = Arc::new(provider.map_err(ext)?);
        self.loaded.lock().unwrap().insert(key, provider.clone());
        Ok(Some(provider))
    }

    fn table_exist(&self, name: &str) -> bool {
        self.tables
            .as_ref()
            .is_some_and(|t| t.iter().any(|n| n == name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suggestions_by_edit_distance() {
        assert_eq!(edit_distance("sales.ordrs", "sales.orders"), 1);
        assert_eq!(
            missing_table("Error during planning: table 'iceberg.sales.ordrs' not found"),
            Some("iceberg.sales.ordrs".into())
        );
    }
}
