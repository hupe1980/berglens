//! One statement, for one caller, inside one budget.
//!
//! [`Lens`] is long-lived. Every [`Lens::query`] builds a fresh DataFusion session around a fresh
//! [`CatalogSession`]: table loads, restrictions, plans, credentials and results live exactly as
//! long as the request, so nothing restricted for one identity can be served to another. What the
//! lens does remember is in [`crate::cache`].

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider};
use datafusion::common::utils::quote_identifier;
use datafusion::common::{ParamValues, ScalarValue};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};
use futures::{StreamExt, TryStreamExt};
use sqlparser::keywords::ALL_KEYWORDS;

use crate::cache::Cache;
use crate::catalog::{CONCURRENT_REQUESTS, Catalog, CatalogSession};
use crate::config::{Budget, Config};
use crate::error::{BudgetExceeded, Error, Result};
use crate::identity::{CatalogCredential, Identity};
use crate::memory::{Held, QueryPool, merge_reserve, out_of_memory};
use crate::provenance::Provenance;
use crate::restrict::actions::new_salt;
use crate::scan::{IcebergTableProvider, ReadContext, table_reads};
use crate::trace::Correlation;

/// The DataFusion catalog name tables live under: `iceberg.<namespace>.<table>`, or just
/// `<namespace>.<table>`.
pub const CATALOG_NAME: &str = "iceberg";

/// A read statement and the values of its parameters. Plain SQL text converts into one.
///
/// ```
/// use berglens::session::Statement;
///
/// let s = Statement::new("SELECT * FROM shop.orders WHERE order_id = $1").bind(["O-1"]);
/// let s = Statement::new("SELECT * FROM shop.orders WHERE order_id = $id").bind_named([("id", "O-1")]);
/// ```
#[derive(Debug, Clone)]
pub struct Statement {
    pub(crate) sql: String,
    params: Option<ParamValues>,
}

impl Statement {
    /// A statement without parameters yet.
    pub fn new(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            params: None,
        }
    }

    /// Values for `$1`, `$2`, … in order. A value is never parsed as SQL.
    pub fn bind<V: Into<ScalarValue>>(mut self, values: impl IntoIterator<Item = V>) -> Self {
        let values: Vec<ScalarValue> = values.into_iter().map(Into::into).collect();
        self.params = Some(ParamValues::from(values));
        self
    }

    /// Values for `$name` parameters.
    pub fn bind_named<K: Into<String>, V: Into<ScalarValue>>(
        mut self,
        values: impl IntoIterator<Item = (K, V)>,
    ) -> Self {
        let values: HashMap<String, ScalarValue> = values
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect();
        self.params = Some(ParamValues::from(values));
        self
    }

    /// The parameters of a JSON document: an array for `$1`, `$2`, …, an object for `$name`.
    /// Values are strings, numbers, booleans or null; a string is converted to the type it is
    /// compared with, so dates and decimals are written as strings.
    pub fn bind_json(self, params: &serde_json::Value) -> Result<Self> {
        use serde_json::Value;
        let scalar = |v: &Value| {
            Ok(match v {
                Value::Null => ScalarValue::Null,
                Value::Bool(b) => ScalarValue::from(*b),
                Value::String(s) => ScalarValue::from(s.as_str()),
                Value::Number(n) => match (n.as_i64(), n.as_u64(), n.as_f64()) {
                    (Some(i), _, _) => ScalarValue::from(i),
                    (_, Some(u), _) => ScalarValue::from(u),
                    (_, _, Some(f)) => ScalarValue::from(f),
                    _ => return Err(Error::Sql(format!("parameter {n} is not a number"))),
                },
                Value::Array(_) | Value::Object(_) => {
                    return Err(Error::Sql(
                        "a parameter is a string, a number, a boolean or null".into(),
                    ));
                }
            })
        };
        match params {
            Value::Null => Ok(self),
            Value::Array(a) => Ok(self.bind(a.iter().map(scalar).collect::<Result<Vec<_>>>()?)),
            Value::Object(o) => Ok(self.bind_named(
                o.iter()
                    .map(|(k, v)| Ok((k.trim_start_matches('$'), scalar(v)?)))
                    .collect::<Result<Vec<_>>>()?,
            )),
            _ => Err(Error::Sql(
                "params is an array (for $1, $2, …) or an object (for $name)".into(),
            )),
        }
    }
}

impl From<&str> for Statement {
    fn from(sql: &str) -> Self {
        Self::new(sql)
    }
}

impl From<String> for Statement {
    fn from(sql: String) -> Self {
        Self::new(sql)
    }
}

impl From<&String> for Statement {
    fn from(sql: &String) -> Self {
        Self::new(sql)
    }
}

/// Every parameter of a statement (`$1`, `$name`) has a value and every value a parameter: a value
/// nobody reads is a mistake, such as a misspelt name.
fn check_parameters(names: &HashSet<String>, values: Option<&ParamValues>) -> Result<()> {
    let given: HashSet<String> = match values {
        None => HashSet::new(),
        Some(ParamValues::List(l)) => (1..=l.len()).map(|i| format!("${i}")).collect(),
        Some(ParamValues::Map(m)) => m.keys().map(|k| format!("${k}")).collect(),
    };
    if let Some(p) = names.difference(&given).min() {
        return Err(Error::Sql(format!("parameter {p} has no value")));
    }
    if let Some(p) = given.difference(names).min() {
        return Err(Error::Sql(format!(
            "there is a value for {p}, but the statement has no such parameter"
        )));
    }
    Ok(())
}

/// The SQL name of a table, quoted where it has to be: `shop.orders`, `"a.b".t`,
/// `shop."Order Lines"`. The result names exactly this table wherever a table name goes.
///
/// ```
/// use berglens::session::table_name;
///
/// assert_eq!(table_name(&["shop"], "orders").unwrap(), "shop.orders");
/// assert_eq!(table_name(&["a", "b"], "T").unwrap(), r#""a.b"."T""#);
/// ```
///
/// Fails for a table SQL cannot name: levels of a namespace are separated by `.`, so a level
/// that contains one is ambiguous, and `t@x` reads the ref `x` of `t` when both exist.
pub fn table_name<S: AsRef<str>>(namespace: &[S], name: &str) -> Result<String> {
    let bad = |why: &str| Err(Error::Sql(format!("table {name:?} has no SQL name: {why}")));
    if name.is_empty() {
        return bad("the name is empty");
    }
    if name.contains("@snapshot-id=") {
        return bad("@snapshot-id= in a name selects a snapshot");
    }
    let levels: Vec<&str> = namespace.iter().map(AsRef::as_ref).collect();
    if levels.is_empty() || levels.iter().any(|l| l.is_empty()) {
        return bad("the namespace is empty");
    }
    if levels.iter().any(|l| l.contains('.')) {
        return bad("a namespace level contains a dot");
    }
    let namespace = levels.join(".");
    // `FROM values.t` starts a VALUES list: a keyword in front is quoted.
    let keyword = ALL_KEYWORDS.contains(&namespace.to_ascii_uppercase().as_str());
    let namespace = if keyword {
        format!("\"{namespace}\"").into()
    } else {
        quote_identifier(&namespace)
    };
    Ok(format!("{namespace}.{}", quote_identifier(name)))
}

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
    /// The name to write in SQL (see [`table_name`]); `None` if SQL cannot name the table.
    pub sql: Option<String>,
    /// Whether the catalog restricts it for this caller; `None` if it could not be loaded.
    pub restricted: Option<bool>,
}

/// A catalog connection plus identity and budget. Cheap to clone; clones share one cache.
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
        crate::storage::file_io(crate::storage::Access {
            base: t.properties.clone(),
            credentials: t.storage_credentials.clone(),
            locked_down: t.locked_down(),
            allow_local: crate::config::is_loopback(self.catalog.base()),
            http: self.http.clone(),
            ..Default::default()
        })
        .0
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
            Cache::new(cfg.catalog.cache),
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

    /// Run one read statement: SQL text, or a [`Statement`] with bound parameters.
    pub async fn query(
        &self,
        credential: CatalogCredential,
        corr: Correlation,
        statement: impl Into<Statement>,
    ) -> Result<QueryOutput> {
        let statement = statement.into();
        let started = Instant::now();
        let deadline = started + self.budget.timeout;
        let timeout = self.budget.timeout;
        let out = match tokio::time::timeout(
            timeout,
            self.run(credential, corr, &statement, started, deadline),
        )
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
        Statement { sql, params }: &Statement,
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
        let names = df
            .logical_plan()
            .get_parameter_names()
            .map_err(|e| self.map_err(e))?;
        check_parameters(&names, params.as_ref())?;
        let df = match params {
            Some(p) => df
                .with_param_values(p.clone())
                .map_err(|e| Error::Sql(e.strip_backtrace()))?,
            None => df,
        };
        let (state, logical) = df.into_parts();
        let (mut plan, mut collected) = self.collect(&state, &logical).await;
        let mut before = Vec::new();
        if self.budget.spill > 0
            && state.config().target_partitions() > 1
            && matches!(collected, Err(Error::Budget(BudgetExceeded::Memory(_))))
        {
            before = plan.take().map(|p| table_reads(&p)).unwrap_or_default();
            if crate::budget::worth_another_run(&state).await {
                (plan, collected) = self
                    .collect(&crate::budget::one_partition(&state), &logical)
                    .await;
            }
        }
        let (batches, rows, truncated) = collected?;
        let plan = plan.ok_or_else(|| Error::Engine("a result without a plan".to_string()))?;
        let mut tables = table_reads(&plan);
        // What the first run read was read.
        for b in before {
            if let Some(t) = tables.iter_mut().find(|t| t.same_read(&b)) {
                t.bytes += b.bytes;
            }
        }
        let provenance = Provenance {
            request_id: corr.request_id.clone(),
            trace_id: corr.trace_id().to_string(),
            identity,
            subject,
            tables,
            rows,
            truncated,
            row_limit: self.budget.rows,
            elapsed_ms: started.elapsed().as_millis() as u64,
        };
        Ok(QueryOutput {
            schema: plan.schema(),
            batches,
            provenance,
        })
    }

    /// Plan and run `logical`: the plan, for what it read, and the rows up to the limit.
    async fn collect(
        &self,
        state: &datafusion::execution::SessionState,
        logical: &datafusion::logical_expr::LogicalPlan,
    ) -> (
        Option<Arc<dyn ExecutionPlan>>,
        Result<(Vec<RecordBatch>, u64, bool)>,
    ) {
        let plan = match state.create_physical_plan(logical).await {
            Ok(p) => p,
            Err(e) => return (None, Err(self.map_err(e))),
        };
        let rows = async {
            let mut stream = execute_stream(plan.clone(), state.task_ctx())?;
            // The collected rows count against the memory limit like the query's own buffers.
            let held = MemoryConsumer::new("result").register(&state.runtime_env().memory_pool);
            let mut size = Held::default();
            let mut rows = 0u64;
            let mut batches = Vec::new();
            while let Some(b) = stream.next().await {
                let b = b?;
                let left = self.budget.rows - rows;
                if (b.num_rows() as u64) > left {
                    batches.push(b.slice(0, left as usize));
                    return Ok((batches, self.budget.rows, true));
                }
                held.try_grow(size.add(&b))?;
                rows += b.num_rows() as u64;
                batches.push(b);
            }
            Ok((batches, rows, false))
        }
        .await
        .map_err(|e| self.map_err(e));
        (Some(plan), rows)
    }

    fn map_err(&self, e: datafusion::error::DataFusionError) -> Error {
        if matches!(
            e.find_root(),
            datafusion::error::DataFusionError::ResourcesExhausted(_)
        ) {
            let text = e.strip_backtrace();
            tracing::debug!("{text}");
            return Error::Budget(if out_of_memory(&e) {
                BudgetExceeded::Memory(self.budget.memory)
            } else {
                BudgetExceeded::Spill(self.budget.spill)
            });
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
        if let Ok(nss) = session.list_namespaces().await
            && let Ok(lists) = list_tables(session, &nss[..nss.len().min(50)]).await
        {
            candidates.extend(
                lists
                    .into_iter()
                    .flatten()
                    .map(|t| format!("{}.{}", t.namespace.join("."), t.name)),
            );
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
        let listing = if lists_tables(sql) {
            Listing::read(&session, self.scope.as_deref()).await?
        } else {
            Listing::None
        };
        let state = self.state(session, listing, None)?;
        Ok(SessionContext::new_with_state(state))
    }

    /// The governed session state every query path shares: only the berglens catalog, restricted
    /// scans, no object stores, a memory pool, and — for paths that do not run their own budget
    /// loop — a root operator enforcing the deadline and row cap.
    fn state(
        &self,
        session: Arc<CatalogSession>,
        listing: Listing,
        budget: Option<crate::budget::BudgetPlanner>,
    ) -> Result<datafusion::execution::SessionState> {
        let config = SessionConfig::new();
        let memory = self.budget.memory as usize;
        let reserve = merge_reserve(memory, config.target_partitions());
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(QueryPool::new(memory, reserve)))
            .with_object_store_registry(Arc::new(crate::budget::NoObjectStores))
            .with_disk_manager_builder(
                DiskManagerBuilder::default()
                    .with_mode(match self.budget.spill {
                        0 => DiskManagerMode::Disabled,
                        _ => DiskManagerMode::OsTmpDirectory,
                    })
                    .with_max_temp_directory_size(self.budget.spill),
            )
            .build_arc()
            .map_err(|e| Error::Engine(e.to_string()))?;
        let config = config
            .with_sort_spill_reservation_bytes(reserve)
            .with_information_schema(true)
            .with_create_default_catalog_and_schema(false)
            .with_default_catalog_and_schema(CATALOG_NAME, "default");
        let mut builder = SessionStateBuilder::new()
            .with_config(config)
            .with_runtime_env(runtime)
            .with_default_features();
        if let Some(planner) = budget {
            builder = builder.with_query_planner(Arc::new(planner));
        }
        let state = builder.build();
        let read = Arc::new(ReadContext {
            session: session.clone(),
            http: self.http.clone(),
            salt: new_salt(),
            allow_local_files: crate::config::is_loopback(self.catalog.base()),
        });
        state.catalog_list().register_catalog(
            CATALOG_NAME.to_string(),
            Arc::new(LensCatalog {
                read,
                listing: Arc::new(listing),
                loaded: Default::default(),
                scope: self.scope.clone(),
            }),
        );
        Ok(state)
    }

    /// A governed session for one call of a protocol that executes plans itself (Flight SQL):
    /// the caller's identity, restrictions, read-only planning by the caller, memory pool, and a
    /// root operator failing past the deadline or row cap, and holding `slot` until its last
    /// stream ends. The catalog is listed only when a metadata call asks for names, and then
    /// with exactly what the caller can see. Call it on a multi-threaded Tokio runtime.
    pub async fn session_state(
        &self,
        credential: CatalogCredential,
        corr: Correlation,
        slot: tokio::sync::OwnedSemaphorePermit,
    ) -> Result<datafusion::execution::SessionState> {
        let deadline = Instant::now() + self.budget.timeout;
        let session = Arc::new(self.catalog.session(credential, corr, deadline).await?);
        self.state(
            session.clone(),
            Listing::OnDemand {
                session,
                scope: self.scope.clone(),
                read: Default::default(),
            },
            Some(crate::budget::BudgetPlanner {
                deadline,
                rows: self.budget.rows,
                spill: self.budget.spill > 0,
                slot: Arc::new(slot),
            }),
        )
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
        let ids = list_tables(&session, &nss).await?.into_iter().flatten();
        let session = &session;
        let out = futures::stream::iter(ids)
            .map(|id| async move {
                let restricted = match session.load_table(&id.namespace, &id.name).await {
                    Ok(t) => Some(!t.restrictions.is_empty()),
                    Err(Error::Restriction { .. }) => Some(true),
                    Err(_) => None,
                };
                TableEntry {
                    sql: table_name(&id.namespace, &id.name).ok(),
                    namespace: id.namespace,
                    name: id.name,
                    restricted,
                }
            })
            .buffered(CONCURRENT_REQUESTS)
            .collect()
            .await;
        Ok(out)
    }
}

/// The tables of each namespace. A namespace the caller may not list, or that is gone by now, has
/// none: one closed door does not hide the rest of the catalog.
async fn list_tables(
    s: &CatalogSession,
    namespaces: &[Vec<String>],
) -> Result<Vec<Vec<crate::catalog::wire::TableIdentifierWire>>> {
    futures::stream::iter(namespaces.to_vec())
        .map(|ns| async move {
            match s.list_tables(&ns).await {
                Err(Error::Forbidden(_) | Error::NamespaceNotFound(_)) => Ok(vec![]),
                other => other,
            }
        })
        .buffered(CONCURRENT_REQUESTS)
        .try_collect()
        .await
}

/// Whether a statement asks what tables there are; only then is the catalog listed.
fn lists_tables(sql: &str) -> bool {
    use datafusion::sql::sqlparser::{
        dialect::GenericDialect,
        tokenizer::{Token, Tokenizer},
    };
    if sql.to_ascii_lowercase().contains("information_schema") {
        return true;
    }
    // Comments are whitespace to the tokenizer.
    let tokens = Tokenizer::new(&GenericDialect {}, sql).tokenize();
    tokens.is_ok_and(|t| {
        t.iter()
            .find(|t| !matches!(t, Token::Whitespace(_)))
            .is_some_and(|t| matches!(t, Token::Word(w) if w.value.eq_ignore_ascii_case("show")))
    })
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

/// Table names by namespace, as the lens may show them.
type Names = HashMap<String, Vec<String>>;

/// What a session knows about the catalog's table names.
#[derive(Debug)]
enum Listing {
    /// Nothing: the statement does not ask.
    None,
    Read(Names),
    /// Read when a protocol's metadata call first asks. DataFusion's listing methods are not
    /// async, so the calling worker thread waits for the catalog.
    OnDemand {
        session: Arc<CatalogSession>,
        scope: Option<Arc<Vec<String>>>,
        read: OnceLock<Names>,
    },
}

impl Listing {
    async fn read(session: &CatalogSession, scope: Option<&Vec<String>>) -> Result<Self> {
        Self::names(session, scope).await.map(Self::Read)
    }

    async fn names(session: &CatalogSession, scope: Option<&Vec<String>>) -> Result<Names> {
        let scope = scope.map(Vec::as_slice);
        let namespaces = session.list_namespaces().await?;
        let tables = list_tables(session, &namespaces).await?;
        Ok(namespaces
            .into_iter()
            .zip(tables)
            .map(|(ns, tables)| {
                let mut names: Vec<String> = tables.into_iter().map(|t| t.name).collect();
                names.retain(|t| allows(scope, &ns, t));
                (ns.join("."), names)
            })
            .filter(|(_, names)| scope.is_none() || !names.is_empty())
            .collect())
    }

    fn get(&self) -> Option<&Names> {
        match self {
            Self::None => None,
            Self::Read(names) => Some(names),
            Self::OnDemand {
                session,
                scope,
                read,
            } => Some(read.get_or_init(|| {
                let names = Self::names(session, scope.as_deref());
                tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(names))
                    .unwrap_or_else(|e| {
                        tracing::error!(error = %e, "cannot list the catalog");
                        Names::new()
                    })
            })),
        }
    }
}

/// Tables loaded in this request, keyed by (namespace, name).
type Loaded = Arc<Mutex<HashMap<(String, String), Arc<dyn TableProvider>>>>;

/// The catalog as DataFusion sees it for one request.
#[derive(Debug)]
struct LensCatalog {
    read: Arc<ReadContext>,
    listing: Arc<Listing>,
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
            .get()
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
            listing: self.listing.clone(),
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
    listing: Arc<Listing>,
    loaded: Loaded,
    scope: Option<Arc<Vec<String>>>,
}

impl LensSchema {
    fn names(&self) -> Option<&Vec<String>> {
        self.listing.get()?.get(&self.key)
    }
}

#[async_trait]
impl SchemaProvider for LensSchema {
    fn table_names(&self) -> Vec<String> {
        self.names().cloned().unwrap_or_default()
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

    /// Every Iceberg table is a base table: `information_schema.tables` need not load each one.
    async fn table_type(&self, name: &str) -> datafusion::error::Result<Option<TableType>> {
        Ok(self.table_exist(name).then_some(TableType::Base))
    }

    fn table_exist(&self, name: &str) -> bool {
        self.names().is_some_and(|t| t.iter().any(|n| n == name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_quoted_only_where_needed_and_refused_when_ambiguous() {
        for (ns, name, sql) in [
            (&["shop"][..], "orders", "shop.orders"),
            (&["a", "b"], "t", "\"a.b\".t"),
            (&["shop"], "Orders", "shop.\"Orders\""),
            (&["shop"], "x@y", "shop.\"x@y\""),
            (&["shop"], "say \"hi\"", "shop.\"say \"\"hi\"\"\""),
            (&["shop"], "select", "shop.select"),
            (&["values"], "where", "\"values\".where"),
        ] {
            assert_eq!(table_name(ns, name).unwrap(), sql);
            let query = format!("SELECT * FROM {sql} AS x WHERE true");
            let parsed = sqlparser::parser::Parser::parse_sql(
                &sqlparser::dialect::GenericDialect {},
                &query,
            );
            assert_eq!(parsed.unwrap()[0].to_string(), query);
        }
        assert!(table_name(&["a.b"], "t").is_err());
        assert!(table_name(&["shop"], "").is_err());
        assert!(table_name::<&str>(&[], "t").is_err());
        assert!(table_name(&["shop"], "t@snapshot-id=1").is_err());
    }

    #[test]
    fn suggestions_by_edit_distance() {
        assert_eq!(edit_distance("sales.ordrs", "sales.orders"), 1);
        assert_eq!(
            missing_table("Error during planning: table 'iceberg.sales.ordrs' not found"),
            Some("iceberg.sales.ordrs".into())
        );
    }
}
