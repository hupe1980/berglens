//! A thin Iceberg REST client for the read path.
//!
//! berglens does not use `iceberg-catalog-rest`: it discards `read-restrictions` and has no
//! server-side planning client. A [`CatalogSession`] carries one caller's credential and
//! correlation and is dropped with the request: every table is loaded again for every statement,
//! with the restrictions and storage credentials the catalog returns at that moment. What is
//! remembered between requests, and why that is safe, is described in [`crate::cache`].

pub mod wire;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::{StreamExt, TryStreamExt};
use iceberg::scan::{FileScanTask, FileScanTaskDeleteFile};
use iceberg::spec::{
    DataContentType, DataFileFormat, Literal, NameMapping, PartitionSpec, PartitionSpecRef,
    SchemaRef, Struct, TableMetadata, TableProperties, Transform, UnboundPartitionField,
};
use reqwest::{Method, StatusCode};
use serde::de::DeserializeOwned;

use crate::cache::{Cache, Principal};
use crate::error::{BudgetExceeded, Error, Result};
use crate::identity::CatalogCredential;
use crate::restrict::ReadRestrictions;
use crate::secret::display_location;
use crate::trace::Correlation;
use wire::*;

/// Largest response body accepted from the catalog.
const MAX_BODY: usize = 64 * 1024 * 1024;
/// Most pages followed in one listing.
const MAX_PAGES: usize = 1_000;
/// Entries asked for per page; a catalog may send fewer.
const PAGE_SIZE: usize = 1_000;
/// Most plan tasks expanded for one scan.
const MAX_PLAN_TASKS: usize = 10_000;
/// Requests one statement has in flight at once.
pub(crate) const CONCURRENT_REQUESTS: usize = 8;

/// A catalog endpoint; cheap to share.
#[derive(Debug, Clone)]
pub struct Catalog {
    http: reqwest::Client,
    base: url::Url,
    warehouse: Option<String>,
    cache: Cache,
}

/// What `/v1/config` said.
#[derive(Debug, Default)]
pub struct CatalogConfig {
    /// Path prefix, exactly as sent.
    prefix: String,
    /// Separator between namespace levels in a path, already URL-encoded.
    separator: String,
    /// Defaults with the overrides applied.
    properties: HashMap<String, String>,
    /// Advertised endpoints.
    endpoints: Option<Vec<String>>,
}

impl Catalog {
    /// A catalog at `base` (the URL before `/v1/`).
    pub fn new(base: url::Url, warehouse: Option<String>, cache: Cache) -> Result<Self> {
        let http = reqwest::Client::builder()
            .user_agent(concat!("berglens/", env!("CARGO_PKG_VERSION")))
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .build()
            .map_err(|e| Error::Config(format!("HTTP client: {e}")))?;
        Ok(Self {
            http,
            base,
            warehouse,
            cache,
        })
    }

    /// The base URL.
    pub fn base(&self) -> &url::Url {
        &self.base
    }

    /// Open a session for one request. The catalog's configuration is read with the caller's
    /// credential, or reused from this credential's requests of the last minute.
    pub async fn session(
        self: &Arc<Self>,
        credential: CatalogCredential,
        correlation: Correlation,
        deadline: Instant,
    ) -> Result<CatalogSession> {
        let mut s = CatalogSession {
            catalog: self.clone(),
            principal: Principal::of(&credential),
            credential,
            correlation,
            deadline,
            config: Default::default(),
        };
        if let Some(c) = self.cache.config(&s.principal).await {
            s.config = c;
            return Ok(s);
        }
        let mut path = "v1/config".to_string();
        if let Some(w) = &self.warehouse {
            path.push_str("?warehouse=");
            path.push_str(&urlencode(w));
        }
        let cfg: ConfigResponse = s
            .call(Method::GET, &path, None::<&()>, "catalog configuration")
            .await?;
        let mut properties = cfg.defaults;
        properties.extend(cfg.overrides);
        s.config = Arc::new(CatalogConfig {
            prefix: properties
                .get("prefix")
                .map(|p| p.trim_matches('/').to_string())
                .unwrap_or_default(),
            separator: properties
                .get("namespace-separator")
                .cloned()
                .unwrap_or_else(|| "%1F".into()),
            endpoints: cfg.endpoints,
            properties,
        });
        self.cache.put_config(s.principal, s.config.clone()).await;
        Ok(s)
    }
}

/// How a table must be planned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Planning {
    /// berglens reads the manifests itself.
    Client,
    /// The catalog plans; berglens reads only the files it returns.
    Server,
}

/// A table loaded for one request.
#[derive(Debug, Clone)]
pub struct LoadedTable {
    /// Namespace levels.
    pub namespace: Vec<String>,
    /// Table name.
    pub name: String,
    /// Metadata.
    pub metadata: Arc<TableMetadata>,
    /// Metadata file location.
    pub metadata_location: Option<String>,
    /// FileIO properties: catalog defaults, table config, catalog overrides.
    pub properties: HashMap<String, String>,
    /// Vended credentials.
    pub storage_credentials: Vec<StorageCredential>,
    /// The caller's restrictions, validated.
    pub restrictions: ReadRestrictions,
    /// Planning mode.
    pub planning: Planning,
}

impl LoadedTable {
    /// `ns.name` for display.
    pub fn display_name(&self) -> String {
        format!("{}.{}", self.namespace.join("."), self.name)
    }

    /// The table's UUID. Format v1 may leave it out, and the metadata parser then fills in zeros,
    /// which would make every such table the same one.
    pub fn uuid(&self) -> Option<String> {
        let id = self.metadata.uuid();
        (!id.is_nil()).then(|| id.to_string())
    }

    /// Whether reading must not touch anything but what the catalog hands out.
    pub fn locked_down(&self) -> bool {
        self.planning == Planning::Server || !self.restrictions.is_empty()
    }

    /// The schema snapshot `s` is read with: its own, or the current one on a restricted table. The
    /// catalog wrote its restrictions for the current columns; one dropped since may be a secret it
    /// no longer names.
    pub(crate) fn schema_at(&self, s: &iceberg::spec::Snapshot) -> iceberg::Result<SchemaRef> {
        if self.restrictions.is_empty() {
            s.schema(&self.metadata)
        } else {
            Ok(self.metadata.current_schema().clone())
        }
    }
}

/// What a server is asked to plan.
#[derive(Debug)]
pub struct ScanRequest<'a> {
    /// The schema the query was planned with; tasks are projected by its field ids.
    pub schema: &'a SchemaRef,
    /// Top-level columns to read.
    pub columns: &'a [String],
    /// Snapshot to read.
    pub snapshot_id: i64,
    /// `schema` is the snapshot's own (a tag or snapshot id) rather than the table's current one.
    pub use_snapshot_schema: bool,
    /// The user's filter, for pruning. Only for an unrestricted table: a filter over masked
    /// columns or hidden rows would tell its author something about them.
    pub filter: Option<serde_json::Value>,
}

/// Files to read for one scan, with the credentials that cover them.
#[derive(Debug)]
pub struct PlannedScan {
    /// Tasks for `ArrowReader`.
    pub tasks: Vec<FileScanTask>,
    /// Credentials returned with the plan.
    pub storage_credentials: Vec<StorageCredential>,
    /// Original data-file location → pre-signed URL to fetch it from.
    pub aliases: HashMap<String, String>,
}

/// One caller's view of the catalog for one request.
pub struct CatalogSession {
    catalog: Arc<Catalog>,
    credential: CatalogCredential,
    correlation: Correlation,
    deadline: Instant,
    principal: Principal,
    config: Arc<CatalogConfig>,
}

impl std::fmt::Debug for CatalogSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogSession")
            .field("base", &self.catalog.base.as_str())
            .field("prefix", &self.config.prefix)
            .field("mode", &self.credential.mode)
            .finish_non_exhaustive()
    }
}

impl CatalogSession {
    /// The credential in use.
    pub fn credential(&self) -> &CatalogCredential {
        &self.credential
    }

    /// The correlation of this request.
    pub fn correlation(&self) -> &Correlation {
        &self.correlation
    }

    /// Metadata files and footers this caller has read before.
    pub fn files(&self) -> crate::cache::FileCache {
        self.catalog.cache.files(self.principal)
    }

    /// The request deadline.
    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    /// Whether the catalog advertises an endpoint (`true` when it lists none).
    pub fn supports(&self, method: &str, path_suffix: &str) -> bool {
        match &self.config.endpoints {
            None => true,
            Some(list) => list
                .iter()
                .any(|e| e.starts_with(method) && e.ends_with(path_suffix)),
        }
    }

    fn root(&self) -> String {
        match self.config.prefix.as_str() {
            "" => "v1".into(),
            p => format!("v1/{p}"),
        }
    }

    fn ns_path(&self, ns: &[String]) -> String {
        let levels: Vec<String> = ns.iter().map(|l| urlencode(l)).collect();
        levels.join(&self.config.separator)
    }

    fn table_path(&self, ns: &[String], name: &str) -> String {
        format!(
            "{}/namespaces/{}/tables/{}",
            self.root(),
            self.ns_path(ns),
            urlencode(name)
        )
    }

    /// Every namespace, all levels, in listing order.
    pub async fn list_namespaces(&self) -> Result<Vec<Vec<String>>> {
        let mut out = Vec::new();
        let mut known = std::collections::HashSet::new();
        let mut queue: Vec<Option<Vec<String>>> = vec![None];
        while let Some(parent) = queue.pop() {
            let base = match &parent {
                None => format!("{}/namespaces", self.root()),
                Some(p) => format!("{}/namespaces?parent={}", self.root(), self.ns_path(p)),
            };
            let pages: Vec<ListNamespacesResponse> = self.paged(&base, "namespaces").await?;
            for page in pages {
                for ns in page.namespaces {
                    // A server that ignores `parent` returns the top level again; do not loop.
                    if parent
                        .as_ref()
                        .is_some_and(|p| !ns.starts_with(p) || ns.len() <= p.len())
                    {
                        continue;
                    }
                    if !known.insert(ns.clone()) {
                        continue;
                    }
                    out.push(ns.clone());
                    queue.push(Some(ns));
                }
            }
        }
        Ok(out)
    }

    /// Tables in a namespace.
    pub async fn list_tables(&self, ns: &[String]) -> Result<Vec<TableIdentifierWire>> {
        let base = format!("{}/namespaces/{}/tables", self.root(), self.ns_path(ns));
        let pages: Vec<ListTablesResponse> = self.paged(&base, &ns.join(".")).await?;
        Ok(pages.into_iter().flat_map(|p| p.identifiers).collect())
    }

    async fn paged<T: DeserializeOwned + HasNextPage>(
        &self,
        base: &str,
        what: &str,
    ) -> Result<Vec<T>> {
        let mut out = Vec::new();
        // An empty token asks for pages; without one a catalog has to send the whole list at once,
        // and may refuse a long one.
        let mut token = String::new();
        let mut seen = std::collections::HashSet::new();
        let sep = if base.contains('?') { '&' } else { '?' };
        for _ in 0..MAX_PAGES {
            let path = format!(
                "{base}{sep}pageToken={}&pageSize={PAGE_SIZE}",
                urlencode(&token)
            );
            let page: T = self.call(Method::GET, &path, None::<&()>, what).await?;
            let next = page.next_page_token().filter(|t| !t.is_empty());
            out.push(page);
            match next {
                None => return Ok(out),
                Some(t) if !seen.insert(t.clone()) => {
                    return Err(Error::Upstream(format!(
                        "the catalog returned the same page token twice while listing {what}"
                    )));
                }
                Some(t) => token = t,
            }
        }
        Err(Error::Upstream(format!(
            "listing {what} exceeded {MAX_PAGES} pages"
        )))
    }

    /// Load a table, keeping and validating its read restrictions.
    pub async fn load_table(&self, ns: &[String], name: &str) -> Result<LoadedTable> {
        let display = format!("{}.{name}", ns.join("."));
        let path = self.table_path(ns, name);
        let body = self
            .fetch(
                Method::GET,
                &path,
                None::<&()>,
                &display,
                Some("vended-credentials"),
            )
            .await?;
        let res: LoadTableResult = parse(&body, &display)?;
        let metadata = self
            .catalog
            .cache
            .metadata(&path, res.metadata.get())
            .await
            .map_err(|e| unreadable(&display, e))?;
        let schema = metadata.current_schema().clone();
        let restrictions = match &res.read_restrictions {
            None => ReadRestrictions::default(),
            Some(raw) => {
                ReadRestrictions::parse(raw, &schema).map_err(|reason| Error::Restriction {
                    table: display.clone(),
                    reason,
                })?
            }
        };
        let planning = match res.config.get("scan-planning-mode").map(String::as_str) {
            None | Some("client") => Planning::Client,
            Some("server") => Planning::Server,
            Some(other) => {
                return Err(Error::Restriction {
                    table: display,
                    reason: format!("unknown scan-planning-mode {other:?}"),
                });
            }
        };
        let mut properties = self.config.properties.clone();
        properties.extend(res.config);
        properties.remove("token");
        Ok(LoadedTable {
            namespace: ns.to_vec(),
            name: name.to_string(),
            metadata,
            metadata_location: res.metadata_location,
            properties,
            storage_credentials: res.storage_credentials,
            restrictions,
            planning,
        })
    }

    /// Plan a scan on the server and expand every plan task, within the request deadline.
    pub async fn plan_scan(
        &self,
        table: &LoadedTable,
        request: ScanRequest<'_>,
    ) -> Result<PlannedScan> {
        let name = table.display_name();
        if !self.supports("POST", "/plan") {
            return Err(Error::Restriction {
                table: name,
                reason: "the table requires server-side planning but the catalog does not advertise the plan endpoint".into(),
            });
        }
        let tpath = self.table_path(&table.namespace, &table.name);
        let req = PlanTableScanRequest {
            snapshot_id: request.snapshot_id,
            select: request.columns,
            filter: request.filter.as_ref(),
            case_sensitive: true,
            use_snapshot_schema: request.use_snapshot_schema,
        };
        let mut result: PlanResult = self
            .call(Method::POST, &format!("{tpath}/plan"), Some(&req), &name)
            .await?;
        let mut delay = Duration::from_millis(50);
        while result.status == PlanStatus::Submitted {
            let id = result
                .plan_id
                .clone()
                .ok_or_else(|| Error::Upstream("submitted plan without plan-id".into()))?;
            if Instant::now() + delay >= self.deadline {
                let _ = self
                    .call::<serde_json::Value, ()>(
                        Method::DELETE,
                        &format!("{tpath}/plan/{}", urlencode(&id)),
                        None,
                        &name,
                    )
                    .await;
                return Err(Error::Budget(BudgetExceeded::Time(Duration::ZERO)));
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(2));
            result = self
                .call(
                    Method::GET,
                    &format!("{tpath}/plan/{}", urlencode(&id)),
                    None::<&()>,
                    &name,
                )
                .await?;
        }
        match result.status {
            PlanStatus::Completed => {}
            PlanStatus::Failed => {
                return Err(Error::Upstream(format!(
                    "the catalog failed to plan {name}: {}",
                    plan_error(&result)
                )));
            }
            PlanStatus::Cancelled => {
                return Err(Error::Upstream(format!(
                    "the catalog cancelled the plan for {name}"
                )));
            }
            PlanStatus::Submitted => unreachable!(),
        }
        let converter = TaskConverter {
            metadata: &table.metadata,
            schema: request.schema,
            field_ids: project_ids(request.schema, request.columns)?,
            name_mapping: name_mapping(&table.metadata)?,
        };
        let mut aliases = HashMap::new();
        let mut tasks = converter.convert(&result.tasks, &mut aliases)?;
        let mut pending: Vec<String> = result.tasks.plan_tasks;
        let mut expanded = 0usize;
        let (tasks_path, what) = (&format!("{tpath}/tasks"), &name);
        while !pending.is_empty() {
            expanded += pending.len();
            if expanded > MAX_PLAN_TASKS {
                return Err(Error::Upstream(format!(
                    "the plan for {name} has more than {MAX_PLAN_TASKS} plan tasks"
                )));
            }
            let round: Vec<ScanTasks> = futures::stream::iter(std::mem::take(&mut pending))
                .map(|plan_task| async move {
                    let req = FetchScanTasksRequest { plan_task };
                    self.call(Method::POST, tasks_path, Some(&req), what).await
                })
                .buffered(CONCURRENT_REQUESTS)
                .try_collect()
                .await?;
            for more in round {
                tasks.extend(converter.convert(&more, &mut aliases)?);
                pending.extend(more.plan_tasks);
            }
        }
        Ok(PlannedScan {
            tasks,
            storage_credentials: result.storage_credentials,
            aliases,
        })
    }

    async fn call<T: DeserializeOwned, B: serde::Serialize>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
        what: &str,
    ) -> Result<T> {
        let bytes = self.fetch(method, path, body, what, None).await?;
        parse(if bytes.is_empty() { b"null" } else { &bytes }, what)
    }

    async fn fetch<B: serde::Serialize>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
        what: &str,
        delegation: Option<&str>,
    ) -> Result<Vec<u8>> {
        let url = format!(
            "{}/{path}",
            self.catalog.base.as_str().trim_end_matches('/')
        );
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Error::Budget(BudgetExceeded::Time(Duration::ZERO)));
        }
        let mut req = self
            .catalog
            .http
            .request(method, &url)
            .timeout(remaining)
            .header("X-Request-Id", &self.correlation.request_id)
            .header("traceparent", &self.correlation.traceparent);
        if let Some(t) = &self.credential.token {
            req = req.bearer_auth(t.expose());
        }
        if let Some(d) = delegation {
            req = req.header("X-Iceberg-Access-Delegation", d);
        }
        if let Some(b) = body {
            req = req.json(b);
        }
        let resp = req.send().await.map_err(|e| {
            if e.is_timeout() {
                Error::Budget(BudgetExceeded::Time(Duration::ZERO))
            } else {
                Error::Upstream(format!(
                    "cannot reach the catalog at {}: {}",
                    display_location(&url),
                    without_url(&e)
                ))
            }
        })?;
        let status = resp.status();
        let bytes = read_limited(resp).await?;
        if !status.is_success() {
            let detail = error_message(&bytes);
            return Err(match status {
                StatusCode::UNAUTHORIZED => Error::Unauthorized(format!(
                    "the catalog rejected the credential ({}){detail}",
                    self.credential.mode.as_str()
                )),
                StatusCode::FORBIDDEN => Error::Forbidden(what.to_string()),
                StatusCode::NOT_FOUND if path.contains("/tables/") => Error::TableNotFound {
                    name: what.to_string(),
                    suggestion: String::new(),
                },
                StatusCode::NOT_FOUND if path.contains("/namespaces/") => {
                    Error::NamespaceNotFound(what.to_string())
                }
                _ => Error::Upstream(format!("the catalog answered {status} for {what}{detail}")),
            });
        }
        Ok(bytes)
    }
}

fn parse<'a, T: serde::Deserialize<'a>>(body: &'a [u8], what: &str) -> Result<T> {
    serde_json::from_slice(body).map_err(|e| unreadable(what, e))
}

fn unreadable(what: &str, e: serde_json::Error) -> Error {
    Error::Upstream(format!(
        "the catalog sent an unreadable response for {what}: {e}"
    ))
}

trait HasNextPage {
    fn next_page_token(&self) -> Option<String>;
}
impl HasNextPage for ListNamespacesResponse {
    fn next_page_token(&self) -> Option<String> {
        self.next_page_token.clone()
    }
}
impl HasNextPage for ListTablesResponse {
    fn next_page_token(&self) -> Option<String> {
        self.next_page_token.clone()
    }
}

async fn read_limited(resp: reqwest::Response) -> Result<Vec<u8>> {
    if resp.content_length().is_some_and(|n| n as usize > MAX_BODY) {
        return Err(Error::Upstream(format!(
            "catalog response larger than {} MiB",
            MAX_BODY >> 20
        )));
    }
    let mut out = Vec::new();
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| {
            Error::Upstream(format!("reading the catalog response: {}", without_url(&e)))
        })?;
        if out.len() + chunk.len() > MAX_BODY {
            return Err(Error::Upstream(format!(
                "catalog response larger than {} MiB",
                MAX_BODY >> 20
            )));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

/// A reqwest error without the URL it embeds (which may carry a signature).
pub(crate) fn without_url(e: &reqwest::Error) -> String {
    let mut s = e.to_string();
    if let Some(u) = e.url() {
        s = s.replace(u.as_str(), &display_location(u.as_str()));
    }
    s
}

fn error_message(body: &[u8]) -> String {
    let v: serde_json::Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return String::new(),
    };
    v.pointer("/error/message")
        .and_then(|m| m.as_str())
        .map(|m| {
            format!(
                ": {}",
                m.chars()
                    .filter(|c| !c.is_control())
                    .take(300)
                    .collect::<String>()
            )
        })
        .unwrap_or_default()
}

fn plan_error(r: &PlanResult) -> String {
    r.error
        .as_ref()
        .and_then(|e| e.pointer("/message").and_then(|m| m.as_str()))
        .unwrap_or("no detail")
        .chars()
        .filter(|c| !c.is_control())
        .take(300)
        .collect()
}

fn is_url(s: &str) -> bool {
    s.starts_with("https://") || s.starts_with("http://")
}

/// Percent-encode a path segment or query value.
pub fn urlencode(s: &str) -> String {
    url::form_urlencoded::byte_serialize(s.as_bytes())
        .collect::<String>()
        .replace('+', "%20")
}

pub(crate) fn project_ids(schema: &SchemaRef, columns: &[String]) -> Result<Vec<i32>> {
    columns
        .iter()
        .map(|c| {
            schema
                .as_struct()
                .field_by_name(c)
                .map(|f| f.id)
                .ok_or_else(|| Error::Sql(format!("column {c} not in schema")))
        })
        .collect()
}

fn file_format(s: &str, location: &str) -> Result<DataFileFormat> {
    match s.to_ascii_lowercase().as_str() {
        "parquet" => Ok(DataFileFormat::Parquet),
        "puffin" => Ok(DataFileFormat::Puffin),
        "avro" => Ok(DataFileFormat::Avro),
        "orc" => Ok(DataFileFormat::Orc),
        other => Err(Error::Upstream(format!(
            "unknown file format {other:?} for {}",
            display_location(location)
        ))),
    }
}

/// The table's mapping from column names to field ids, for files written without ids.
pub(crate) fn name_mapping(md: &TableMetadata) -> Result<Option<Arc<NameMapping>>> {
    md.properties()
        .get(TableProperties::PROPERTY_DEFAULT_NAME_MAPPING)
        .map(|m| m.parse().map(Arc::new).map_err(Error::from))
        .transpose()
}

/// The part of a file's partition that a scan with `schema` can use: the reader fills identity
/// columns a file does not store from it. A field whose source column `schema` lacks (dropped
/// since, or added later) has nothing to fill and is left out, because the reader rejects it.
pub(crate) fn partition_for(
    schema: &SchemaRef,
    spec: &PartitionSpecRef,
    values: Struct,
) -> Result<(PartitionSpecRef, Struct)> {
    if spec.partition_type(schema).is_ok() {
        return Ok((spec.clone(), values));
    }
    let mut kept = PartitionSpec::builder(schema.clone()).with_spec_id(spec.spec_id());
    let mut kept_values = Vec::new();
    for (f, v) in spec.fields().iter().zip(values) {
        if f.transform == Transform::Identity && schema.field_by_id(f.source_id).is_some() {
            kept = kept.add_unbound_field(UnboundPartitionField {
                source_id: f.source_id,
                field_id: Some(f.field_id),
                // The name plays no part in reading; this one cannot clash with a column's.
                name: format!("\u{0}{}", f.field_id),
                transform: f.transform,
            })?;
            kept_values.push(v);
        }
    }
    Ok((Arc::new(kept.build()?), Struct::from_iter(kept_values)))
}

/// Converts server-planned tasks into the reader's tasks, carrying everything the reader needs
/// to resolve a column: the query's schema and field ids, the file's partition values and the
/// table's name mapping.
struct TaskConverter<'a> {
    metadata: &'a TableMetadata,
    schema: &'a SchemaRef,
    field_ids: Vec<i32>,
    name_mapping: Option<Arc<NameMapping>>,
}

impl TaskConverter<'_> {
    /// The partition spec and values of a data file.
    fn partition(&self, f: &ContentFile) -> Result<(PartitionSpecRef, Struct)> {
        let bad = |why: String| {
            Error::Upstream(format!(
                "the plan's partition of {} is unusable: {why}",
                display_location(&f.file_path)
            ))
        };
        let spec = self
            .metadata
            .partition_spec_by_id(f.spec_id)
            .ok_or_else(|| bad(format!("the table has no partition spec {}", f.spec_id)))?;
        if spec.fields().len() != f.partition.len() {
            return Err(bad(format!(
                "{} values for {} partition fields",
                f.partition.len(),
                spec.fields().len()
            )));
        }
        let values = spec
            .fields()
            .iter()
            .zip(&f.partition)
            .map(|(p, v)| {
                // Only identity values are ever read, and only for columns this scan knows.
                match self.schema.field_by_id(p.source_id) {
                    Some(col) if p.transform == Transform::Identity && !v.is_null() => {
                        Literal::try_from_json(v.clone(), &col.field_type)
                            .map_err(|e| bad(format!("{}: {e}", p.name)))
                    }
                    _ => Ok(None),
                }
            })
            .collect::<Result<Vec<_>>>()?;
        partition_for(self.schema, spec, Struct::from_iter(values))
    }

    /// Position deletes and deletion vectors name the data file they apply to by its *original*
    /// location. When the plan hands out a pre-signed URL instead, the task keeps the original
    /// location (taken from the delete files' `referenced-data-file`) so deletes still match, and
    /// `aliases` maps it to the URL the bytes are fetched from. If the original cannot be known, the
    /// scan fails: reading the file without its deletes would return deleted rows.
    fn convert(
        &self,
        t: &ScanTasks,
        aliases: &mut HashMap<String, String>,
    ) -> Result<Vec<FileScanTask>> {
        let deletes = t
            .delete_files
            .iter()
            .map(|d| {
                let file_type = match d.content.as_str() {
                    "position-deletes" => DataContentType::PositionDeletes,
                    "equality-deletes" => DataContentType::EqualityDeletes,
                    other => {
                        return Err(Error::Upstream(format!(
                            "unknown delete file content {other:?}"
                        )));
                    }
                };
                if file_type == DataContentType::EqualityDeletes
                    && d.equality_ids.as_ref().is_none_or(Vec::is_empty)
                {
                    return Err(Error::Upstream(
                        "the plan lists equality deletes without equality-ids".into(),
                    ));
                }
                Ok(FileScanTaskDeleteFile::builder()
                    .with_record_count(Some(d.record_count))
                    .with_file_path(d.file_path.clone())
                    .with_file_size_in_bytes(d.file_size_in_bytes)
                    .with_file_type(file_type)
                    .with_file_format(file_format(&d.file_format, &d.file_path)?)
                    .with_partition_spec_id(d.spec_id)
                    .with_equality_ids(d.equality_ids.clone())
                    .with_referenced_data_file(d.referenced_data_file.clone())
                    .with_content_offset(d.content_offset)
                    .with_content_size_in_bytes(d.content_size_in_bytes)
                    .build())
            })
            .collect::<Result<Vec<_>>>()?;
        t.file_scan_tasks
        .iter()
        .map(|ft| {
            let df = &ft.data_file;
            if df.content != "data" {
                return Err(Error::Upstream(format!("file scan task over non-data file {}", display_location(&df.file_path))));
            }
            let fmt = file_format(&df.file_format, &df.file_path)?;
            if fmt != DataFileFormat::Parquet {
                return Err(Error::Upstream(format!(
                    "{} is {:?}; berglens reads Parquet data files only",
                    display_location(&df.file_path),
                    fmt
                )));
            }
            let task_deletes = ft
                .delete_file_references
                .iter()
                .map(|i| {
                    deletes.get(*i).cloned().ok_or_else(|| {
                        Error::Upstream(format!("plan references delete file #{i}, which it does not list"))
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let positional: Vec<&FileScanTaskDeleteFile> =
                task_deletes.iter().filter(|d| d.file_type == DataContentType::PositionDeletes).collect();
            let mut path = df.file_path.clone();
            if is_url(&df.file_path) && !positional.is_empty() {
                let originals: std::collections::HashSet<&str> =
                    positional.iter().filter_map(|d| d.referenced_data_file.as_deref()).collect();
                if originals.len() != 1 || positional.iter().any(|d| d.referenced_data_file.is_none()) {
                    return Err(Error::Upstream(format!(
                        "the plan gives {} as a pre-signed URL with position deletes that do not name its original location (referenced-data-file); berglens cannot apply them and will not return deleted rows",
                        display_location(&df.file_path)
                    )));
                }
                let original = originals.into_iter().next().unwrap().to_string();
                aliases.insert(original.clone(), df.file_path.clone());
                path = original;
            }
            let (spec, partition) = self.partition(df)?;
            FileScanTask::builder()
                .with_file_size_in_bytes(df.file_size_in_bytes)
                .with_start(0)
                .with_length(df.file_size_in_bytes)
                .with_record_count(Some(df.record_count))
                .with_first_row_id(df.first_row_id)
                .with_data_file_path(path)
                .with_data_file_format(fmt)
                .with_schema(self.schema.clone())
                .with_project_field_ids(self.field_ids.clone())
                .with_partition(Some(partition))
                .with_partition_spec(Some(spec))
                .with_name_mapping(self.name_mapping.clone())
                .with_deletes(task_deletes)
                .with_case_sensitive(true)
                .build()
                .map_err(Error::from)
        })
        .collect()
    }
}
