//! Iceberg tables as DataFusion tables, with the catalog's restrictions enforced *inside* the
//! scan.
//!
//! [`IcebergScanExec`] is the only place a raw value exists. Each batch is read, the required row
//! filter is evaluated on the original values, the surviving rows have every projection action
//! applied, and only then does the batch leave the operator. Nothing the user writes can run
//! below it:
//!
//! - for a restricted table every user filter is reported `Unsupported`, so it runs above the scan
//!   on masked values — and never on a row the row filter discards (no error oracle); only an
//!   unrestricted table gets its filters converted for pruning ([`crate::pushdown`]);
//! - no statistics are reported, so no optimizer rule answers `count(*)` or `min`/`max` from file
//!   metadata that still counts filtered rows;
//! - a pushed-down `LIMIT` is applied after the row filter;
//! - `EXPLAIN` shows the columns a filter references and the masks, never a literal.
//!
//! Columns are matched to files by field id, never by name or position: names change, and a file
//! that carries no ids is refused on a restricted table unless the table maps its names.
//!
//! Files are planned when the query is, so the scan runs in as many partitions as there is work
//! for; a large file is split between them at row-group boundaries.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::array::{RecordBatch, RecordBatchOptions};
use arrow::compute::filter_record_batch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::{DFSchema, DataFusionError};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr, create_physical_expr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::{ArrowFileReader, ArrowReader, ArrowReaderBuilder};
use iceberg::expr::{Bind, BoundPredicate, Predicate};
use iceberg::io::{FileIO, FileMetadata};
use iceberg::scan::FileScanTask;
use iceberg::spec::{
    DataContentType, PrimitiveType, SchemaRef as IcebergSchemaRef, TableMetadata, Transform, Type,
};
use iceberg::table::Table;
use iceberg::{Runtime, TableIdent};
use parquet::file::metadata::ParquetMetaDataReader;

use crate::catalog::{
    CatalogSession, LoadedTable, PlannedScan, Planning, ScanRequest, name_mapping, partition_for,
    project_ids,
};
use crate::error::{BudgetExceeded, Error};
use crate::pushdown;
use crate::restrict::{RestrictionSummary, predicate};
use crate::storage::{self, Access};

/// The smallest piece a file is split into. Every piece parses the file's footer again, which a
/// full scan does not notice and a lookup does: for a few rows, pieces are as large as Iceberg's usual
/// split.
const MIN_SPLIT_BYTES: u64 = 16 * 1024 * 1024;
const MIN_SPLIT_BYTES_FEW: u64 = 128 * 1024 * 1024;
/// What the reader fetches from the end of a file, expecting to find the footer there.
const FOOTER_HINT: usize = 512 * 1024;

/// Shared by every scan in one statement execution.
pub struct ReadContext {
    /// The caller's catalog session.
    pub session: Arc<CatalogSession>,
    /// HTTP client for pre-signed file URLs.
    pub http: reqwest::Client,
    /// Salt for `sha-256-query-local`, fresh per statement execution.
    pub salt: [u8; 32],
    /// Whether local file locations may be read (catalog on loopback only).
    pub allow_local_files: bool,
}

impl fmt::Debug for ReadContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ReadContext")
    }
}

/// What one scan read, for provenance.
#[derive(Debug, Clone, Default, serde::Serialize, PartialEq, Eq)]
pub struct TableRead {
    /// `ns.table`.
    pub table: String,
    /// The Iceberg UUID of the table the files belong to: a table dropped and created again has
    /// another one, even at the same snapshot id. `None` when the metadata has none (format v1).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table_uuid: Option<String>,
    /// Snapshot read; `None` for a table without snapshots. A string in JSON.
    #[serde(serialize_with = "crate::provenance::id_as_string")]
    pub snapshot_id: Option<i64>,
    /// The branch or tag read, when the query named one (`orders@audit`).
    #[serde(rename = "ref", skip_serializing_if = "Option::is_none")]
    pub reference: Option<String>,
    /// `client` or `server`.
    pub planning: String,
    /// Restrictions applied (never literals).
    pub restrictions: RestrictionSummary,
    /// Data files read.
    pub files: u64,
    /// Bytes fetched from storage for data and delete files; what the footer cache served is not
    /// counted.
    pub bytes: u64,
}

/// The columns filters may be pruned on, by where the pruning happens.
#[derive(Debug, Clone)]
struct Prunable {
    /// Against partition values and column statistics in the manifests.
    files: SchemaRef,
    /// Against the rows and statistics of a data file.
    rows: SchemaRef,
}

impl Prunable {
    /// The reader fills identity-partition values and v3 `initial-default`s in for columns a file
    /// does not store, but its row filter takes them for NULL and would drop rows SQL keeps.
    /// It also compares a literal with the stored type, which is wrong once a column's type has
    /// changed, and reads the bounds of a timestamp stored in another unit wrongly. Nested columns
    /// have no predicate accessor.
    fn new(
        md: &TableMetadata,
        schema: &iceberg::spec::Schema,
        arrow: &arrow::datatypes::Schema,
    ) -> Self {
        let identity: HashSet<i32> = identity_sources(md).collect();
        let field = |f: &arrow::datatypes::FieldRef| {
            schema.as_struct().field_by_name(f.name()).filter(|nf| {
                nf.initial_default.is_none()
                    && md
                        .schemas_iter()
                        .filter_map(|s| s.field_by_id(nf.id))
                        .all(|old| old.field_type == nf.field_type)
            })
        };
        let keep = |ok: &dyn Fn(i32, &PrimitiveType) -> bool| {
            let fields: Vec<_> = arrow
                .fields()
                .iter()
                .filter(|f| {
                    field(f).is_some_and(|nf| match nf.field_type.as_ref() {
                        Type::Primitive(p) => ok(nf.id, p),
                        _ => false,
                    })
                })
                .cloned()
                .collect();
            Arc::new(arrow::datatypes::Schema::new(fields))
        };
        Self {
            files: keep(&|_, _| true),
            rows: keep(&|id, t| {
                use PrimitiveType::*;
                // Page indexes of the other types are an error or a panic in the reader, or hold
                // timestamps of another unit.
                !identity.contains(&id)
                    && matches!(t, Boolean | Int | Long | Float | Double | Date | String)
            }),
        }
    }
}

/// Whether a filter looks for few rows: a key, a list of keys, a prefix. Then most of a file is
/// skipped, and pieces would only parse its footer again. A range may match any share of it.
fn looks_for_few(p: &BoundPredicate) -> bool {
    use iceberg::expr::PredicateOperator::{Eq, In, StartsWith};
    match p {
        BoundPredicate::And(e) => e.inputs().into_iter().any(looks_for_few),
        BoundPredicate::Or(e) => e.inputs().into_iter().all(looks_for_few),
        BoundPredicate::Binary(e) => matches!(e.op(), Eq | StartsWith),
        BoundPredicate::Set(e) => e.op() == In,
        _ => false,
    }
}

/// The conjunction of the filters that convert; the rest are left to run above the scan.
fn convert<'a>(filters: impl IntoIterator<Item = &'a Expr>, on: &SchemaRef) -> Option<Predicate> {
    filters
        .into_iter()
        .filter_map(|f| pushdown::to_predicate(f, on))
        .reduce(|a, b| a.and(b))
}

/// An Iceberg table for one request.
#[derive(Debug)]
pub struct IcebergTableProvider {
    table: Arc<LoadedTable>,
    ctx: Arc<ReadContext>,
    /// What the query is planned with.
    iceberg_schema: iceberg::spec::SchemaRef,
    /// The same schema for DataFusion.
    schema: SchemaRef,
    /// `iceberg_schema` is the snapshot's own rather than the table's current one.
    time_travel: bool,
    prunable: Prunable,
    snapshot: Option<iceberg::spec::SnapshotRef>,
    reference: Option<String>,
}

impl IcebergTableProvider {
    /// The table at its current snapshot, with its current schema.
    pub fn try_new(table: LoadedTable, ctx: Arc<ReadContext>) -> Result<Self, Error> {
        let schema = table.metadata.current_schema().clone();
        let snapshot = table.metadata.current_snapshot().cloned();
        Self::build(table, ctx, schema, snapshot, None)
    }

    /// The table at a branch, tag or snapshot id (`at`).
    ///
    /// A branch is read with the table's current schema, as writers to it see it; a tag or
    /// snapshot id as [`LoadedTable::schema_at`] says. Restrictions apply whatever the snapshot.
    ///
    /// `snapshot-id=<id>` names a snapshot and nothing else; a bare `<id>` is a ref of that name
    /// first, then a snapshot id.
    pub fn at(table: LoadedTable, ctx: Arc<ReadContext>, at: &str) -> Result<Self, Error> {
        let md = &table.metadata;
        let explicit = at.strip_prefix("snapshot-id=");
        let by_ref = match explicit {
            Some(_) => None,
            None => md.snapshot_for_ref(at),
        };
        let by_id = || {
            let id = explicit.unwrap_or(at).parse().ok()?;
            md.snapshot_by_id(id)
        };
        let Some(snap) = by_ref.or_else(by_id).cloned() else {
            let refs = refs(md);
            let mut names: Vec<&str> = refs.keys().map(String::as_str).collect();
            names.sort_unstable();
            return Err(Error::Sql(format!(
                "{} has no branch, tag or snapshot '{at}' (refs: {})",
                table.display_name(),
                if names.is_empty() {
                    "none".into()
                } else {
                    names.join(", ")
                }
            )));
        };
        let own = table.schema_at(&snap).map_err(|e| {
            Error::Upstream(format!("schema of {}@{at}: {e}", table.display_name()))
        })?;
        let current = md.current_schema().clone();
        // Which kind of ref it is matters only when the schemas differ.
        let schema = if own.schema_id() == current.schema_id()
            || by_ref.is_some() && refs(md).get(at).is_some_and(|kind| kind == "branch")
        {
            current
        } else {
            own
        };
        let reference = by_ref.is_some().then(|| at.to_string());
        Self::build(table, ctx, schema, Some(snap), reference)
    }

    fn build(
        table: LoadedTable,
        ctx: Arc<ReadContext>,
        schema: iceberg::spec::SchemaRef,
        snapshot: Option<iceberg::spec::SnapshotRef>,
        reference: Option<String>,
    ) -> Result<Self, Error> {
        let arrow = iceberg::arrow::schema_to_arrow_schema(&schema)
            .map_err(|e| Error::Upstream(format!("schema of {}: {e}", table.display_name())))?;
        Ok(Self {
            time_travel: schema.schema_id() != table.metadata.current_schema_id(),
            prunable: Prunable::new(&table.metadata, &schema, &arrow),
            table: Arc::new(table),
            ctx,
            iceberg_schema: schema,
            schema: Arc::new(arrow),
            snapshot,
            reference,
        })
    }

    fn unrestricted(&self) -> bool {
        self.table.restrictions.is_empty()
    }

    /// The catalog plans by name, in a later call than the load, and does not say which table it
    /// planned. A UUID is never given to a second table: the same one before and after planning
    /// means the files are this table's. Those of another must not be read under its restrictions.
    async fn same_after_planning(&self) -> Result<(), Error> {
        let t = &self.table;
        let Some(uuid) = t.uuid() else {
            return Ok(());
        };
        let now = self.ctx.session.load_table(&t.namespace, &t.name).await?;
        if now.uuid().as_ref() == Some(&uuid) {
            Ok(())
        } else {
            Err(Error::replaced(&t.display_name()))
        }
    }

    /// The files to read, every task carrying the query's schema, field ids and `predicate`.
    async fn plan(
        &self,
        columns: &[String],
        files: Option<Predicate>,
        rows: Option<BoundPredicate>,
    ) -> Result<(Vec<FileScanTask>, FileIO, Arc<AtomicU64>), Error> {
        let t = &self.table;
        let mut access = Access {
            base: t.properties.clone(),
            credentials: t.storage_credentials.clone(),
            locked_down: t.locked_down(),
            allow_local: self.ctx.allow_local_files,
            http: self.ctx.http.clone(),
            ..Default::default()
        };
        let Some(snapshot) = &self.snapshot else {
            let (io, fetched) = storage::file_io(access);
            return Ok((vec![], io, fetched));
        };
        let (tasks, io, fetched) = match t.planning {
            Planning::Server => {
                let request = ScanRequest {
                    schema: &self.iceberg_schema,
                    columns,
                    snapshot_id: snapshot.snapshot_id(),
                    use_snapshot_schema: self.time_travel,
                    filter: files
                        .filter(|_| self.unrestricted())
                        .and_then(|p| pushdown::to_rest(&p)),
                };
                let PlannedScan {
                    tasks,
                    storage_credentials,
                    aliases,
                } = self.ctx.session.plan_scan(t, request).await?;
                self.same_after_planning().await?;
                access.credentials.extend(storage_credentials);
                access.aliases = aliases;
                let (io, fetched) = storage::file_io(access);
                (tasks, io, fetched)
            }
            Planning::Client => {
                access.files = Some(self.ctx.session.files());
                let (io, fetched) = storage::file_io(access);
                let ident = TableIdent::from_strs(
                    t.namespace
                        .iter()
                        .map(String::as_str)
                        .chain([t.name.as_str()]),
                )?;
                let mut b = Table::builder()
                    .metadata(t.metadata.clone())
                    .identifier(ident)
                    .file_io(io.clone())
                    .runtime(Runtime::current())
                    .readonly(true);
                if let Some(l) = &t.metadata_location {
                    b = b.metadata_location(l.clone());
                }
                let table = b.build()?;
                let mut scan = table
                    .scan()
                    .snapshot_id(snapshot.snapshot_id())
                    .select_empty();
                // The planner knows the names of the snapshot's schema only.
                let own = snapshot.schema(&t.metadata)?;
                if let Some(p) =
                    files.filter(|_| own.schema_id() == self.iceberg_schema.schema_id())
                {
                    scan = scan.with_filter(p);
                }
                let tasks = scan.build()?.plan_files().await?.try_collect().await?;
                (tasks, io, fetched)
            }
        };
        let mut field_ids = project_ids(&self.iceberg_schema, columns)?;
        // The reader matches columns by field id only when a batch has to change anyway. Same types
        // in the same places, and it takes them by position: after a rename and a reorder, a mask
        // would land on another column. The file's name is a column no file has, so there is always
        // something to change. `conform` leaves it out.
        if field_ids.len() > 1 {
            field_ids.push(iceberg::metadata_columns::RESERVED_FIELD_ID_FILE);
        }
        let mapping = name_mapping(&t.metadata)?;
        let tasks = tasks
            .into_iter()
            .map(|t: FileScanTask| {
                let (spec, partition) = match (t.partition_spec(), t.partition()) {
                    (Some(s), Some(p)) => {
                        let (s, p) = partition_for(&self.iceberg_schema, s, p.clone())?;
                        (Some(s), Some(p))
                    }
                    _ => (None, None),
                };
                Ok(FileScanTask::builder()
                    .with_file_size_in_bytes(t.file_size_in_bytes())
                    .with_start(t.start())
                    .with_length(t.length())
                    .with_record_count(t.record_count())
                    .with_first_row_id(t.first_row_id())
                    .with_data_sequence_number(t.data_sequence_number())
                    .with_data_file_path(t.data_file_path().to_string())
                    .with_data_file_format(t.data_file_format())
                    .with_schema(self.iceberg_schema.clone())
                    .with_project_field_ids(field_ids.clone())
                    .with_predicate(rows.clone())
                    .with_deletes(t.deletes().to_vec())
                    .with_partition(partition)
                    .with_partition_spec(spec)
                    .with_name_mapping(mapping.clone())
                    .with_case_sensitive(true)
                    .with_key_metadata(t.key_metadata().map(Box::from))
                    .build()?)
            })
            .collect::<Result<_, Error>>()?;
        Ok((tasks, io, fetched))
    }
}

/// The table's refs with their kind (`branch` or `tag`). `TableMetadata` keeps them private; the
/// rare paths that need them can afford the JSON.
fn refs(md: &TableMetadata) -> HashMap<String, String> {
    let json = serde_json::to_value(md).unwrap_or_default();
    json["refs"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(k, v)| (k.clone(), v["type"].as_str().unwrap_or_default().into()))
        .collect()
}

/// Spread the tasks over at most `partitions` groups of similar size, splitting large files. The
/// reader takes the row groups whose midpoint lies in a task's byte range, so the pieces of a file
/// read each of its row groups exactly once.
fn distribute(
    tasks: Vec<FileScanTask>,
    partitions: usize,
    min_piece: u64,
) -> Result<Vec<Vec<FileScanTask>>, Error> {
    let partitions = partitions.max(1) as u64;
    let total: u64 = tasks.iter().map(FileScanTask::length).sum();
    let piece = total.div_ceil(partitions).max(min_piece);
    let mut pieces = Vec::with_capacity(tasks.len());
    for t in tasks {
        let n = t.length().div_ceil(piece).max(1);
        let len = t.length().div_ceil(n);
        for i in 0..n {
            let start = i * len;
            pieces.push(
                FileScanTask::builder()
                    .with_file_size_in_bytes(t.file_size_in_bytes())
                    .with_start(t.start() + start)
                    .with_length(len.min(t.length() - start))
                    .with_first_row_id(t.first_row_id())
                    .with_data_sequence_number(t.data_sequence_number())
                    .with_data_file_path(t.data_file_path().to_string())
                    .with_data_file_format(t.data_file_format())
                    .with_schema(t.schema_ref())
                    .with_project_field_ids(t.project_field_ids().to_vec())
                    .with_predicate(t.predicate().cloned())
                    .with_deletes(t.deletes().to_vec())
                    .with_partition(t.partition().cloned())
                    .with_partition_spec(t.partition_spec().cloned())
                    .with_name_mapping(t.name_mapping().cloned())
                    .with_case_sensitive(t.case_sensitive())
                    .with_key_metadata(t.key_metadata().map(Box::from))
                    .build()?,
            );
        }
    }
    pieces.sort_by_key(|t| std::cmp::Reverse(t.length()));
    let mut groups: Vec<(u64, Vec<FileScanTask>)> = Vec::new();
    for t in pieces {
        if (groups.len() as u64) < partitions {
            groups.push((t.length(), vec![t]));
        } else if let Some(g) = groups.iter_mut().min_by_key(|g| g.0) {
            g.0 += t.length();
            g.1.push(t);
        }
    }
    Ok(groups.into_iter().map(|(_, g)| g).collect())
}

#[async_trait]
impl TableProvider for IcebergTableProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
        // Every filter is evaluated above the scan: for a restricted table this is the
        // guarantee that user expressions only ever see permitted, masked rows. Unrestricted
        // tables get convertible filters as `Inexact` — used for pruning, still evaluated above.
        Ok(filters
            .iter()
            .map(|f| {
                if self.unrestricted() && pushdown::to_predicate(f, &self.prunable.files).is_some()
                {
                    TableProviderFilterPushDown::Inexact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let restrictions = &self.table.restrictions;
        let all: Vec<usize> = (0..self.schema.fields().len()).collect();
        let projection = projection.cloned().unwrap_or(all);
        // Read what the query needs plus what the row filter needs.
        let mut read: Vec<usize> = projection.clone();
        for f in restrictions.row_filter_fields() {
            let c = &f.path[0];
            let i = self.schema.index_of(c).map_err(|_| {
                restriction_err(
                    &self.table,
                    format!("row filter column {c} is not in the table schema"),
                )
            })?;
            if !read.contains(&i) {
                read.push(i);
            }
        }
        if read.is_empty() && !self.schema.fields().is_empty() {
            read.push(0); // counting rows still needs one column to read
        }
        read.sort_unstable();
        let read_schema = Arc::new(self.schema.project(&read)?);
        let output: Vec<usize> = projection
            .iter()
            .map(|p| {
                read.iter()
                    .position(|r| r == p)
                    .expect("projected column is read")
            })
            .collect();
        let out_schema = Arc::new(read_schema.project(&output)?);
        let row_filter = match &restrictions.row_filter {
            None => None,
            Some(f) => {
                let expr = predicate::to_expr(f, &read_schema)
                    .map_err(|r| restriction_err(&self.table, r))?;
                let df = DFSchema::try_from(read_schema.as_ref().clone())?;
                Some(
                    create_physical_expr(&expr, &df, &Default::default()).map_err(|e| {
                        restriction_err(&self.table, format!("row filter cannot be evaluated: {e}"))
                    })?,
                )
            }
        };
        // What files and row groups are skipped on: the user's filters, or — on a restricted
        // table, where those must not run down here — the parts of the catalog's own row filter.
        let policy;
        let filters = if self.unrestricted() {
            filters
        } else {
            policy = restrictions
                .row_filter
                .as_ref()
                .map(|f| predicate::prunable(f, &self.schema))
                .unwrap_or_default();
            &policy
        };
        let rows = convert(filters, &self.prunable.rows)
            .map(|p| p.rewrite_not().bind(self.iceberg_schema.clone(), true))
            .transpose()
            .map_err(|e| ext(e.into()))?;
        let files = convert(filters, &self.prunable.files);
        let pruned = files.is_some() && self.unrestricted();
        let columns: Vec<String> = read_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let deadline = tokio::time::Instant::from_std(self.ctx.session.deadline());
        let few = rows.as_ref().is_some_and(looks_for_few);
        let filtered = rows.is_some();
        let (tasks, io, fetched) =
            tokio::time::timeout_at(deadline, self.plan(&columns, files, rows))
                .await
                .unwrap_or(Err(Error::Budget(BudgetExceeded::Time(
                    std::time::Duration::ZERO,
                ))))
                .map_err(ext)?;
        let read = TableRead {
            table: self.table.display_name(),
            table_uuid: self.table.uuid(),
            snapshot_id: self.snapshot.as_ref().map(|s| s.snapshot_id()),
            reference: self.reference.clone(),
            planning: match self.table.planning {
                Planning::Client => "client".into(),
                Planning::Server => "server".into(),
            },
            restrictions: restrictions.summary(),
            files: tasks.len() as u64,
            bytes: 0,
        };
        // The keys of equality deletes go through the same page index as filters, and may have types
        // it cannot read.
        let select_pages = filtered
            && !tasks
                .iter()
                .flat_map(|t| t.deletes())
                .any(|d| d.file_type == DataContentType::EqualityDeletes);
        let check = FileCheck::new(&self.table, &self.iceberg_schema);
        let groups = distribute(
            tasks,
            state.config().target_partitions(),
            if few {
                MIN_SPLIT_BYTES_FEW
            } else {
                MIN_SPLIT_BYTES
            },
        )
        .map_err(ext)?;
        let reader = ArrowReaderBuilder::new(io.clone(), Runtime::current())
            .with_batch_size(state.config().batch_size())
            // Partitions already read side by side; one more file each hides the open latency.
            .with_data_file_concurrency_limit(if groups.iter().any(|g| g.len() > 1) {
                2
            } else {
                1
            })
            .with_metadata_size_hint(FOOTER_HINT)
            .with_row_selection_enabled(select_pages)
            .build();
        let props = PlanProperties::new(
            EquivalenceProperties::new(out_schema),
            Partitioning::UnknownPartitioning(groups.len().max(1)),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Ok(Arc::new(IcebergScanExec {
            table: self.table.clone(),
            groups,
            reader,
            check: Arc::new(check),
            io,
            salt: self.ctx.salt,
            read_schema,
            output,
            row_filter,
            pruned,
            limit,
            props: Arc::new(props),
            read,
            fetched,
        }))
    }
}

fn restriction_err(t: &LoadedTable, reason: String) -> DataFusionError {
    ext(Error::Restriction {
        table: t.display_name(),
        reason,
    })
}

fn ext(e: Error) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// The scan operator. See the module docs for what it guarantees.
pub struct IcebergScanExec {
    table: Arc<LoadedTable>,
    /// The files of each partition.
    groups: Vec<Vec<FileScanTask>>,
    /// Shared by the partitions, so a delete file is loaded once.
    reader: ArrowReader,
    /// Where to read footers from when each file must be checked for field ids.
    check: Arc<FileCheck>,
    io: FileIO,
    salt: [u8; 32],
    read_schema: SchemaRef,
    output: Vec<usize>,
    row_filter: Option<Arc<dyn PhysicalExpr>>,
    pruned: bool,
    limit: Option<usize>,
    props: Arc<PlanProperties>,
    read: TableRead,
    fetched: Arc<AtomicU64>,
}

impl fmt::Debug for IcebergScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergScanExec")
            .field("table", &self.table.display_name())
            .finish_non_exhaustive()
    }
}

impl IcebergScanExec {
    /// What this scan read so far.
    pub fn table_read(&self) -> TableRead {
        TableRead {
            bytes: self.fetched.load(Ordering::Relaxed),
            ..self.read.clone()
        }
    }
}

impl DisplayAs for IcebergScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let cols: Vec<&str> = self
            .output
            .iter()
            .map(|i| self.read_schema.field(*i).name().as_str())
            .collect();
        write!(
            f,
            "IcebergScanExec: {}, planning={:?}, columns=[{}]",
            self.read.table,
            self.table.planning,
            cols.join(", ")
        )?;
        let s = &self.read.restrictions;
        // How many files hold the rows a caller may see is not the caller's to know.
        if !s.row_filter {
            write!(f, ", files={}", self.read.files)?;
        }
        if s.row_filter {
            write!(
                f,
                ", rows filtered on [{}]",
                s.row_filter_columns.join(", ")
            )?;
        }
        if !s.masks.is_empty() {
            let m: Vec<String> = s.masks.iter().map(|(c, a)| format!("{c}:{a}")).collect();
            write!(f, ", masks [{}]", m.join(", "))?;
        }
        if let Some(r) = &self.read.reference {
            write!(f, ", ref={r}")?;
        }
        if self.pruned {
            write!(f, ", pruned")?;
        }
        if let Some(l) = self.limit {
            write!(f, ", limit={l}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for IcebergScanExec {
    fn name(&self) -> &str {
        "IcebergScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(DataFusionError::Internal(
                "IcebergScanExec has no children".into(),
            ))
        }
    }

    fn execute(
        &self,
        partition: usize,
        _ctx: Arc<TaskContext>,
    ) -> datafusion::error::Result<SendableRecordBatchStream> {
        let out_schema = self.props.eq_properties.schema().clone();
        let Some(tasks) = self.groups.get(partition).cloned() else {
            // A table without files still has its one partition.
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                out_schema,
                futures::stream::empty(),
            )));
        };
        let (check, io) = (self.check.clone(), self.io.clone());
        let tasks = futures::stream::iter(tasks).then(move |t| {
            let (check, io) = (check.clone(), io.clone());
            async move {
                check.run(&io, &t).await?;
                Ok(t)
            }
        });
        let raw = self
            .reader
            .clone()
            .read(tasks.boxed())
            .map_err(|e| ext(e.into()))?
            .stream();
        let governor = Governor {
            table: self.table.clone(),
            read_schema: self.read_schema.clone(),
            output: self.output.clone(),
            row_filter: self.row_filter.clone(),
            salt: self.salt,
        };
        let batches = raw.map(move |b| governor.apply(b.map_err(|e| ext(e.into()))?));
        let batches = batches.try_filter(|b| futures::future::ready(b.num_rows() > 0));
        let batches = match self.limit {
            None => batches.boxed(),
            Some(limit) => {
                let mut left = limit;
                batches
                    .map_ok(move |b| {
                        let b = b.slice(0, b.num_rows().min(left));
                        left -= b.num_rows();
                        b
                    })
                    .try_take_while(|b| futures::future::ready(Ok(b.num_rows() > 0)))
                    .boxed()
            }
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(out_schema, batches)))
    }
}

/// What a data file must be like for its rows to be read right. The reader finds columns by field id
/// only at the top level, and only when the file has ids; where that could mask, filter or delete by
/// the wrong column, the file is refused.
#[derive(Debug)]
struct FileCheck {
    restricted: bool,
    mapped: bool,
    /// Top-level columns with a mask or row filter on a field inside them.
    nested: HashSet<i32>,
    /// Columns a file may leave out although their value is not NULL.
    filled: HashSet<i32>,
    schema: IcebergSchemaRef,
}

impl FileCheck {
    fn new(t: &LoadedTable, schema: &IcebergSchemaRef) -> Self {
        let r = &t.restrictions;
        let nested = r
            .row_filter_fields()
            .into_iter()
            .chain(r.projections.iter().map(|p| &p.field))
            .filter(|f| f.path.len() > 1)
            .filter_map(|f| Some(schema.as_struct().field_by_name(&f.path[0])?.id))
            .collect();
        let defaults = schema.as_struct().fields().iter();
        let defaults = defaults
            .filter(|f| f.initial_default.is_some())
            .map(|f| f.id);
        Self {
            restricted: !r.is_empty(),
            mapped: t
                .metadata
                .properties()
                .contains_key(iceberg::spec::TableProperties::PROPERTY_DEFAULT_NAME_MAPPING),
            nested,
            filled: identity_sources(&t.metadata).chain(defaults).collect(),
            schema: schema.clone(),
        }
    }

    async fn run(&self, io: &FileIO, t: &FileScanTask) -> iceberg::Result<()> {
        let refuse = |why: String| {
            iceberg::Error::new(
                iceberg::ErrorKind::DataInvalid,
                format!(
                    "{}: {why}",
                    crate::secret::display_location(t.data_file_path())
                ),
            )
        };
        let filled_keys: Vec<i32> = t
            .deletes()
            .iter()
            .filter(|d| d.file_type == DataContentType::EqualityDeletes)
            .flat_map(|d| d.equality_ids.iter().flatten().copied())
            .filter(|id| self.filled.contains(id))
            .collect();
        let ids = self.restricted && !self.mapped;
        if !ids && self.nested.is_empty() && filled_keys.is_empty() {
            return Ok(());
        }
        let size = t.file_size_in_bytes();
        let file = io.new_input(t.data_file_path())?.reader().await?;
        let mut file = ArrowFileReader::new(FileMetadata { size }, file);
        // The same read the reader starts with, so the footer cache serves the second one.
        let md = ParquetMetaDataReader::new()
            .with_prefetch_hint(Some(FOOTER_HINT))
            .load_and_finish(&mut file, size)
            .await
            .map_err(|e| refuse(e.to_string()))?;
        let columns = md.file_metadata().schema_descr().root_schema().get_fields();
        let has_ids = columns.iter().all(|c| c.get_basic_info().has_id());
        if ids && !has_ids {
            return Err(refuse(
                "the file has no field ids and the table no name mapping (schema.name-mapping.default), so its read restrictions cannot be matched to columns".into(),
            ));
        }
        let of = |id: i32| {
            columns
                .iter()
                .find(|c| c.get_basic_info().has_id() && c.get_basic_info().id() == id)
        };
        for id in &self.nested {
            if !has_ids || of(*id).is_some_and(|c| !self.same_names(c)) {
                return Err(refuse(
                    "a read restriction names a field inside a column that this file stores without field ids or under other names, so it cannot be matched".into(),
                ));
            }
        }
        if let Some(id) = filled_keys.into_iter().find(|id| of(*id).is_none()) {
            return Err(refuse(format!(
                "rows are deleted by column {}, which this file does not store; the deletes cannot be applied",
                self.schema.name_by_field_id(id).unwrap_or("?")
            )));
        }
        Ok(())
    }

    /// Whether the fields inside `column` have the names the table gives them now.
    fn same_names(&self, column: &parquet::schema::types::Type) -> bool {
        column.is_primitive()
            || column.get_fields().iter().all(|f| {
                let info = f.get_basic_info();
                let named = !info.has_id()
                    || self.schema.name_by_field_id(info.id()).is_none_or(|n| {
                        let last = n.rsplit('.').next().unwrap_or(n);
                        // List and map parts are named by each writer as it likes.
                        matches!(last, "element" | "key" | "value") || last == info.name()
                    });
                named && self.same_names(f)
            })
    }
}

/// The columns whose values partitions carry, in any of the table's partition specs.
fn identity_sources(md: &TableMetadata) -> impl Iterator<Item = i32> + '_ {
    md.partition_specs_iter()
        .flat_map(|s| s.fields().iter())
        .filter(|f| f.transform == Transform::Identity)
        .map(|f| f.source_id)
}

/// Turns raw batches into what the caller may see.
struct Governor {
    table: Arc<LoadedTable>,
    read_schema: SchemaRef,
    output: Vec<usize>,
    row_filter: Option<Arc<dyn PhysicalExpr>>,
    salt: [u8; 32],
}

impl Governor {
    fn apply(&self, batch: RecordBatch) -> datafusion::error::Result<RecordBatch> {
        let batch = conform(batch, &self.read_schema)?;
        // 1. Row filter on original values.
        let batch = match &self.row_filter {
            None => batch,
            Some(f) => {
                let mask = f.evaluate(&batch)?.into_array(batch.num_rows())?;
                let mask = mask
                    .as_any()
                    .downcast_ref::<arrow::array::BooleanArray>()
                    .ok_or_else(|| {
                        restriction_err(&self.table, "row filter is not boolean".into())
                    })?;
                filter_record_batch(&batch, mask)?
            }
        };
        // 2. Projection actions on the surviving rows.
        let mut cols = batch.columns().to_vec();
        for p in &self.table.restrictions.projections {
            let Ok(i) = self.read_schema.index_of(&p.field.path[0]) else {
                continue;
            };
            cols[i] = p
                .action
                .apply_at(&cols[i], &p.field.path[1..], &self.salt)
                .map_err(|reason| restriction_err(&self.table, reason))?;
        }
        let masked = RecordBatch::try_new(self.read_schema.clone(), cols)?;
        // 3. Only now project to what the query asked for.
        Ok(masked.project(&self.output)?)
    }
}

/// Give a batch exactly the expected schema (the reader's field metadata may differ).
fn conform(batch: RecordBatch, schema: &SchemaRef) -> datafusion::error::Result<RecordBatch> {
    if batch.schema().as_ref() == schema.as_ref() {
        return Ok(batch);
    }
    let mut cols = Vec::with_capacity(schema.fields().len());
    for f in schema.fields() {
        let c = batch.column_by_name(f.name()).ok_or_else(|| {
            DataFusionError::Internal(format!("reader returned no column {}", f.name()))
        })?;
        cols.push(if c.data_type() == f.data_type() {
            c.clone()
        } else {
            arrow::compute::cast(c, f.data_type())?
        });
    }
    let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(
        schema.clone(),
        cols,
        &rows,
    )?)
}

impl TableRead {
    /// Whether both read the same thing the same way: all but the files and bytes is equal.
    pub(crate) fn same_read(&self, other: &Self) -> bool {
        *self
            == Self {
                files: self.files,
                bytes: self.bytes,
                ..other.clone()
            }
    }
}

/// The tables an executed plan read. Scans that differ only in files and bytes (a metric query
/// scans a table once per branch) are merged and these summed; another UUID, ref or restriction is
/// an entry of its own.
pub fn table_reads(plan: &Arc<dyn ExecutionPlan>) -> Vec<TableRead> {
    let mut all = Vec::new();
    collect_reads(plan, &mut all);
    merge(all)
}

fn merge(all: Vec<TableRead>) -> Vec<TableRead> {
    let mut out: Vec<TableRead> = Vec::new();
    for r in all {
        match out.iter_mut().find(|o| o.same_read(&r)) {
            Some(o) => {
                o.files += r.files;
                o.bytes += r.bytes;
            }
            None => out.push(r),
        }
    }
    out
}

fn collect_reads(plan: &Arc<dyn ExecutionPlan>, out: &mut Vec<TableRead>) {
    if let Some(s) = plan.downcast_ref::<IcebergScanExec>() {
        out.push(s.table_read());
    }
    for c in plan.children() {
        collect_reads(c, out);
    }
}

#[cfg(test)]
mod tests {
    use iceberg::spec::{DataFileFormat, Schema};

    use super::*;

    fn task(path: &str, length: u64) -> FileScanTask {
        FileScanTask::builder()
            .with_file_size_in_bytes(length)
            .with_start(0)
            .with_length(length)
            .with_data_file_path(path.to_string())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(Arc::new(Schema::builder().build().unwrap()))
            .with_project_field_ids(vec![])
            .with_case_sensitive(true)
            .build()
            .unwrap()
    }

    #[test]
    fn every_byte_is_read_once_in_groups_of_similar_size() {
        const MB: u64 = 1 << 20;
        let files = [
            ("a", 1000 * MB + 7),
            ("b", 3),
            ("c", 65 * MB),
            ("d", 40 * MB),
        ];
        let groups =
            distribute(files.iter().map(|(p, n)| task(p, *n)).collect(), 8, 64 * MB).unwrap();
        assert_eq!(groups.len(), 8);
        for (path, size) in files {
            let mut ranges: Vec<(u64, u64)> = groups
                .iter()
                .flatten()
                .filter(|t| t.data_file_path() == path)
                .map(|t| (t.start(), t.length()))
                .collect();
            ranges.sort_unstable();
            let end = ranges.iter().fold(0, |at, (start, len)| {
                assert_eq!(*start, at, "{path}");
                at + len
            });
            assert_eq!(end, size, "{path}");
        }
        let size = |g: &Vec<FileScanTask>| g.iter().map(FileScanTask::length).sum::<u64>();
        let (min, max) = (
            groups.iter().map(size).min().unwrap(),
            groups.iter().map(size).max().unwrap(),
        );
        assert!(max < 2 * min, "{min}..{max}");
    }

    #[test]
    fn keys_look_for_few_rows_and_ranges_do_not() {
        use iceberg::expr::Reference;
        use iceberg::spec::{Datum, NestedField, PrimitiveType};
        let schema = Arc::new(
            Schema::builder()
                .with_fields([
                    NestedField::optional(1, "n", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );
        let n = || Reference::new("n");
        let (key, range) = (
            || n().equal_to(Datum::long(1)),
            || n().greater_than(Datum::long(1)),
        );
        for (p, few) in [
            (key(), true),
            (n().is_in([Datum::long(1), Datum::long(2)]), true),
            (range(), false),
            (n().is_not_null(), false),
            (n().not_equal_to(Datum::long(1)), false),
            (key().and(range()), true),
            (key().or(range()), false),
        ] {
            let bound = p.bind(schema.clone(), true).unwrap();
            assert_eq!(looks_for_few(&bound), few, "{bound}");
        }
    }

    #[test]
    fn only_equal_reads_merge() {
        let read = TableRead {
            table: "sales.orders".into(),
            table_uuid: Some("a".into()),
            snapshot_id: Some(1),
            planning: "client".into(),
            files: 1,
            bytes: 10,
            ..Default::default()
        };
        type Change = fn(&mut TableRead);
        let changes: [Change; 7] = [
            |r| r.table = "sales.events".into(),
            // A table recreated while the query was planned.
            |r| r.table_uuid = Some("b".into()),
            |r| r.table_uuid = None,
            |r| r.snapshot_id = Some(2),
            |r| r.reference = Some("audit".into()),
            |r| r.planning = "server".into(),
            |r| r.restrictions.row_filter = true,
        ];
        for change in changes {
            let mut other = read.clone();
            change(&mut other);
            let out = merge(vec![read.clone(), other.clone(), read.clone()]);
            let both = TableRead {
                files: 2,
                bytes: 20,
                ..read.clone()
            };
            assert_eq!(out, [both, other]);
        }
    }

    #[test]
    fn small_tables_are_not_split() {
        let groups = distribute(vec![task("a", 1000)], 8, MIN_SPLIT_BYTES).unwrap();
        assert_eq!(groups.iter().map(Vec::len).collect::<Vec<_>>(), [1]);
        assert!(distribute(vec![], 8, MIN_SPLIT_BYTES).unwrap().is_empty());
    }
}
