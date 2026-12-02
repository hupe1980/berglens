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

use std::fmt;
use std::sync::{Arc, Mutex};

use arrow::array::RecordBatch;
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
use iceberg::Runtime;
use iceberg::TableIdent;
use iceberg::arrow::ArrowReaderBuilder;
use iceberg::expr::Predicate;
use iceberg::table::Table;

use crate::catalog::{CatalogSession, LoadedTable, Planning};
use crate::error::Error;
use crate::pushdown;
use crate::restrict::{RestrictionSummary, predicate};
use crate::storage;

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
    /// Bytes read from storage, data and delete files.
    pub bytes: u64,
}

/// An Iceberg table for one request.
#[derive(Debug)]
pub struct IcebergTableProvider {
    table: Arc<LoadedTable>,
    ctx: Arc<ReadContext>,
    schema: SchemaRef,
    /// The columns a filter may be pruned on (see [`prunable_columns`]).
    prune_schema: SchemaRef,
    snapshot_id: Option<i64>,
    reference: Option<String>,
}

/// The columns whose absence from a data file really means NULL: Iceberg's reader fills in
/// identity-partition values and v3 `initial-default`s for columns a file does not store, but
/// its row filter would treat them as NULL and drop rows SQL keeps. Nested columns have no
/// predicate accessor. Only the remaining top-level primitive columns are pruned on.
fn prunable_columns(
    md: &iceberg::spec::TableMetadata,
    schema: &iceberg::spec::Schema,
    arrow: &arrow::datatypes::Schema,
) -> SchemaRef {
    let identity: std::collections::HashSet<i32> = md
        .partition_specs_iter()
        .flat_map(|s| s.fields().iter())
        .filter(|f| f.transform == iceberg::spec::Transform::Identity)
        .map(|f| f.source_id)
        .collect();
    let keep: Vec<arrow::datatypes::FieldRef> = arrow
        .fields()
        .iter()
        .filter(|f| {
            schema.field_by_name(f.name()).is_some_and(|nf| {
                nf.field_type.is_primitive()
                    && nf.initial_default.is_none()
                    && !identity.contains(&nf.id)
            })
        })
        .cloned()
        .collect();
    Arc::new(arrow::datatypes::Schema::new(keep))
}

impl IcebergTableProvider {
    /// The table at a branch, tag or snapshot id (`at`), or at its current snapshot.
    ///
    /// The schema is the snapshot's own. Restrictions are applied whatever the snapshot; a
    /// restricted table is refused when the snapshot's schema is not the current one, because the
    /// catalog wrote its restrictions against the current column names.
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
        let (snap, reference) = match by_ref {
            Some(s) => (s, Some(at.to_string())),
            None => match explicit
                .unwrap_or(at)
                .parse::<i64>()
                .ok()
                .and_then(|id| md.snapshot_by_id(id))
            {
                Some(s) => (s, None),
                None => {
                    // TableMetadata keeps its refs private; the error path can afford JSON.
                    let json = serde_json::to_value(md.as_ref()).unwrap_or_default();
                    let mut refs: Vec<&str> = json["refs"]
                        .as_object()
                        .map(|o| o.keys().map(String::as_str).collect())
                        .unwrap_or_default();
                    refs.sort_unstable();
                    return Err(Error::Sql(format!(
                        "{} has no branch, tag or snapshot '{at}' (refs: {})",
                        table.display_name(),
                        if refs.is_empty() {
                            "none".into()
                        } else {
                            refs.join(", ")
                        }
                    )));
                }
            },
        };
        let schema = snap.schema(md).map_err(|e| {
            Error::Upstream(format!("schema of {}@{at}: {e}", table.display_name()))
        })?;
        if !table.restrictions.is_empty() && schema.schema_id() != md.current_schema_id() {
            return Err(Error::Restriction {
                table: table.display_name(),
                reason: format!(
                    "snapshot {} has an older schema; time travel across a schema change is not supported on a restricted table",
                    snap.snapshot_id()
                ),
            });
        }
        let arrow = iceberg::arrow::schema_to_arrow_schema(&schema)
            .map_err(|e| Error::Upstream(format!("schema of {}: {e}", table.display_name())))?;
        Ok(Self {
            snapshot_id: Some(snap.snapshot_id()),
            reference,
            prune_schema: prunable_columns(md, &schema, &arrow),
            table: Arc::new(table),
            ctx,
            schema: Arc::new(arrow),
        })
    }

    /// Whether query filters may be converted for pruning: no restrictions, client planning.
    fn prunable(&self) -> bool {
        self.table.restrictions.is_empty() && self.table.planning == Planning::Client
    }

    /// Wrap a loaded table.
    pub fn try_new(table: LoadedTable, ctx: Arc<ReadContext>) -> Result<Self, Error> {
        let schema = iceberg::arrow::schema_to_arrow_schema(table.metadata.current_schema())
            .map_err(|e| Error::Upstream(format!("schema of {}: {e}", table.display_name())))?;
        Ok(Self {
            prune_schema: prunable_columns(
                &table.metadata,
                table.metadata.current_schema(),
                &schema,
            ),
            snapshot_id: table.metadata.current_snapshot().map(|s| s.snapshot_id()),
            reference: None,
            table: Arc::new(table),
            ctx,
            schema: Arc::new(schema),
        })
    }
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
        let prunable = self.prunable();
        Ok(filters
            .iter()
            .map(|f| {
                if prunable && pushdown::to_predicate(f, &self.prune_schema).is_some() {
                    TableProviderFilterPushDown::Inexact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let all: Vec<usize> = (0..self.schema.fields().len()).collect();
        let projection = projection.cloned().unwrap_or(all);
        // Read what the query needs plus what the row filter needs.
        let mut read: Vec<usize> = projection.clone();
        if let Some(f) = &self.table.restrictions.row_filter {
            let mut cols = Vec::new();
            filter_columns(f, &mut cols);
            for c in cols {
                let i = self.schema.index_of(&c).map_err(|_| {
                    restriction_err(
                        &self.table,
                        format!("row filter column {c} is not in the table schema"),
                    )
                })?;
                if !read.contains(&i) {
                    read.push(i);
                }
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
        let row_filter = match &self.table.restrictions.row_filter {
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
        let props = PlanProperties::new(
            EquivalenceProperties::new(out_schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        let prune = if self.prunable() {
            filters
                .iter()
                .filter_map(|f| pushdown::to_predicate(f, &self.prune_schema))
                .reduce(|a, b| a.and(b))
        } else {
            None
        };
        let snapshot_id = self.snapshot_id;
        Ok(Arc::new(IcebergScanExec {
            snapshot_id,
            prune,
            table: self.table.clone(),
            ctx: self.ctx.clone(),
            read_schema,
            output,
            row_filter,
            limit,
            props: Arc::new(props),
            read: Arc::new(Mutex::new(TableRead {
                table: self.table.display_name(),
                snapshot_id,
                reference: self.reference.clone(),
                planning: match self.table.planning {
                    Planning::Client => "client".into(),
                    Planning::Server => "server".into(),
                },
                restrictions: self.table.restrictions.summary(),
                files: 0,
                bytes: 0,
            })),
        }))
    }
}

fn filter_columns(f: &crate::restrict::FilterExpr, out: &mut Vec<String>) {
    use crate::restrict::FilterExpr as F;
    match f {
        F::Bool(_) => {}
        F::And(a, b) | F::Or(a, b) => {
            filter_columns(a, out);
            filter_columns(b, out);
        }
        F::Not(a) => filter_columns(a, out),
        F::Unary(_, r) | F::Compare(_, r, _) | F::Set { field: r, .. } => {
            out.push(r.path[0].clone())
        }
    }
}

fn restriction_err(t: &LoadedTable, reason: String) -> DataFusionError {
    DataFusionError::External(Box::new(Error::Restriction {
        table: t.display_name(),
        reason,
    }))
}

/// The scan operator. See the module docs for what it guarantees.
pub struct IcebergScanExec {
    table: Arc<LoadedTable>,
    snapshot_id: Option<i64>,
    prune: Option<Predicate>,
    ctx: Arc<ReadContext>,
    read_schema: SchemaRef,
    output: Vec<usize>,
    row_filter: Option<Arc<dyn PhysicalExpr>>,
    limit: Option<usize>,
    props: Arc<PlanProperties>,
    read: Arc<Mutex<TableRead>>,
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
        self.read.lock().unwrap().clone()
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
            self.table.display_name(),
            self.table.planning,
            cols.join(", ")
        )?;
        let s = self.table.restrictions.summary();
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
        if let Some(r) = self.table_read().reference {
            write!(f, ", ref={r}")?;
        }
        if self.prune.is_some() {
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
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "IcebergScanExec has one partition, not {partition}"
            )));
        }
        let table = self.table.clone();
        let ctx = self.ctx.clone();
        let read_schema = self.read_schema.clone();
        let output = self.output.clone();
        let row_filter = self.row_filter.clone();
        let limit = self.limit;
        let record = self.read.clone();
        let at = (self.snapshot_id, self.prune.clone());
        let out_schema = self.props.eq_properties.schema().clone();
        let stream = futures::stream::once(async move {
            open(
                table,
                ctx,
                at,
                read_schema,
                output,
                row_filter,
                limit,
                record,
            )
            .await
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(out_schema, stream)))
    }
}

fn ext(e: Error) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

#[allow(clippy::too_many_arguments)]
async fn open(
    table: Arc<LoadedTable>,
    ctx: Arc<ReadContext>,
    (snapshot_id, prune): (Option<i64>, Option<Predicate>),
    read_schema: SchemaRef,
    output: Vec<usize>,
    row_filter: Option<Arc<dyn PhysicalExpr>>,
    limit: Option<usize>,
    record: Arc<Mutex<TableRead>>,
) -> datafusion::error::Result<
    futures::stream::BoxStream<'static, datafusion::error::Result<RecordBatch>>,
> {
    let columns: Vec<String> = read_schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let Some(snapshot_id) = snapshot_id else {
        return Ok(futures::stream::empty().boxed());
    };
    let (tasks, io) = match table.planning {
        Planning::Server => {
            let plan = ctx
                .session
                .plan_scan(&table, &columns, Some(snapshot_id))
                .await
                .map_err(ext)?;
            let mut creds = plan.storage_credentials.clone();
            creds.extend(table.storage_credentials.iter().cloned());
            let io = storage::file_io(
                &table.properties,
                &creds,
                true,
                ctx.allow_local_files,
                plan.aliases.clone(),
                ctx.http.clone(),
            );
            (plan.tasks, io)
        }
        Planning::Client => {
            let io = storage::file_io(
                &table.properties,
                &table.storage_credentials,
                table.locked_down(),
                ctx.allow_local_files,
                Default::default(),
                ctx.http.clone(),
            );
            let ident = TableIdent::from_strs(
                table
                    .namespace
                    .iter()
                    .map(String::as_str)
                    .chain([table.name.as_str()]),
            )
            .map_err(|e| ext(e.into()))?;
            let mut b = Table::builder()
                .metadata(table.metadata.clone())
                .identifier(ident)
                .file_io(io.clone())
                .runtime(Runtime::current())
                .readonly(true);
            if let Some(l) = &table.metadata_location {
                b = b.metadata_location(l.clone());
            }
            let t = b.build().map_err(|e| ext(e.into()))?;
            let mut scan = t.scan().snapshot_id(snapshot_id).select(columns.clone());
            if let Some(p) = prune {
                scan = scan.with_filter(p);
            }
            let scan = scan.build().map_err(|e| ext(e.into()))?;
            let tasks: Vec<_> = scan
                .plan_files()
                .await
                .map_err(|e| ext(e.into()))?
                .try_collect()
                .await
                .map_err(|e| ext(e.into()))?;
            (tasks, io)
        }
    };
    record.lock().unwrap().files = tasks.len() as u64;
    let reader = ArrowReaderBuilder::new(io, Runtime::current()).build();
    let result = reader
        .read(futures::stream::iter(tasks.into_iter().map(Ok)).boxed())
        .map_err(|e| ext(e.into()))?;
    let bytes = result.metrics().clone();
    let raw = result.stream();
    let projections = table.restrictions.projections.clone();
    let salt = ctx.salt;
    let name = table.display_name();
    let mut emitted = 0usize;
    let rec2 = record;
    let out = raw
        .map(move |batch| -> datafusion::error::Result<RecordBatch> {
            let batch = batch.map_err(|e| ext(e.into()))?;
            rec2.lock().unwrap().bytes = bytes.bytes_read();
            let batch = conform(batch, &read_schema)?;
            // 1. Row filter on original values.
            let batch = match &row_filter {
                None => batch,
                Some(f) => {
                    let mask = f.evaluate(&batch)?.into_array(batch.num_rows())?;
                    let mask = mask
                        .as_any()
                        .downcast_ref::<arrow::array::BooleanArray>()
                        .ok_or_else(|| {
                            ext(Error::Restriction {
                                table: name.clone(),
                                reason: "row filter is not boolean".into(),
                            })
                        })?;
                    filter_record_batch(&batch, mask)?
                }
            };
            // 2. Projection actions on the surviving rows.
            let mut cols = batch.columns().to_vec();
            for p in &projections {
                let Ok(i) = read_schema.index_of(&p.field.path[0]) else {
                    continue;
                };
                cols[i] = p
                    .action
                    .apply_at(&cols[i], &p.field.path[1..], &salt)
                    .map_err(|reason| {
                        ext(Error::Restriction {
                            table: name.clone(),
                            reason,
                        })
                    })?;
            }
            let masked = RecordBatch::try_new(read_schema.clone(), cols)?;
            // 3. Only now project to what the query asked for.
            Ok(masked.project(&output)?)
        })
        .try_filter(|b| futures::future::ready(b.num_rows() > 0))
        .map_ok(move |b| {
            let take = match limit {
                Some(l) => b.num_rows().min(l.saturating_sub(emitted)),
                None => b.num_rows(),
            };
            emitted += take;
            b.slice(0, take)
        })
        .try_take_while(move |b| futures::future::ready(Ok(limit.is_none() || b.num_rows() > 0)));
    Ok(out.boxed())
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
    Ok(RecordBatch::try_new(schema.clone(), cols)?)
}

/// The tables an executed plan read: scans of one table at one snapshot (a metric query scans a
/// table once per branch) are merged, their files and bytes summed.
pub fn table_reads(plan: &Arc<dyn ExecutionPlan>) -> Vec<TableRead> {
    let mut all = Vec::new();
    collect_reads(plan, &mut all);
    let mut out: Vec<TableRead> = Vec::new();
    for r in all {
        match out
            .iter_mut()
            .find(|o| o.table == r.table && o.snapshot_id == r.snapshot_id)
        {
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
