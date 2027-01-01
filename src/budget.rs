//! Engine-level guards for paths that do not go through [`crate::session::Lens::query`]'s own
//! budget loop (Arrow Flight SQL): a root operator that fails past the deadline or the row cap,
//! and an object-store registry that resolves nothing, so no plan — SQL or Substrait — can open a
//! file outside berglens's governed Iceberg read path.

use std::fmt;
use std::sync::Arc;
use std::time::Instant;

use arrow::array::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::context::QueryPlanner;
use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::logical_expr::LogicalPlan;
use datafusion::object_store::ObjectStore;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::stream::RecordBatchReceiverStream;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    execute_stream,
};
use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
use futures::StreamExt;
use tokio::sync::OwnedSemaphorePermit;
use url::Url;

use crate::memory::{QueryPool, out_of_memory};

/// An object-store registry that resolves no URL: DataFusion's own file readers (listing tables,
/// `COPY`, Substrait `LocalFiles`) have nothing to read from. Iceberg data is read by berglens's
/// scan through its own storage layer, which does not consult this registry.
#[derive(Debug, Default)]
pub struct NoObjectStores;

impl ObjectStoreRegistry for NoObjectStores {
    fn register_store(
        &self,
        _url: &Url,
        _store: Arc<dyn ObjectStore>,
    ) -> Option<Arc<dyn ObjectStore>> {
        None
    }

    fn get_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        Err(DataFusionError::Plan(format!(
            "berglens reads Iceberg tables through the catalog only; {} is not reachable",
            crate::secret::display_location(url.as_str())
        )))
    }
}

/// Plans as DataFusion does, under a [`BudgetExec`].
#[derive(Debug)]
pub struct BudgetPlanner {
    /// Deadline for the whole call.
    pub deadline: Instant,
    /// Row cap; exceeding it fails the call.
    pub rows: u64,
    /// Whether sorts may spill, so that running them one after the other helps.
    pub spill: bool,
    /// The call's place among the queries running at once, given back when its last plan and
    /// stream are gone.
    pub slot: Arc<OwnedSemaphorePermit>,
}

#[async_trait::async_trait]
impl QueryPlanner for BudgetPlanner {
    async fn create_physical_plan(
        &self,
        logical: &LogicalPlan,
        state: &SessionState,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let planner = DefaultPhysicalPlanner::default();
        let mut input = planner.create_physical_plan(logical, state).await?;
        // One stream, which can start again as long as it returned nothing.
        if input.output_partitioning().partition_count() > 1 {
            input = Arc::new(CoalescePartitionsExec::new(input));
        }
        Ok(Arc::new(BudgetExec {
            props: input.properties().clone(),
            input,
            deadline: self.deadline,
            rows: self.rows,
            again: self
                .spill
                .then(|| Arc::new((logical.clone(), one_partition(state)))),
            slot: self.slot.clone(),
        }))
    }
}

/// `state`, planning for one partition: one sort of everything needs two batches at a time, where
/// one for each core may want more memory than there is.
pub(crate) fn one_partition(state: &SessionState) -> SessionState {
    let mut state = state.clone();
    state.config_mut().options_mut().execution.target_partitions = 1;
    state
}

/// Whether running again in [`one_partition`] helps: sorts ran out of memory. Returns once the
/// operators of the first run, which end on their own, have given theirs back.
pub(crate) async fn worth_another_run(state: &SessionState) -> bool {
    let pool = &state.runtime_env().memory_pool;
    if !pool
        .downcast_ref::<QueryPool>()
        .is_some_and(QueryPool::sort_refused)
    {
        return false;
    }
    // A join keeps its rows as long as its plan, which the caller may hold: do not wait for that.
    for _ in 0..500 {
        if pool.reserved() == 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    true
}

/// Fails the stream once the deadline passes or more than `rows` rows were produced.
#[derive(Debug)]
pub struct BudgetExec {
    input: Arc<dyn ExecutionPlan>,
    props: Arc<PlanProperties>,
    deadline: Instant,
    rows: u64,
    /// What to plan again, in one partition, when sorts run out of memory.
    again: Option<Arc<(LogicalPlan, SessionState)>>,
    slot: Arc<OwnedSemaphorePermit>,
}

impl DisplayAs for BudgetExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "BudgetExec: rows<={}", self.rows)
    }
}

fn exceeded(msg: String) -> DataFusionError {
    DataFusionError::ResourcesExhausted(msg)
}

fn late() -> DataFusionError {
    exceeded("query exceeded the time limit (raise budget.timeout)".into())
}

impl ExecutionPlan for BudgetExec {
    fn name(&self) -> &str {
        "BudgetExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input = children
            .pop()
            .ok_or_else(|| DataFusionError::Internal("BudgetExec needs a child".into()))?;
        Ok(Arc::new(BudgetExec {
            props: input.properties().clone(),
            input,
            deadline: self.deadline,
            rows: self.rows,
            again: self.again.clone(),
            slot: self.slot.clone(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let first = self.input.execute(partition, ctx.clone())?;
        let schema = first.schema();
        let mut run = Run {
            stream: Some(first),
            seen: 0,
            deadline: tokio::time::Instant::from_std(self.deadline),
            rows: self.rows,
            again: self.again.clone(),
            ctx,
            _slot: self.slot.clone(),
        };
        // In a task of its own: a client that stops reading stops being asked, and at the deadline
        // the task still ends, giving back the slot and the memory. What it returns reaches the
        // client as the stream's last item, so a result cut short never looks complete.
        let mut stream = RecordBatchReceiverStream::builder(schema, 1);
        let out = stream.tx();
        stream.spawn(async move {
            while let Some(batch) = run.next().await {
                match tokio::time::timeout_at(run.deadline, out.send(Ok(batch?))).await {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => break, // nobody reads on
                    Err(_) => return Err(late()),
                }
            }
            Ok(())
        });
        Ok(stream.build())
    }
}

/// One execution of a [`BudgetExec`].
struct Run {
    /// `None` after an error.
    stream: Option<SendableRecordBatchStream>,
    seen: u64,
    deadline: tokio::time::Instant,
    rows: u64,
    again: Option<Arc<(LogicalPlan, SessionState)>>,
    ctx: Arc<TaskContext>,
    _slot: Arc<OwnedSemaphorePermit>,
}

impl Run {
    async fn next(&mut self) -> Option<Result<RecordBatch>> {
        let batch = match tokio::time::timeout_at(self.deadline, self.batch()).await {
            Err(_) => {
                return Some(Err(late()));
            }
            Ok(b) => b?,
        };
        Some(batch.and_then(|b| {
            self.seen += b.num_rows() as u64;
            if self.seen > self.rows {
                return Err(exceeded(format!(
                    "query returns more than {} rows (raise budget.rows or add LIMIT)",
                    self.rows
                )));
            }
            Ok(b)
        }))
    }

    async fn batch(&mut self) -> Option<Result<RecordBatch>> {
        let e = match self.stream.as_mut()?.next().await? {
            Ok(b) => return Some(Ok(b)),
            Err(e) => e,
        };
        // Rows that were sent cannot be taken back.
        let again = match self.again.take() {
            Some(a) if self.seen == 0 && out_of_memory(&e) => a,
            _ => return Some(Err(e)),
        };
        self.stream = None;
        let (logical, state) = &*again;
        // `ctx` has the partitions of the first run.
        if self.ctx.session_config().target_partitions() == 1 || !worth_another_run(state).await {
            return Some(Err(e));
        }
        let planned = DefaultPhysicalPlanner::default()
            .create_physical_plan(logical, state)
            .await
            .and_then(|p| execute_stream(p, state.task_ctx()));
        match planned {
            Ok(s) => self.stream.insert(s).next().await,
            Err(e) => Some(Err(e)),
        }
    }
}
