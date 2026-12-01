//! Engine-level guards for paths that do not go through [`crate::session::Lens::query`]'s own
//! budget loop (Arrow Flight SQL): a root operator that fails past the deadline or the row cap,
//! and an object-store registry that resolves nothing, so no plan — SQL or Substrait — can open a
//! file outside berglens's governed Iceberg read path.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use datafusion::common::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::object_store::ObjectStore;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::StreamExt;
use url::Url;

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

/// A physical optimizer rule that wraps the root of every plan in a [`BudgetExec`].
#[derive(Debug)]
pub struct BudgetRule {
    /// Deadline for the whole call.
    pub deadline: Instant,
    /// Row cap; exceeding it fails the call.
    pub rows: u64,
}

impl PhysicalOptimizerRule for BudgetRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if plan.downcast_ref::<BudgetExec>().is_some() {
            return Ok(plan);
        }
        Ok(Arc::new(BudgetExec {
            props: plan.properties().clone(),
            input: plan,
            deadline: self.deadline,
            rows: self.rows,
            seen: Arc::new(AtomicU64::new(0)),
        }))
    }

    fn name(&self) -> &str {
        "berglens_budget"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Fails the stream once the deadline passes or more than `rows` rows were produced.
#[derive(Debug)]
pub struct BudgetExec {
    input: Arc<dyn ExecutionPlan>,
    props: Arc<PlanProperties>,
    deadline: Instant,
    rows: u64,
    seen: Arc<AtomicU64>,
}

impl DisplayAs for BudgetExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "BudgetExec: rows<={}", self.rows)
    }
}

fn exceeded(msg: String) -> DataFusionError {
    DataFusionError::ResourcesExhausted(msg)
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
            seen: self.seen.clone(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let inner = self.input.execute(partition, ctx)?;
        let schema = inner.schema();
        let (deadline, limit, seen) = (
            tokio::time::Instant::from_std(self.deadline),
            self.rows,
            self.seen.clone(),
        );
        let stream = futures::stream::unfold(Some(inner), move |st| {
            let seen = seen.clone();
            async move {
                let mut s = st?;
                match tokio::time::timeout_at(deadline, s.next()).await {
                    Err(_) => Some((
                        Err(exceeded(
                            "query exceeded the time limit (raise budget.timeout)".into(),
                        )),
                        None,
                    )),
                    Ok(None) => None,
                    Ok(Some(Err(e))) => Some((Err(e), None)),
                    Ok(Some(Ok(b))) => {
                        let total = seen.fetch_add(b.num_rows() as u64, Ordering::Relaxed)
                            + b.num_rows() as u64;
                        if total > limit {
                            Some((
                                Err(exceeded(format!(
                                    "query returns more than {limit} rows (raise budget.rows or add LIMIT)"
                                ))),
                                None,
                            ))
                        } else {
                            Some((Ok(b), Some(s)))
                        }
                    }
                }
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
