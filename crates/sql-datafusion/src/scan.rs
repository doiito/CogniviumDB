//! Pull one bounded page at a time. Storage operations run on blocking
//! workers so neither disk latency nor a slow reader occupies the SQL reactor.
use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::{DataFusionError, Result, exhausted};
use super::{Predicate, predicate::translate};
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::{
    ExecutionPlan, SendableRecordBatchStream,
    stream::RecordBatchStreamAdapter,
    streaming::{PartitionStream, StreamingTableExec},
};
use futures::stream;

pub type Pages = Box<dyn Iterator<Item = Result<RecordBatch>> + Send>;

/// The caller pins the tenant and snapshot before registration. Each open
/// must read that same snapshot. The id hint may only exclude non-matches.
/// Batches must match the projected schema, including the zero-column case.
pub trait Snapshot: Debug + Send + Sync {
    fn open(&self, columns: &[usize], id: Option<&str>) -> Result<Pages>;

    /// Opt in only if the registered visibility source exactly counts this
    /// snapshot at the given instant, including tenant and lifecycle checks.
    fn visibility_point(&self) -> Option<(crate::VisibilityDomain, i64)> {
        None
    }

    /// Unfiltered rows have unique, non-null Utf8 id in ascending byte order.
    fn ordered_identity(&self) -> bool {
        false
    }

    /// Inexact filters may be ignored. A fetch hint is only supplied when
    /// DataFusion has proved that limiting this scan cannot lose matches.
    fn open_scan(
        &self,
        columns: &[usize],
        filters: &[Predicate],
        _fetch: Option<usize>,
    ) -> Result<Pages> {
        self.open(columns, filters.iter().find_map(Predicate::single_id))
    }
}

#[derive(Debug)]
pub(super) struct InputBudget {
    bytes: AtomicUsize,
    batches: AtomicUsize,
}

impl InputBudget {
    pub(super) fn new(bytes: usize) -> Self {
        Self {
            bytes: AtomicUsize::new(bytes),
            batches: AtomicUsize::new(16_384),
        }
    }

    pub(super) fn check(&self, schema: &SchemaRef, batch: &RecordBatch) -> Result<()> {
        if batch.schema() != *schema {
            return Err(DataFusionError::Plan("SQL input schema mismatch".into()));
        }
        self.batches
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
            .map_err(|_| exhausted("SQL input batches"))?;
        self.bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                n.checked_sub(batch.get_array_memory_size())
            })
            .map_err(|_| exhausted("SQL input bytes"))?;
        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct Provider {
    pub schema: SchemaRef,
    pub source: Arc<dyn Snapshot>,
    pub budget: Arc<InputBudget>,
}

#[async_trait::async_trait]
impl TableProvider for Provider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|expr| {
                if translate(&self.schema, expr).is_some() {
                    TableProviderFilterPushDown::Inexact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let columns =
            projection.map_or_else(|| (0..self.schema.fields().len()).collect(), |x| x.to_vec());
        let schema = Arc::new(self.schema.project(&columns)?);
        let limit = if filters.is_empty() { limit } else { None };
        let partition = Partition {
            source: self.source.clone(),
            schema: schema.clone(),
            columns,
            filters: filters
                .iter()
                .take(32)
                .filter_map(|e| translate(&self.schema, e))
                .collect(),
            fetch: limit,
            budget: self.budget.clone(),
        };
        Ok(Arc::new(StreamingTableExec::try_new(
            schema,
            vec![Arc::new(partition)],
            None,
            [],
            false,
            limit,
        )?))
    }
}

#[derive(Debug, Clone)]
struct Partition {
    source: Arc<dyn Snapshot>,
    schema: SchemaRef,
    columns: Vec<usize>,
    filters: Vec<Predicate>,
    fetch: Option<usize>,
    budget: Arc<InputBudget>,
}

impl PartitionStream for Partition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let stream = stream::try_unfold(
            (self.clone(), None::<Pages>),
            |(partition, pages)| async move {
                tokio::task::spawn_blocking(move || {
                    let mut pages = match pages {
                        Some(pages) => pages,
                        None => partition.source.open_scan(
                            &partition.columns,
                            &partition.filters,
                            partition.fetch,
                        )?,
                    };
                    let Some(batch) = pages.next().transpose()? else {
                        return Ok(None);
                    };
                    partition.budget.check(&partition.schema, &batch)?;
                    Ok(Some((batch, (partition, Some(pages)))))
                })
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?
            },
        );
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream))
    }
}
