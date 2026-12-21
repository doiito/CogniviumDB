//! Demand-driven recall. All branches of a statement share one future,
//! including the result of a failed call. No thread waits on another reader.
use super::{DataFusionError, Result, SchemaRef, View};
use crate::scan::InputBudget;
use arrow_array::{Array, RecordBatch, UInt64Array};
use futures::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use std::{
    fmt,
    sync::{Arc, OnceLock},
};

/// Optional capability for a single, directly ordered hits query. Return
/// exactly the first min(end, total) ranked rows, with 1-based hit_rank.
/// Preserve the original candidate search, scope, error and evidence checks.
pub trait RankedHits: Send + Sync {
    fn retrieve_hit_prefix(&self, end: usize) -> Result<RecordBatch>;
}

/// Pinned host retrieval. The first relation contains ranked hits and the
/// second contains the evidence links backed by this same retrieval.
pub trait RetrievalSource: Send + Sync {
    /// Return metadata only, without running retrieval.
    fn schemas(&self) -> [SchemaRef; 2];
    /// Run on a blocking thread, at most once per SQL statement.
    fn retrieve(&self) -> Result<[RecordBatch; 2]>;
    /// Capability check only. May run during planning.
    fn ranked_hits(&self) -> Option<&dyn RankedHits> {
        None
    }
}

type Outcome = std::result::Result<Arc<[RecordBatch; 2]>, Arc<DataFusionError>>;

type SharedCall = Shared<BoxFuture<'static, Outcome>>;
#[derive(Clone)]
pub(crate) struct Retrieval {
    pub(super) schemas: [SchemaRef; 2],
    source: Arc<dyn RetrievalSource>,
    budget: Arc<InputBudget>,
    result: Arc<OnceLock<(Option<usize>, SharedCall)>>,
}

impl fmt::Debug for Retrieval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Retrieval")
    }
}

impl Retrieval {
    pub(crate) fn new(source: Arc<dyn RetrievalSource>, budget: Arc<InputBudget>) -> Self {
        let schemas = source.schemas();
        Self {
            schemas,
            source,
            budget,
            result: Default::default(),
        }
    }

    fn call(&self, prefix: Option<usize>) -> SharedCall {
        let source = self.source.clone();
        let budget = self.budget.clone();
        let expected = self.schemas.clone();
        async move {
            tokio::task::spawn_blocking(move || {
                if let Some(n) = prefix {
                    let ranked = source.ranked_hits().ok_or_else(invalid_prefix)?;
                    let batch = ranked.retrieve_hit_prefix(n)?;
                    budget.check(&expected[0], &batch)?;
                    verify_prefix(&batch, n)?;
                    return Ok(Arc::new([
                        batch,
                        RecordBatch::new_empty(expected[1].clone()),
                    ]));
                }
                let batches = source.retrieve()?;
                for (schema, batch) in expected.iter().zip(&batches) {
                    budget.check(schema, batch)?;
                }
                Ok(Arc::new(batches))
            })
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))
            .and_then(|result| result)
            .map_err(Arc::new)
        }
        .boxed()
        .shared()
    }

    pub(super) async fn batch(self, view: View, prefix: Option<usize>) -> Result<RecordBatch> {
        if prefix.is_some() && view != View::Hits {
            return Err(invalid_prefix());
        }
        let (bound, call) = self.result.get_or_init(|| (prefix, self.call(prefix)));
        if *bound != prefix {
            return Err(invalid_prefix());
        }
        let batches = call.clone().await.map_err(DataFusionError::Shared)?;
        Ok(batches[view as usize].clone())
    }
}

fn invalid_prefix() -> DataFusionError {
    DataFusionError::Execution("invalid ranked retrieval prefix".into())
}

fn verify_prefix(batch: &RecordBatch, end: usize) -> Result<()> {
    let ranks = batch
        .column_by_name("hit_rank")
        .and_then(|a| a.as_any().downcast_ref::<UInt64Array>())
        .ok_or_else(invalid_prefix)?;
    if batch.num_rows() > end
        || ranks.null_count() != 0
        || ranks
            .values()
            .iter()
            .enumerate()
            .any(|(i, n)| *n != i as u64 + 1)
    {
        return Err(invalid_prefix());
    }
    Ok(())
}
