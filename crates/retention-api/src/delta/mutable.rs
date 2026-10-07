use cognivium_common::{Deadline, ResourceBudget, Result, SharedMemoryBudget};
use cognivium_types::CommitSeq;

use super::{PreparedRetentionDeltaBatch, RetentionDeltaLineage};
use crate::RetentionProvider;

/// Algorithm-neutral target for canonical durable-commit projections.
/// Implementations must reject foreign parent budgets, preserve old snapshots
/// and publish all mutations and lineage atomically or leave state unchanged.
/// Finite-deadline admission must not block on a contended writer lock. An
/// unbounded deadline permits waiting for the already-durable synchronization
/// path, which must not treat ordinary reader contention as a storage failure.
pub trait RetentionDeltaTarget: Send + Sync + std::fmt::Debug {
    fn base_seq(&self) -> CommitSeq;
    fn watermark(&self) -> CommitSeq;
    fn lineage(&self) -> Result<RetentionDeltaLineage>;
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool;
    fn maximum_batch_mutations(&self) -> usize;
    fn apply_prepared(
        &self,
        batch: PreparedRetentionDeltaBatch,
        deadline: Deadline,
    ) -> Result<CommitSeq>;
    fn verify_delta(&self, budget: &mut ResourceBudget) -> Result<()>;
}

/// A read provider with a governed, algorithm-neutral mutable overlay.
pub trait RetentionMutableProvider: RetentionProvider {
    fn delta_target(&self) -> &dyn RetentionDeltaTarget;
}
