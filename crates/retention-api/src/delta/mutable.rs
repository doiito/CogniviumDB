use cognivium_common::{Deadline, ResourceBudget, Result, SharedMemoryBudget, StableError};
use cognivium_types::CommitSeq;

use super::{PreparedRetentionDeltaBatch, RetentionDeltaLineage};
use crate::RetentionProvider;

/// An unpublished, fully admitted next root bound to one target and lineage.
/// Dropping it abandons the update and releases its writer lease and charges.
/// Publication performs no positive memory admission or caller-deadline check:
/// the caller may already have made the corresponding commit durable. Readers
/// must remain able to use the previously published root while this is held.
/// Implementations must retain all owners through destruction of their data.
pub trait RetentionDeltaPublication: Send + std::fmt::Debug {
    fn expected_previous(&self) -> CommitSeq;
    fn commit_seq(&self) -> CommitSeq;
    fn lineage(&self) -> RetentionDeltaLineage;
    fn publish(self: Box<Self>) -> Result<CommitSeq>;
}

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
    /// Prepare every persistent node before a caller's WAL append. A successful
    /// ticket exclusively leases this target's writer until publish or drop.
    /// Unsupported implementations refuse before durability; they must never
    /// silently fall back to the allocating post-durable apply operation.
    fn prepare_publication(
        &self,
        _batch: PreparedRetentionDeltaBatch,
        _deadline: Deadline,
    ) -> Result<Box<dyn RetentionDeltaPublication>> {
        Err(StableError::new(
            "RETENTION_DELTA_PREPARE_UNSUPPORTED",
            "retention target does not support pre-durable publication preparation",
        ))
    }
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
