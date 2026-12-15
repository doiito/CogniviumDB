//! Observe real Storage destruction with both native business owner types.
use super::*;
use crate::engine::{
    encrypted_index_commit::{CommitFault, OwnedBusinessRecord},
    memory_consolidation,
};
use crate::model::MemoryConsolidationRequest;
use std::sync::atomic::AtomicUsize;

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn test_memory_planning_drop(
        &self,
        request: &MemoryWriteRequest,
        planning: &SharedMemoryBudget,
        observed: Arc<AtomicUsize>,
    ) -> Result<ManagedWriteResponse> {
        let inner = self.lock()?;
        let deadline = Deadline::after(Duration::from_secs(30));
        let owner = encrypted_memory::reserve_upsert(planning, "tenant-a", "drop-probe", request)?;
        let id = request
            .id
            .clone()
            .unwrap_or_else(|| crate::engine::resource_id("tenant-a", "memory"));
        let committed_at = now_millis();
        let plan = memory_authority::plan_upsert(
            &inner.replayed.state,
            "tenant-a",
            id,
            request,
            next_sequence(&inner.replayed.state)?,
        )?;
        let event = hook_rules::route_memory_mutation_outbox(
            &inner.replayed.state,
            "tenant-a",
            &plan.operation,
            deadline,
            committed_at,
        )?;
        let record =
            encrypted_memory::into_record("tenant-a", "drop-probe", plan, committed_at, event)?;
        let owned = OwnedBusinessRecord::new(record, Some(owner), deadline);
        let prepared = inner
            .coordinator
            .prepare_memory_commit(
                &*inner.replayed.wal.access()?,
                &inner.replayed.storage,
                &inner.replayed.state,
                &inner.transaction_memory,
                owned,
            )?
            .test_observe_storage_drop(planning.clone(), observed);
        self.finish_storage_commit(inner, |inner| {
            let Inner {
                active,
                coordinator,
                replayed,
                ..
            } = inner;
            // A full WAL refuses the absent rotation authority before publication.
            coordinator.commit_prepared_business(
                &mut *replayed.wal.access()?,
                &replayed.storage,
                &mut replayed.state,
                active,
                prepared,
                CommitFault::None,
            )
        })
    }

    pub(in crate::engine) fn test_consolidation_planning_drop(
        &self,
        request: &MemoryConsolidationRequest,
        principal: &MemoryFeedbackPrincipal,
        observed: Arc<AtomicUsize>,
    ) -> Result<ManagedWriteResponse> {
        let started = Instant::now();
        let limit = memory_consolidation::bounded_consolidation_deadline(request.deadline_ms);
        let deadline = Deadline::at(started + limit);
        let committed_at = now_millis();
        let inner = self.lock()?;
        let admission = memory_consolidation::validate_memory_consolidation_request(
            request,
            principal,
            &self.consolidation_memory,
        )?;
        let plan = memory_consolidation::plan_memory_consolidation(
            &inner.replayed.state,
            "tenant-a",
            request,
            principal,
            committed_at,
            next_sequence(&inner.replayed.state)?,
            Some((started, limit)),
            admission,
        )?;
        let event = hook_rules::route_memory_consolidation_outbox(
            &inner.replayed.state,
            "tenant-a",
            deadline,
            committed_at,
        )?;
        let (record, owner) =
            plan.into_integration_record("tenant-a", "drop-probe", committed_at, event);
        let owned = OwnedBusinessRecord::new(record, owner, deadline);
        let prepared = inner
            .coordinator
            .prepare_consolidation_commit(
                &*inner.replayed.wal.access()?,
                &inner.replayed.storage,
                &inner.replayed.state,
                &inner.transaction_memory,
                owned,
                principal.actor_subject(),
            )?
            .test_observe_storage_drop(self.consolidation_memory.test_budget().clone(), observed);
        self.finish_storage_commit(inner, |inner| {
            let Inner {
                active,
                coordinator,
                replayed,
                ..
            } = inner;
            coordinator.commit_prepared_business(
                &mut *replayed.wal.access()?,
                &replayed.storage,
                &mut replayed.state,
                active,
                prepared,
                CommitFault::None,
            )
        })
    }
}
