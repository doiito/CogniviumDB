//! Encrypted Memory consolidation orchestration.
//!
//! The parent runtime continues to own the transaction lock, commit
//! coordinator, active indexes, and resource budgets. This module keeps the
//! operation-specific validation, planning, and read path cohesive without
//! creating another ownership boundary.

use std::time::Instant;

use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_resource_api::ManagedWriteResponse;

use super::{
    EncryptedDatabaseRuntime, Inner, common_ready_head_locked, require_commit_owner_fields,
};
use crate::engine::encrypted_index_commit::{CommitFault, OwnedBusinessRecord};
use crate::engine::{
    Error, MemoryFeedbackPrincipal, Result, hook_rules, memory_consolidation, next_sequence,
    now_millis,
};
use crate::model::{EncryptedMemoryConsolidationRecord, MemoryConsolidationRequest};

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn consolidate_memory(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryConsolidationRequest,
        principal: &MemoryFeedbackPrincipal,
    ) -> Result<ManagedWriteResponse> {
        self.consolidate_memory_inner(
            tenant,
            idempotency_key,
            request,
            principal,
            CommitFault::None,
        )
    }

    #[cfg(test)]
    pub(in crate::engine) fn consolidate_memory_with_fault(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryConsolidationRequest,
        principal: &MemoryFeedbackPrincipal,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        self.consolidate_memory_inner(tenant, idempotency_key, request, principal, fault)
    }

    fn consolidate_memory_inner(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryConsolidationRequest,
        principal: &MemoryFeedbackPrincipal,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        crate::engine::resources::validate_integration_identity(tenant, idempotency_key)?;
        let started = Instant::now();
        let limit = memory_consolidation::bounded_consolidation_deadline(request.deadline_ms);
        let deadline = Deadline::at(started + limit);
        let committed_at = now_millis();
        let inner = self.lock_business_admission(Some(deadline))?;
        inner.coordinator.require_healthy()?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let Inner {
            active,
            transaction_memory,
            replayed,
            ..
        } = &*inner;
        let planning_memory = memory_consolidation::validate_memory_consolidation_request(
            request,
            principal,
            &self.consolidation_memory,
        )?;
        if let Some(response) = memory_consolidation::consolidation_replay(
            &replayed.state,
            tenant,
            idempotency_key,
            request,
        )? {
            return Ok(response);
        }
        require_commit_owner_fields(active, replayed)?;
        let commit_seq = next_sequence(&replayed.state)?;
        let plan = memory_consolidation::plan_memory_consolidation(
            &replayed.state,
            tenant,
            request,
            principal,
            committed_at,
            commit_seq,
            Some((started, limit)),
            planning_memory,
        )?;
        let event = hook_rules::route_memory_consolidation_outbox(
            &replayed.state,
            tenant,
            deadline,
            committed_at,
        )?;
        let (record, planning_memory) =
            plan.into_integration_record(tenant, idempotency_key, committed_at, event);
        let owned = OwnedBusinessRecord::new(record, planning_memory, deadline);
        let original_memory = transaction_memory.clone();
        let prepared = inner.coordinator.prepare_consolidation_commit(
            &*replayed.wal.access()?,
            &replayed.storage,
            &replayed.state,
            &original_memory,
            owned,
            principal.actor_subject(),
        )?;
        self.commit_managed_business(inner, prepared, original_memory, fault)
    }

    pub(in crate::engine) fn memory_consolidation(
        &self,
        tenant: &str,
        id: &str,
        query_memory: &SharedMemoryBudget,
    ) -> Result<EncryptedMemoryConsolidationRecord> {
        let inner = self.lock()?;
        common_ready_head_locked(&inner)?;
        memory_consolidation::governed_memory_consolidation(
            &inner.replayed.state,
            tenant,
            id,
            query_memory,
        )
    }
}
