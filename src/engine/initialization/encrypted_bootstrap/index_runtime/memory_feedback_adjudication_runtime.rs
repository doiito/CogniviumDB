//! Encrypted orchestration for append-only Memory feedback adjudication.

use std::time::{Duration, Instant};

use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_resource_api::ManagedWriteResponse;

use super::{
    EncryptedDatabaseRuntime, Inner, common_ready_head_locked, require_commit_owner_fields,
};
use crate::engine::encrypted_index_commit::{CommitFault, OwnedBusinessRecord};
use crate::engine::{
    Error, MemoryFeedbackPrincipal, Result, hook_rules, memory_feedback_adjudication,
    next_sequence, now_millis,
};
use crate::model::{
    EncryptedMemoryFeedbackAdjudicationSearchResponse, EncryptedMemoryFeedbackAdjudicationState,
    MemoryFeedbackAdjudicationRequest, MemoryFeedbackAdjudicationSearchRequest,
};

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn adjudicate_memory_feedback(
        &self,
        tenant: &str,
        idempotency_key: &str,
        feedback_id: &str,
        request: &MemoryFeedbackAdjudicationRequest,
        principal: &MemoryFeedbackPrincipal,
    ) -> Result<ManagedWriteResponse> {
        self.adjudicate_memory_feedback_inner(
            tenant,
            idempotency_key,
            feedback_id,
            request,
            principal,
            CommitFault::None,
        )
    }

    #[cfg(test)]
    pub(in crate::engine) fn adjudicate_memory_feedback_with_fault(
        &self,
        tenant: &str,
        idempotency_key: &str,
        feedback_id: &str,
        request: &MemoryFeedbackAdjudicationRequest,
        principal: &MemoryFeedbackPrincipal,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        self.adjudicate_memory_feedback_inner(
            tenant,
            idempotency_key,
            feedback_id,
            request,
            principal,
            fault,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn adjudicate_memory_feedback_inner(
        &self,
        tenant: &str,
        idempotency_key: &str,
        feedback_id: &str,
        request: &MemoryFeedbackAdjudicationRequest,
        principal: &MemoryFeedbackPrincipal,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        let started = Instant::now();
        let limit = Duration::from_millis(request.deadline_ms.clamp(1, 30_000));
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
        let prepared = memory_feedback_adjudication::prepare_request(
            tenant,
            idempotency_key,
            feedback_id,
            request,
            principal,
            Some(transaction_memory),
        )?;
        if let Some(response) = memory_feedback_adjudication::replay(
            &replayed.state,
            tenant,
            idempotency_key,
            prepared.request_digest(),
        )? {
            return Ok(response);
        }
        require_commit_owner_fields(active, replayed)?;
        let commit_seq = next_sequence(&replayed.state)?;
        let plan = memory_feedback_adjudication::plan(
            &replayed.state,
            tenant,
            feedback_id,
            request,
            principal,
            prepared,
            commit_seq,
        )?;
        let event = hook_rules::route_memory_feedback_adjudication_outbox(
            &replayed.state,
            tenant,
            deadline,
            committed_at,
        )?;
        let (record, planning_memory) =
            plan.into_integration_record(tenant, idempotency_key, committed_at, event);
        let owned = OwnedBusinessRecord::new(record, planning_memory, deadline);
        let original_memory = transaction_memory.clone();
        let prepared = inner.coordinator.prepare_adjudication_commit(
            &*replayed.wal.access()?,
            &replayed.storage,
            &replayed.state,
            &original_memory,
            owned,
        )?;
        self.commit_managed_business(inner, prepared, original_memory, fault)
    }

    pub(in crate::engine) fn memory_feedback_adjudication(
        &self,
        tenant: &str,
        feedback_id: &str,
        query_memory: &SharedMemoryBudget,
    ) -> Result<EncryptedMemoryFeedbackAdjudicationState> {
        let inner = self.lock()?;
        common_ready_head_locked(&inner)?;
        memory_feedback_adjudication::governed_current_state(
            &inner.replayed.state,
            tenant,
            feedback_id,
            query_memory,
        )
    }

    pub(in crate::engine) fn search_memory_feedback_adjudications(
        &self,
        tenant: &str,
        feedback_id: &str,
        request: &MemoryFeedbackAdjudicationSearchRequest,
        query_memory: &SharedMemoryBudget,
    ) -> Result<EncryptedMemoryFeedbackAdjudicationSearchResponse> {
        let inner = self.lock()?;
        common_ready_head_locked(&inner)?;
        memory_feedback_adjudication::governed_search(
            &inner.replayed.state,
            tenant,
            feedback_id,
            request,
            query_memory,
        )
    }
}
