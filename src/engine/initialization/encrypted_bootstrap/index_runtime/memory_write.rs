//! Native Memory mutation and feedback planning with original owners.
use super::*;
use crate::engine::encrypted_index_commit::{CommitFault, OwnedBusinessRecord};

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn upsert_memory(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        self.upsert_memory_using(tenant, idempotency_key, request, CommitFault::None)
    }

    #[cfg(test)]
    pub(in crate::engine) fn upsert_memory_with_fault(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryWriteRequest,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        self.upsert_memory_using(tenant, idempotency_key, request, fault)
    }

    fn upsert_memory_using(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryWriteRequest,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        crate::engine::resources::validate_integration_identity(tenant, idempotency_key)?;
        let committed_at = now_millis();
        request
            .validate(committed_at)
            .map_err(crate::engine::persistence::resource_error)?;
        let inner = self.lock_business_admission(None)?;
        inner.coordinator.require_healthy()?;
        if let Some(response) =
            encrypted_memory::replay(&inner.replayed.state, tenant, idempotency_key)?
        {
            return Ok(response);
        }
        let deadline = Deadline::after(Duration::from_secs(30));
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        require_commit_owners(&inner)?;
        let original_memory = inner.transaction_memory.clone();
        let planning_memory =
            encrypted_memory::reserve_upsert(&original_memory, tenant, idempotency_key, request)?;
        let id = request
            .id
            .clone()
            .unwrap_or_else(|| crate::engine::resource_id(tenant, "memory"));
        let commit_seq = next_sequence(&inner.replayed.state)?;
        let plan =
            memory_authority::plan_upsert(&inner.replayed.state, tenant, id, request, commit_seq)?;
        let event = hook_rules::route_memory_mutation_outbox(
            &inner.replayed.state,
            tenant,
            &plan.operation,
            deadline,
            committed_at,
        )?;
        let record =
            encrypted_memory::into_record(tenant, idempotency_key, plan, committed_at, event)?;
        let owned = OwnedBusinessRecord::new(record, Some(planning_memory), deadline);
        let prepared = inner.coordinator.prepare_memory_commit(
            &*inner.replayed.wal.access()?,
            &inner.replayed.storage,
            &inner.replayed.state,
            &original_memory,
            owned,
        )?;
        self.commit_managed_business(inner, prepared, original_memory, fault)
    }

    pub(in crate::engine) fn record_memory_feedback(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryFeedbackWriteRequest,
        principal: &MemoryFeedbackPrincipal,
    ) -> Result<ManagedWriteResponse> {
        self.record_memory_feedback_using(
            tenant,
            idempotency_key,
            request,
            principal,
            CommitFault::None,
        )
    }

    #[cfg(test)]
    pub(in crate::engine) fn record_memory_feedback_with_fault(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryFeedbackWriteRequest,
        principal: &MemoryFeedbackPrincipal,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        self.record_memory_feedback_using(tenant, idempotency_key, request, principal, fault)
    }

    fn record_memory_feedback_using(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryFeedbackWriteRequest,
        principal: &MemoryFeedbackPrincipal,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        crate::engine::resources::validate_integration_identity(tenant, idempotency_key)?;
        let committed_at = now_millis();
        let deadline = Deadline::after(Duration::from_secs(30));
        let inner = self.lock_business_admission(Some(deadline))?;
        inner.coordinator.require_healthy()?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if let Some(response) =
            memory_feedback::feedback_replay(&inner.replayed.state, tenant, idempotency_key)?
        {
            return Ok(response);
        }
        require_commit_owners(&inner)?;
        let commit_seq = next_sequence(&inner.replayed.state)?;
        let plan = memory_feedback::plan_memory_feedback(
            &inner.replayed.state,
            tenant,
            request,
            principal,
            commit_seq,
            Some(&inner.transaction_memory),
        )?;
        let event = hook_rules::route_memory_feedback_outbox(
            &inner.replayed.state,
            tenant,
            deadline,
            committed_at,
        )?;
        let (record, planning_memory) =
            plan.into_integration_record(tenant, idempotency_key, committed_at, event);
        let owned = OwnedBusinessRecord::new(record, planning_memory, deadline);
        let original_memory = inner.transaction_memory.clone();
        let prepared = inner.coordinator.prepare_memory_feedback_commit(
            &*inner.replayed.wal.access()?,
            &inner.replayed.storage,
            &inner.replayed.state,
            &original_memory,
            owned,
        )?;
        self.commit_managed_business(inner, prepared, original_memory, fault)
    }

    pub(in crate::engine) fn delete_memory(
        &self,
        tenant: &str,
        id: &str,
        idempotency_key: &str,
        request: &DeleteRequest,
    ) -> Result<ManagedWriteResponse> {
        self.delete_memory_using(tenant, id, idempotency_key, request, CommitFault::None)
    }

    #[cfg(test)]
    pub(in crate::engine) fn delete_memory_with_fault(
        &self,
        tenant: &str,
        id: &str,
        idempotency_key: &str,
        request: &DeleteRequest,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        self.delete_memory_using(tenant, id, idempotency_key, request, fault)
    }

    fn delete_memory_using(
        &self,
        tenant: &str,
        id: &str,
        idempotency_key: &str,
        request: &DeleteRequest,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        crate::engine::resources::validate_integration_identity(tenant, idempotency_key)?;
        let committed_at = now_millis();
        let inner = self.lock_business_admission(None)?;
        inner.coordinator.require_healthy()?;
        if let Some(response) =
            encrypted_memory::replay(&inner.replayed.state, tenant, idempotency_key)?
        {
            return Ok(response);
        }
        let deadline = Deadline::after(Duration::from_secs(30));
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        require_commit_owners(&inner)?;
        let original_memory = inner.transaction_memory.clone();
        let planning_memory = encrypted_memory::reserve_delete(
            &original_memory,
            &inner.replayed.state,
            tenant,
            idempotency_key,
            id,
        )?;
        let commit_seq = next_sequence(&inner.replayed.state)?;
        let plan =
            memory_authority::plan_delete(&inner.replayed.state, tenant, id, request, commit_seq)?;
        let event = hook_rules::route_memory_mutation_outbox(
            &inner.replayed.state,
            tenant,
            &plan.operation,
            deadline,
            committed_at,
        )?;
        let record =
            encrypted_memory::into_record(tenant, idempotency_key, plan, committed_at, event)?;
        let owned = OwnedBusinessRecord::new(record, Some(planning_memory), deadline);
        let prepared = inner.coordinator.prepare_memory_commit(
            &*inner.replayed.wal.access()?,
            &inner.replayed.storage,
            &inner.replayed.state,
            &original_memory,
            owned,
        )?;
        self.commit_managed_business(inner, prepared, original_memory, fault)
    }
}
