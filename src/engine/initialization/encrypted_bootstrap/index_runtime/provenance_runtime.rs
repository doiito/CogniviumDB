//! Encrypted runtime-neutral provenance and execution receipt orchestration.

use std::time::Duration;

use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_resource_api::ManagedWriteResponse;

use super::{
    EncryptedDatabaseRuntime, Inner, common_ready_head_locked, require_commit_owner_fields,
};
use crate::engine::encrypted_index_commit::{CommitFault, OwnedBusinessRecord};
use crate::engine::{Result, hook_rules, next_sequence, now_millis, provenance_execution};
use crate::model::{
    EncryptedExecutionReceipt, EncryptedExternalProvenanceRef, ExecutionReceiptWriteRequest,
    ProvenanceWriteRequest,
};

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn register_provenance(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ProvenanceWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        self.register_provenance_inner(tenant, idempotency_key, request, CommitFault::None)
    }

    #[cfg(test)]
    pub(in crate::engine) fn register_provenance_with_fault(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ProvenanceWriteRequest,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        self.register_provenance_inner(tenant, idempotency_key, request, fault)
    }

    fn register_provenance_inner(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ProvenanceWriteRequest,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        let deadline = Deadline::after(Duration::from_secs(30));
        let committed_at = now_millis();
        let inner = self.lock_business_admission(Some(deadline))?;
        inner.coordinator.require_healthy()?;
        let Inner {
            active,
            transaction_memory,
            replayed,
            ..
        } = &*inner;
        let prepared = provenance_execution::prepare_provenance_request(
            tenant,
            idempotency_key,
            request,
            Some(transaction_memory),
        )?;
        if let Some(response) = provenance_execution::replay_provenance(
            &replayed.state,
            tenant,
            idempotency_key,
            prepared.request_digest(),
        )? {
            return Ok(response);
        }
        require_commit_owner_fields(active, replayed)?;
        let commit_seq = next_sequence(&replayed.state)?;
        let plan = provenance_execution::plan_provenance(
            &replayed.state,
            tenant,
            request,
            prepared,
            commit_seq,
        )?;
        let event = hook_rules::route_provenance_execution_outbox(
            &replayed.state,
            tenant,
            plan.operation(),
            deadline,
            committed_at,
        )?;
        let (record, planning_memory) =
            plan.into_integration_record(tenant, idempotency_key, committed_at, commit_seq, event);
        let owned = OwnedBusinessRecord::new(record, planning_memory, deadline);
        let original_memory = transaction_memory.clone();
        let prepared = inner.coordinator.prepare_provenance_execution_commit(
            &*replayed.wal.access()?,
            &replayed.storage,
            &replayed.state,
            &original_memory,
            owned,
        )?;
        self.commit_managed_business(inner, prepared, original_memory, fault)
    }

    pub(in crate::engine) fn record_execution(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ExecutionReceiptWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        self.record_execution_inner(tenant, idempotency_key, request, CommitFault::None)
    }

    #[cfg(test)]
    pub(in crate::engine) fn record_execution_with_fault(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ExecutionReceiptWriteRequest,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        self.record_execution_inner(tenant, idempotency_key, request, fault)
    }

    fn record_execution_inner(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ExecutionReceiptWriteRequest,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        let deadline = Deadline::after(Duration::from_secs(30));
        let committed_at = now_millis();
        let inner = self.lock_business_admission(Some(deadline))?;
        inner.coordinator.require_healthy()?;
        let Inner {
            active,
            transaction_memory,
            replayed,
            ..
        } = &*inner;
        let prepared = provenance_execution::prepare_execution_request(
            tenant,
            idempotency_key,
            request,
            Some(transaction_memory),
        )?;
        if let Some(response) = provenance_execution::replay_execution(
            &replayed.state,
            tenant,
            idempotency_key,
            prepared.request_digest(),
        )? {
            return Ok(response);
        }
        require_commit_owner_fields(active, replayed)?;
        let commit_seq = next_sequence(&replayed.state)?;
        let plan = provenance_execution::plan_execution(
            &replayed.state,
            tenant,
            request,
            prepared,
            commit_seq,
        )?;
        let event = hook_rules::route_provenance_execution_outbox(
            &replayed.state,
            tenant,
            plan.operation(),
            deadline,
            committed_at,
        )?;
        let (record, planning_memory) =
            plan.into_integration_record(tenant, idempotency_key, committed_at, commit_seq, event);
        let owned = OwnedBusinessRecord::new(record, planning_memory, deadline);
        let original_memory = transaction_memory.clone();
        let prepared = inner.coordinator.prepare_provenance_execution_commit(
            &*replayed.wal.access()?,
            &replayed.storage,
            &replayed.state,
            &original_memory,
            owned,
        )?;
        self.commit_managed_business(inner, prepared, original_memory, fault)
    }

    pub(in crate::engine) fn provenance_ref(
        &self,
        tenant: &str,
        id: &str,
        query_memory: &SharedMemoryBudget,
    ) -> Result<EncryptedExternalProvenanceRef> {
        let inner = self.lock()?;
        common_ready_head_locked(&inner)?;
        provenance_execution::governed_provenance_ref(
            &inner.replayed.state,
            tenant,
            id,
            query_memory,
        )
    }

    pub(in crate::engine) fn execution_receipt(
        &self,
        tenant: &str,
        id: &str,
        query_memory: &SharedMemoryBudget,
    ) -> Result<EncryptedExecutionReceipt> {
        let inner = self.lock()?;
        common_ready_head_locked(&inner)?;
        provenance_execution::governed_execution_receipt(
            &inner.replayed.state,
            tenant,
            id,
            query_memory,
        )
    }
}
