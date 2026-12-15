//! Governed contradiction lifecycle inside the encrypted transaction boundary.

use std::time::Duration;

use cognivium_common::Deadline;

use super::{EncryptedDatabaseRuntime, require_commit_owners};
use crate::engine::encrypted_index_commit::CommitFault;
use crate::engine::{Result, contradiction, governance_memory, hook_rules, now_millis};
use crate::model::{
    ContradictionStatus, ManagementResponse, OpenContradictionRequest, ResolveContradictionRequest,
};

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn open_contradiction(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &OpenContradictionRequest,
    ) -> Result<ManagementResponse> {
        self.open_contradiction_using(tenant, idempotency_key, request, CommitFault::None)
    }

    pub(in crate::engine) fn open_contradiction_using(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &OpenContradictionRequest,
        fault: CommitFault,
    ) -> Result<ManagementResponse> {
        contradiction::validate_open_contradiction_request(tenant, idempotency_key, request)?;
        let inner = self.lock()?;
        inner.coordinator.require_healthy()?;
        if let Some(response) = governance_memory::replay(
            &inner.transaction_memory,
            &inner.replayed.state,
            tenant,
            idempotency_key,
        )? {
            return Ok(response);
        }
        require_commit_owners(&inner)?;
        let deadline = Deadline::after(Duration::from_secs(30));
        let original_memory = inner.transaction_memory.clone();
        let planning = governance_memory::reserve(
            &original_memory,
            &inner.replayed.state,
            tenant,
            idempotency_key.len(),
            governance_memory::Input::Open(request),
        )?;
        let now = now_millis();
        let event = hook_rules::route_contradiction_outbox(
            &inner.replayed.state,
            tenant,
            ContradictionStatus::Open,
            deadline,
            now,
        )?;
        let record = contradiction::prepare_open_contradiction(
            &inner.replayed.state,
            tenant,
            idempotency_key,
            request,
            hook_rules::ManagementEventAdmission {
                committed_at: now,
                event,
            },
        )?;
        hook_rules::validate_management_outbox_route(&inner.replayed.state, &record)?;
        let owned = governance_memory::OwnedGovernanceRecord::new(record, deadline, planning);
        self.commit_governance(inner, owned, original_memory, fault)
    }

    pub(in crate::engine) fn resolve_contradiction(
        &self,
        tenant: &str,
        relation_id: &str,
        idempotency_key: &str,
        request: &ResolveContradictionRequest,
    ) -> Result<ManagementResponse> {
        self.resolve_contradiction_using(
            tenant,
            relation_id,
            idempotency_key,
            request,
            CommitFault::None,
        )
    }

    pub(in crate::engine) fn resolve_contradiction_using(
        &self,
        tenant: &str,
        relation_id: &str,
        idempotency_key: &str,
        request: &ResolveContradictionRequest,
        fault: CommitFault,
    ) -> Result<ManagementResponse> {
        contradiction::validate_resolve_contradiction_request(
            tenant,
            relation_id,
            idempotency_key,
            request,
        )?;
        let inner = self.lock()?;
        inner.coordinator.require_healthy()?;
        if let Some(response) = governance_memory::replay(
            &inner.transaction_memory,
            &inner.replayed.state,
            tenant,
            idempotency_key,
        )? {
            return Ok(response);
        }
        require_commit_owners(&inner)?;
        let deadline = Deadline::after(Duration::from_secs(30));
        let original_memory = inner.transaction_memory.clone();
        let planning = governance_memory::reserve(
            &original_memory,
            &inner.replayed.state,
            tenant,
            idempotency_key.len(),
            governance_memory::Input::Resolve(relation_id, request),
        )?;
        let now = now_millis();
        let event = hook_rules::route_contradiction_outbox(
            &inner.replayed.state,
            tenant,
            ContradictionStatus::Resolved,
            deadline,
            now,
        )?;
        let record = contradiction::prepare_resolve_contradiction(
            &inner.replayed.state,
            tenant,
            relation_id,
            idempotency_key,
            request,
            hook_rules::ManagementEventAdmission {
                committed_at: now,
                event,
            },
        )?;
        hook_rules::validate_management_outbox_route(&inner.replayed.state, &record)?;
        let owned = governance_memory::OwnedGovernanceRecord::new(record, deadline, planning);
        self.commit_governance(inner, owned, original_memory, fault)
    }
}
