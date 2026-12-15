//! Governed atomic Claim-batch transition inside the encrypted boundary.

use std::time::Duration;

use cognivium_common::Deadline;

use super::{EncryptedDatabaseRuntime, require_commit_owners};
use crate::engine::encrypted_index_commit::CommitFault;
use crate::engine::{Result, claim_batch_transition, governance_memory, hook_rules, now_millis};
use crate::model::{ClaimBatchTransitionRequest, ManagementResponse};

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn transition_claims_batch(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ClaimBatchTransitionRequest,
    ) -> Result<ManagementResponse> {
        self.transition_claims_batch_using(tenant, idempotency_key, request, CommitFault::None)
    }

    pub(in crate::engine) fn transition_claims_batch_using(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ClaimBatchTransitionRequest,
        fault: CommitFault,
    ) -> Result<ManagementResponse> {
        claim_batch_transition::validate_claim_batch_request(tenant, idempotency_key, request)?;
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
            governance_memory::Input::Batch(request),
        )?;
        let now = now_millis();
        let event = hook_rules::route_claim_batch_transition_outbox(
            &inner.replayed.state,
            tenant,
            deadline,
            now,
        )?;
        let record = claim_batch_transition::prepare_claim_batch_transition(
            &inner.replayed.config,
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
}
