//! Governed single-Claim transition inside the encrypted transaction boundary.

use std::time::Duration;

use cognivium_common::Deadline;
#[cfg(test)]
use cognivium_types::CommitSeq;

#[cfg(test)]
use super::Inner;
use super::{EncryptedDatabaseRuntime, require_commit_owners};
use crate::engine::encrypted_index_commit::CommitFault;
use crate::engine::{Result, governance_memory, hook_rules, knowledge, now_millis};
use crate::model::{ClaimTransitionRequest, ManagementResponse};
#[cfg(test)]
use crate::model::{DurableRecord, IntegrationRecord};

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn transition_claim(
        &self,
        tenant: &str,
        claim_id: &str,
        idempotency_key: &str,
        request: &ClaimTransitionRequest,
    ) -> Result<ManagementResponse> {
        self.transition_claim_using(
            tenant,
            claim_id,
            idempotency_key,
            request,
            CommitFault::None,
        )
    }

    pub(in crate::engine) fn transition_claim_using(
        &self,
        tenant: &str,
        claim_id: &str,
        idempotency_key: &str,
        request: &ClaimTransitionRequest,
        fault: CommitFault,
    ) -> Result<ManagementResponse> {
        knowledge::validate_claim_transition_request(tenant, idempotency_key, request)?;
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
            governance_memory::Input::Claim(claim_id, request),
        )?;
        let now = now_millis();
        let event = hook_rules::route_claim_transition_outbox(
            &inner.replayed.state,
            tenant,
            deadline,
            now,
        )?;
        let record = knowledge::prepare_claim_transition(
            &inner.replayed.state,
            tenant,
            claim_id,
            idempotency_key,
            request,
            hook_rules::ManagementEventAdmission {
                committed_at: now,
                event,
            },
        )?;
        let owned = governance_memory::OwnedGovernanceRecord::new(record, deadline, planning);
        self.commit_governance(inner, owned, original_memory, fault)
    }

    #[cfg(test)]
    pub(in crate::engine) fn test_commit_hook_rule(
        &self,
        record: IntegrationRecord,
    ) -> Result<cognivium_resource_api::ManagedWriteResponse> {
        let inner = self.lock()?;
        require_commit_owners(&inner)?;
        self.finish_storage_commit(inner, |inner| {
            let Inner {
                active,
                coordinator,
                transaction_memory,
                replayed,
                ..
            } = inner;
            coordinator.commit_hook_rule(
                &mut *replayed.wal.access()?,
                &replayed.storage,
                &mut replayed.state,
                active,
                transaction_memory,
                record,
                Deadline::after(Duration::from_secs(30)),
            )
        })
    }

    #[cfg(test)]
    pub(in crate::engine) fn test_management_record(
        &self,
        sequence: u64,
    ) -> Result<crate::model::ManagementRecord> {
        let inner = self.lock()?;
        let head = inner.replayed.state.commit_seq;
        let snapshot = crate::engine::authority::AuthorityRepository::capture_authority(
            inner.replayed.storage.as_ref(),
            head,
            sequence,
        )?;
        let mut record = None;
        snapshot.visit_durable_record_bytes(
            CommitSeq(sequence),
            4 * 1024 * 1024,
            Deadline::after(Duration::from_secs(30)),
            &mut |bytes| {
                if record.is_some() {
                    return Err(crate::engine::corrupt_message(
                        "duplicate encrypted management test record",
                    ));
                }
                let durable: DurableRecord = serde_json::from_slice(bytes)?;
                let DurableRecord::Management(value) = durable else {
                    return Err(crate::engine::corrupt_message(
                        "encrypted test record is not a management record",
                    ));
                };
                record = Some(*value);
                Ok(())
            },
        )?;
        record.ok_or_else(|| {
            crate::engine::corrupt_message("encrypted management test record is missing")
        })
    }
}
