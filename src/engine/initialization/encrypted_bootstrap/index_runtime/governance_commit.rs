//! Keep the original governance record, charge and clock across the handoff.
use super::*;
use crate::engine::{
    encrypted_index_commit::{CommitFault, PreparedGovernanceCommit},
    governance_memory::OwnedGovernanceRecord,
};
use std::ops::ControlFlow;

impl EncryptedDatabaseRuntime {
    #[cfg(test)]
    pub(in crate::engine) fn test_governance_rejects_specialized_operation(
        &self,
        claim_id: &str,
        operation: crate::model::ManagementOperation,
    ) -> Result<()> {
        let inner = self.lock()?;
        require_commit_owners(&inner)?;
        let deadline = Deadline::after(Duration::from_secs(30));
        let request = crate::model::ClaimTransitionRequest {
            expected_system_from: 1,
            new_status: crate::model::ClaimStatus::Contested,
            superseded_by: None,
            actor: "negative-factory".into(),
            reason: "r".repeat(65536),
        };
        let planning = crate::engine::governance_memory::reserve(
            &inner.transaction_memory,
            &inner.replayed.state,
            "tenant-a",
            "reject-specialized".len(),
            crate::engine::governance_memory::Input::Claim(claim_id, &request),
        )?;
        let mut record = knowledge::prepare_claim_transition(
            &inner.replayed.state,
            "tenant-a",
            claim_id,
            "reject-specialized",
            &request,
            hook_rules::ManagementEventAdmission {
                committed_at: now_millis(),
                event: None,
            },
        )?;
        // Mutate the actual parent-funded native record into an adversarial
        // specialized operation. No alternative WAL path or replacement owner.
        record.operation = operation;
        let owned = OwnedGovernanceRecord::new(record, deadline, planning);
        inner
            .coordinator
            .prepare_governance_commit(
                &*inner.replayed.wal.access()?,
                &inner.replayed.storage,
                &inner.replayed.state,
                &inner.transaction_memory,
                owned,
            )
            .map(|_| ())
    }

    pub(super) fn commit_governance<'a>(
        &'a self,
        inner: MutexGuard<'a, Inner>,
        owned: OwnedGovernanceRecord,
        original_memory: SharedMemoryBudget,
        fault: CommitFault,
    ) -> Result<ManagementResponse> {
        let prepared: PreparedGovernanceCommit = match inner.coordinator.prepare_governance_commit(
            &*inner.replayed.wal.access()?,
            &inner.replayed.storage,
            &inner.replayed.state,
            &original_memory,
            owned,
        )? {
            ControlFlow::Break(response) => return Ok(response),
            ControlFlow::Continue(prepared) => prepared,
        };
        #[cfg(test)]
        prepared.test_observe_governance_clock();
        #[cfg(test)]
        let prepared = prepared.test_drop_if_armed_governance(&original_memory)?;
        let (inner, prepared) = self.resume_owned_plan(inner, prepared, &original_memory)?;
        let (inner, prepared, mut task) =
            self.persist_owned_wal(inner, prepared, &original_memory, |prepared, wal| {
                prepared.persist_original_wal(wal)
            })?;
        self.finish_storage_commit(inner, move |inner| {
            let Inner {
                active,
                coordinator,
                replayed,
                ..
            } = inner;
            let result = task.complete(&replayed.wal, |wal| {
                coordinator.commit_prepared_governance(
                    wal,
                    &replayed.storage,
                    &mut replayed.state,
                    active,
                    prepared,
                    fault,
                )
            });
            drop(task);
            result
        })
    }
}
