//! Typed management planning retains its original owner across external keys.
use super::*;
use crate::engine::object_policy::OwnedPolicyIntegrationRecord;

impl EncryptedCommitCoordinator {
    pub(in crate::engine) fn prepare_security_commit(
        &self,
        wal_owner: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: OwnedPolicyIntegrationRecord,
    ) -> Result<PreparedSecurityCommit> {
        let parts = owned.into_parts();
        // The owner is bound before the moved data on every rejection path.
        let planning = parts.2;
        let input = parts.0;
        let deadline = parts.1;
        self.require_healthy()?;
        match input.operation {
            IntegrationOperation::PublishObjectPolicy { .. }
            | IntegrationOperation::PublishLinkedObjectPolicy { .. }
            | IntegrationOperation::BindObjectSecurityAnchor { .. } => {
                deadline.check().map_err(|_| Error::DeadlineExceeded)?;
                hook_rules::validate_record_stamp(state, &input)?;
                hook_rules::validate_business_outbox_route(state, &input)?;
                hook_rules::validate_trigger_audit(state, &input)?;
            }
            // Preserve the original Hook tail's validation/deadline order.
            IntegrationOperation::PublishHookRule { .. } => {}
            _ => {
                return Err(Error::InvalidInput(
                    "encrypted security commit requires its typed management planner".into(),
                ));
            }
        }
        let tenant = input.tenant_id.clone();
        let idempotency_key = input.idempotency_key.clone();
        let record = DurableRecord::Integration(Box::new(input));
        let mut admission = self.prepare_durable(wal_owner, storage, state, memory, &record)?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        admission.wal_append = WalAppend::Local {
            ready: None,
            deadline: Some(deadline),
        };
        Ok(PreparedSecurityCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            deadline,
            _contract: std::marker::PhantomData,
            _planning: planning,
        })
    }

    pub(in crate::engine) fn commit_prepared_security(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        prepared: PreparedSecurityCommit,
    ) -> Result<ManagedWriteResponse> {
        self.require_healthy()?;
        if state.commit_seq != prepared.original_head()
            || wal_owner.head() != state.commit_seq
            || storage.head().map_err(storage_error)?.0 != state.commit_seq
        {
            return Err(Error::Backpressure {
                code: "ENCRYPTED_SECURITY_PLAN_STALE".into(),
                message: "encrypted management original commit parent changed".into(),
            });
        }
        let deadline = prepared.deadline;
        let _planning = prepared._planning;
        let PreparedSecurityCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            ..
        } = prepared;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let commit_seq = admission.commit_seq;
        self.commit_admission(
            wal_owner,
            storage,
            state,
            admission,
            record,
            CommitFault::None,
        )?;
        self.synchronize_active(state, active, commit_seq)?;
        self.integration_response(state, tenant, idempotency_key)
    }
}
