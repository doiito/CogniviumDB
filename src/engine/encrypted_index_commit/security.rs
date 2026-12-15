//! Pre-WAL object-security ownership for encrypted durable commits.

use super::*;

#[cfg(test)]
mod ownership_probe;

mod policy;

#[derive(Debug, Default)]
pub(super) struct DurableAdmission {
    policy: Option<crate::engine::object_policy::SecurityAdmission>,
    resource_write: Option<crate::engine::object_policy::ResourceWriteAdmission>,
    history_link: Option<crate::engine::authority::SecurityHistoryLink>,
}

impl DurableAdmission {
    pub(super) fn prepare(state: &State, record: &DurableRecord) -> Result<Self> {
        let DurableRecord::Integration(record) = record else {
            return Ok(Self::default());
        };
        let policy =
            crate::engine::object_policy::prepare_admission(&state.object_policies, record)?;
        let history_link = policy
            .as_ref()
            .map(|admission| admission.history_link(&record.tenant_id))
            .transpose()?;
        let resource_write = matches!(
            record.operation,
            IntegrationOperation::WriteAuthorizedResource { .. }
        )
        .then(|| state.object_policies.prepare_resource_write(record))
        .transpose()?;
        if policy.is_some() && resource_write.is_some() {
            return Err(corrupt(
                "encrypted record requires conflicting security admissions",
            ));
        }
        Ok(Self {
            policy,
            resource_write,
            history_link,
        })
    }

    pub(super) fn reserve_history_memory(
        &self,
        memory: &SharedMemoryBudget,
    ) -> Result<Option<MemoryReservation>> {
        self.history_link
            .map(|_| memory.reserve(4096).map_err(storage_error))
            .transpose()
    }

    pub(super) fn append_history(
        &self,
        record: &DurableRecord,
        authority: &dyn crate::engine::authority::AuthorityReadSnapshot,
        batch: &mut cognivium_storage_api::MutationBatch,
    ) -> Result<()> {
        let Some(link) = self.history_link else {
            return Ok(());
        };
        let mut source = authority.projection_source()?;
        source.append_record(record)?;
        crate::engine::authority::append_security_history(batch, link, Some(source.digest()))
    }

    pub(super) fn into_apply(
        self,
    ) -> (
        Option<crate::engine::object_policy::SecurityAdmission>,
        Option<crate::engine::object_policy::ResourceWriteAdmission>,
    ) {
        (self.policy, self.resource_write)
    }
}

impl EncryptedCommitCoordinator {
    /// Internal durable tail for a typed authenticated Resource plan. The
    /// live identity is revalidated after complete pre-WAL admission.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_authenticated_resource(
        &self,
        wal_owner: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        record: IntegrationRecord,
        planning: MemoryReservation,
        deadline: Deadline,
    ) -> Result<PreparedResourceCommit> {
        // Put both moved parameters in local drop order before any rejection.
        let planning_owner = planning;
        let input = record;
        self.require_healthy()?;
        if !matches!(
            input.operation,
            IntegrationOperation::CreateLabeledResource { .. }
                | IntegrationOperation::WriteAuthorizedResource { .. }
        ) {
            return Err(Error::InvalidInput(
                "encrypted authenticated Resource commit requires a typed write".into(),
            ));
        }
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        hook_rules::validate_record_stamp(state, &input)?;
        hook_rules::validate_business_outbox_route(state, &input)?;
        hook_rules::validate_trigger_audit(state, &input)?;
        let tenant = input.tenant_id.clone();
        let idempotency_key = input.idempotency_key.clone();
        let record = DurableRecord::Integration(Box::new(input));
        let mut admission = self.prepare_durable(wal_owner, storage, state, memory, &record)?;
        admission.wal_append = WalAppend::Local {
            ready: None,
            deadline: Some(deadline),
        };
        Ok(PreparedResourceCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            deadline,
            _contract: std::marker::PhantomData,
            _planning: planning_owner,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_prepared_authenticated_resource(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        prepared: PreparedResourceCommit,
        identity: &dyn crate::engine::QueryIdentityVerifier,
        source: &crate::engine::encrypted_resource_write::control::EncryptedResourceWriteContext<
            '_,
        >,
        deadline: Deadline,
    ) -> Result<ManagedWriteResponse> {
        self.require_healthy()?;
        let deadline = prepared.deadline.min(deadline);
        if state.commit_seq != prepared.original_head()
            || wal_owner.head() != state.commit_seq
            || storage.head().map_err(storage_error)?.0 != state.commit_seq
        {
            return Err(Error::Backpressure {
                code: "ENCRYPTED_RESOURCE_PLAN_STALE".into(),
                message: "encrypted Resource original commit parent changed".into(),
            });
        }
        // Bind the owner before its data so errors and unwind destroy the
        // candidate/record before refunding their original planning charge.
        let _planning = prepared._planning;
        let PreparedResourceCommit {
            admission,
            record: durable,
            tenant,
            idempotency_key,
            ..
        } = prepared;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        identity.verify(deadline)?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        #[cfg(test)]
        crate::engine::encrypted_resource_write::control::pre_wal();
        let transition = match &durable {
            DurableRecord::Integration(record) => admission
                .security
                .policy
                .as_ref()
                .and_then(|policy| policy.neutral_transition(record)),
            _ => None,
        };
        let extension = source.prepare_extension(state, transition, deadline)?;
        #[cfg(test)]
        crate::engine::encrypted_resource_write::control::pending();
        identity.verify(deadline)?;
        source.verify(state, deadline)?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let commit_seq = admission.commit_seq;
        self.commit_admission(
            wal_owner,
            storage,
            state,
            admission,
            durable,
            CommitFault::None,
        )?;
        self.synchronize_active(state, active, commit_seq)?;
        if let Some(extension) = extension {
            #[cfg(test)]
            crate::engine::encrypted_resource_write::control::post_commit();
            if let Err(_error) = source.confirm(state, extension) {
                #[cfg(test)]
                eprintln!("encrypted Resource neutral confirmation failed: {_error:?}");
                return Err(self.fence(
                    "OBJECT_SECURITY_NEUTRAL_CONFIRM",
                    "durable encrypted Resource creation requires authenticated reopen after security proof confirmation",
                ));
            }
        }
        self.integration_response(state, tenant, idempotency_key)
    }

    /// Test-only raw security tail. Product callers must use a typed planner.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn test_commit_security_transaction(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        memory: &SharedMemoryBudget,
        record: IntegrationRecord,
    ) -> Result<ManagedWriteResponse> {
        self.require_healthy()?;
        if !record.operation.is_security_transaction() {
            return Err(Error::InvalidInput(
                "encrypted security commit requires an object-security transaction".into(),
            ));
        }
        hook_rules::validate_record_stamp(state, &record)?;
        hook_rules::validate_business_outbox_route(state, &record)?;
        hook_rules::validate_trigger_audit(state, &record)?;
        let tenant = record.tenant_id.clone();
        let idempotency_key = record.idempotency_key.clone();
        let durable = DurableRecord::Integration(Box::new(record));
        let admission = self.prepare_durable(wal_owner, storage, state, memory, &durable)?;
        let commit_seq = admission.commit_seq;
        self.commit_admission(
            wal_owner,
            storage,
            state,
            admission,
            durable,
            CommitFault::None,
        )?;
        self.synchronize_active(state, active, commit_seq)?;
        self.integration_response(state, tenant, idempotency_key)
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn test_commit_integration(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        memory: &SharedMemoryBudget,
        record: IntegrationRecord,
    ) -> Result<ManagedWriteResponse> {
        self.require_healthy()?;
        hook_rules::validate_record_stamp(state, &record)?;
        hook_rules::validate_business_outbox_route(state, &record)?;
        hook_rules::validate_trigger_audit(state, &record)?;
        let tenant = record.tenant_id.clone();
        let idempotency_key = record.idempotency_key.clone();
        let durable = DurableRecord::Integration(Box::new(record));
        let admission = self.prepare_durable(wal_owner, storage, state, memory, &durable)?;
        let commit_seq = admission.commit_seq;
        self.commit_admission(
            wal_owner,
            storage,
            state,
            admission,
            durable,
            CommitFault::None,
        )?;
        self.synchronize_active(state, active, commit_seq)?;
        self.integration_response(state, tenant, idempotency_key)
    }
}
