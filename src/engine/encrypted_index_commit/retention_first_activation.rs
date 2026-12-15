//! Only actual Ready/None prospective candidates may enter this final contract.
use super::*;
use crate::engine::retention_catalog_admission::{self, CatalogAdmission};
use crate::engine::retention_runtime::PreparedFirstActivationCandidate;
use cognivium_storage_local::EncryptedPublishedCommit;
use std::marker::PhantomData;

pub(in crate::engine) struct FirstActivationContract;
pub(in crate::engine) struct FirstActivationPlanning {
    account: SharedMemoryBudget,
    _memory: MemoryReservation,
}
pub(in crate::engine) struct FirstActivationOwner {
    catalog: Option<CatalogAdmission>,
    planning: FirstActivationPlanning,
}
pub(in crate::engine) type PreparedFirstActivationCommit =
    PreparedCommit<FirstActivationContract, Deadline, FirstActivationOwner>;

impl FirstActivationPlanning {
    pub(in crate::engine) fn reserve(
        memory: &SharedMemoryBudget,
        key: &str,
        subject: &str,
    ) -> Result<Self> {
        let bytes = (16 * 1024usize)
            .checked_add(size_of::<PreparedFirstActivationCommit>())
            .and_then(|n| n.checked_add(size_of::<PreparedFirstActivationCandidate>()))
            .and_then(|n| n.checked_add(key.len().checked_mul(4)?))
            .and_then(|n| n.checked_add(subject.len().checked_mul(2)?))
            .ok_or_else(stale)?;
        Ok(Self {
            account: memory.clone(),
            _memory: memory.reserve(bytes).map_err(storage_error)?,
        })
    }
}

impl EncryptedCommitCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_first_retention_activation(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        record: DurableRecord,
        candidate: &PreparedFirstActivationCandidate,
        planning: FirstActivationPlanning,
        deadline: Deadline,
    ) -> Result<PreparedFirstActivationCommit> {
        self.require_healthy()?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let input = integration_record(&record)?;
        if !planning.account.shares_account(memory)
            || self.retention.is_some()
            || input.tenant_id != "system"
            || input.format_version != 1
            || !input.supported_format_pair()
            || !matches!(&input.operation, IntegrationOperation::ActivateRetentionGeneration {activation}
                if activation.previous.is_none() && activation.commit_seq.0==input.commit_seq
                && activation.verified_through==activation.commit_seq)
        {
            return Err(stale());
        }
        candidate.require_record(&record)?;
        validate_index_admin(&input.tenant_id, &input.idempotency_key)?;
        validate_request_digest(input.request_digest.as_deref().ok_or_else(stale)?)?;
        // Artifact/provider work was off Engine. An ordinary commit may have
        // claimed this key since the initial replay check; reject under this
        // original final guard, before Catalog/Storage admission or WAL.
        if self
            .replay_for_request(
                state,
                &input.tenant_id,
                &input.idempotency_key,
                input.request_digest.as_deref().ok_or_else(stale)?,
            )?
            .is_some()
        {
            return Err(Error::Conflict(
                "first activation must replay before candidate construction".into(),
            ));
        }
        hook_rules::validate_record_stamp(state, input)?;
        hook_rules::validate_business_outbox_route(state, input)?;
        hook_rules::validate_trigger_audit(state, input)?;
        let catalog = retention_catalog_admission::prepare(
            &state.catalog.retention_catalog,
            &input.operation,
            input.commit_seq,
        )?
        .ok_or_else(stale)?;
        let tenant = input.tenant_id.clone();
        let idempotency_key = input.idempotency_key.clone();
        let mut admission =
            self.prepare_durable_at_deadline(wal, storage, state, memory, &record, Some(deadline))?;
        if admission.retention_delta.is_some() {
            return Err(stale());
        }
        admission.wal_append = WalAppend::Local {
            ready: None,
            deadline: Some(deadline),
        };
        Ok(PreparedCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            deadline,
            _contract: PhantomData,
            _planning: FirstActivationOwner {
                catalog: Some(catalog),
                planning,
            },
        })
    }

    pub(in crate::engine) fn validate_first_retention_activation(
        &self,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        prepared: &PreparedFirstActivationCommit,
    ) -> Result<()> {
        self.require_healthy()?;
        prepared
            .deadline
            .check()
            .map_err(|_| Error::DeadlineExceeded)?;
        self.validate_retention_before_wal(prepared, storage, state)?;
        if self.retention.is_some()
            || state.commit_seq != prepared.original_head()
            || storage.head().map_err(storage_error)?.0 != prepared.original_head()
            || !prepared._planning.planning.account.shares_account(memory)
            || !matches!(prepared.admission.storage, PreparedStorage::Admitted(_))
            || !matches!(prepared.admission.wal_append, WalAppend::Local { .. })
        {
            return Err(stale());
        }
        let record = integration_record(&prepared.record)?;
        prepared
            ._planning
            .catalog
            .as_ref()
            .ok_or_else(stale)?
            .validate_current(
                &state.catalog.retention_catalog,
                &record.operation,
                record.commit_seq,
            )
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_first_retention_activation<'a>(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        storage: &'a LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        prepared: PreparedFirstActivationCommit,
        visibility: &RetentionSwitchVisibilityPermit,
        held: &mut Option<EncryptedPublishedCommit<'a>>,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        self.require_durable_retention_switch(visibility)?;
        if self.retention.is_some()
            || held.is_some()
            || !matches!(prepared.admission.wal_append, WalAppend::Persisted(seq) if seq==prepared.admission.commit_seq)
        {
            return Err(self.fence(
                "ENCRYPTED_RETENTION_FIRST_NOT_DURABLE",
                "first activation requires its original durable contract",
            ));
        }
        let mut owner = prepared._planning;
        let PreparedCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            ..
        } = prepared;
        let seq = admission.commit_seq;
        self.commit_admission_with_publication(
            wal,
            storage,
            state,
            admission,
            CommitApplyContext {
                record,
                knowledge_predecessor: None,
                retention: Some(&mut owner.catalog),
            },
            fault,
            |write, receipt| {
                *held = Some(storage.publish_encrypted_commit_held(write, receipt)?);
                Ok(())
            },
        )?;
        self.synchronize_active(state, active, seq)?;
        self.integration_response(state, tenant, idempotency_key)
    }
}

impl PreparedFirstActivationCommit {
    pub(in crate::engine) fn persist_first_activation_wal(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        visibility: &mut RetentionSwitchVisibilityPermit,
    ) -> Result<()> {
        if !matches!(self.admission.storage, PreparedStorage::Admitted(_)) {
            return Err(stale());
        }
        let mode = std::mem::replace(&mut self.admission.wal_append, WalAppend::Consumed);
        let WalAppend::Local { ready, .. } = mode else {
            return Err(stale());
        };
        let seq = visibility.persist_original_wal(
            wal,
            self.original_head(),
            &self.admission.payload,
            ready,
            self.deadline,
        )?;
        if seq != self.admission.commit_seq {
            return Err(stale());
        }
        self.admission.wal_append = WalAppend::Persisted(seq);
        Ok(())
    }
}

fn stale() -> Error {
    Error::CodedConflict {
        code: "ENCRYPTED_RETENTION_FIRST_ACTIVATION".into(),
        message: "first activation lost its original Ready/None contract or account".into(),
    }
}
