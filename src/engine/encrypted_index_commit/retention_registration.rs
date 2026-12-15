//! A distinct None/Building ticket; no Some record or generic-management bypass.
use super::*;
use crate::engine::retention_catalog_admission::{self, CatalogAdmission};
use std::marker::PhantomData;

pub(in crate::engine) struct RetentionRegistrationContract;
pub(in crate::engine) struct RetentionRegistrationPlanning {
    original: SharedMemoryBudget,
    // Refund only after the ticket's actual record/Catalog/Storage is gone.
    _memory: MemoryReservation,
}
pub(in crate::engine) struct RetentionRegistrationOwner {
    catalog: Option<CatalogAdmission>,
    planning: RetentionRegistrationPlanning,
}
pub(in crate::engine) type PreparedRetentionRegistrationCommit =
    PreparedCommit<RetentionRegistrationContract, Deadline, RetentionRegistrationOwner>;

impl RetentionRegistrationPlanning {
    pub(in crate::engine) fn reserve(
        memory: &SharedMemoryBudget,
        key: &str,
        subject: &str,
    ) -> Result<Self> {
        let bytes = (2 * cognivium_retention_runtime::MAX_RETENTION_CONFIG_BYTES + 16 * 1024)
            .checked_add(std::mem::size_of::<IntegrationRecord>())
            .and_then(|n| n.checked_add(std::mem::size_of::<PreparedRetentionRegistrationCommit>()))
            .and_then(|n| n.checked_add(key.len().checked_mul(4)?))
            .and_then(|n| n.checked_add(subject.len().checked_mul(2)?))
            .ok_or_else(|| {
                Error::InvalidInput("Retention registration metadata size overflows".into())
            })?;
        Ok(Self {
            original: memory.clone(),
            _memory: memory.reserve(bytes).map_err(storage_error)?,
        })
    }
}

impl EncryptedCommitCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_retention_registration(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        record: IntegrationRecord,
        planning: RetentionRegistrationPlanning,
        deadline: Deadline,
    ) -> Result<PreparedRetentionRegistrationCommit> {
        let planning_owner = planning;
        let input = record;
        self.require_healthy()?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if !planning_owner.original.shares_account(memory)
            || input.tenant_id != "system"
            || input.format_version != 1
            || !input.supported_format_pair()
            || !matches!(&input.operation,IntegrationOperation::RegisterRetentionGeneration {generation}
                if generation.artifact.is_none() && generation.state==cognivium_retention_control_api::RetentionLifecycleState::Building)
        {
            return Err(Error::InvalidInput(
                "encrypted Retention registration requires its original None Building contract"
                    .into(),
            ));
        }
        validate_index_admin(&input.tenant_id, &input.idempotency_key)?;
        validate_request_digest(
            input
                .request_digest
                .as_deref()
                .ok_or_else(|| corrupt("registration digest missing"))?,
        )?;
        hook_rules::validate_record_stamp(state, &input)?;
        hook_rules::validate_business_outbox_route(state, &input)?;
        hook_rules::validate_trigger_audit(state, &input)?;
        let catalog = retention_catalog_admission::prepare(
            &state.catalog.retention_catalog,
            &input.operation,
            input.commit_seq,
        )?
        .ok_or_else(|| corrupt("registration Catalog ticket missing"))?;
        let tenant = input.tenant_id.clone();
        let idempotency_key = input.idempotency_key.clone();
        let record = DurableRecord::Integration(Box::new(input));
        let mut admission =
            self.prepare_durable_at_deadline(wal, storage, state, memory, &record, Some(deadline))?;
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
            _planning: RetentionRegistrationOwner {
                catalog: Some(catalog),
                planning: planning_owner,
            },
        })
    }

    pub(in crate::engine) fn validate_retention_registration(
        &self,
        state: &State,
        memory: &SharedMemoryBudget,
        prepared: &PreparedRetentionRegistrationCommit,
    ) -> Result<()> {
        self.require_healthy()?;
        prepared
            .deadline
            .check()
            .map_err(|_| Error::DeadlineExceeded)?;
        if state.commit_seq != prepared.original_head()
            || !prepared._planning.planning.original.shares_account(memory)
        {
            return Err(Error::Conflict(
                "Retention registration lost original parent/account".into(),
            ));
        }
        let record = integration_record(&prepared.record)?;
        prepared
            ._planning
            .catalog
            .as_ref()
            .ok_or_else(|| corrupt("registration lost Catalog owner"))?
            .validate_current(
                &state.catalog.retention_catalog,
                &record.operation,
                record.commit_seq,
            )
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_retention_registration(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        prepared: PreparedRetentionRegistrationCommit,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        self.require_healthy()?;
        if !matches!(prepared.admission.wal_append,WalAppend::Persisted(seq) if seq==prepared.admission.commit_seq)
        {
            return Err(self.fence(
                "ENCRYPTED_RETENTION_REGISTRATION_NOT_DURABLE",
                "registration requires its original durable WAL task",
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
        self.commit_admission_with_context(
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
        )?;
        self.synchronize_active(state, active, seq)?;
        self.integration_response(state, tenant, idempotency_key)
    }
}
impl PreparedRetentionRegistrationCommit {
    pub(in crate::engine) fn persist_original_wal(
        &mut self,
        wal: &mut EncryptedWalRuntime,
    ) -> Result<()> {
        self.persist_wal_admission(
            wal,
            "Retention registration is not admitted for original WAL",
        )
    }
}
