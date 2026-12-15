//! Native Retention ownership; the common Admission has no Retention payload.
use super::*;
use crate::engine::initialization::{
    DurableRetentionWal, ReservedRetentionWal, RetentionRootCommit,
};
use crate::engine::retention_catalog_admission::{self, CatalogAdmission};
use crate::engine::retention_runtime::encrypted_publication::{
    self, OwnedRetentionPublicationRecord, PlannedRetentionPublication,
    RetentionPublicationPlanning,
};
use cognivium_index_artifact_local::EncryptedLocalArtifactStore;
use std::marker::PhantomData;

pub(in crate::engine) struct RetentionGenerationContract;
pub(in crate::engine) struct RetentionGenerationOwner {
    catalog: Option<CatalogAdmission>,
    root: Option<RetentionRootCommit>,
    // All record/Catalog/root fields end before the last metadata charge.
    planning: RetentionPublicationPlanning,
}
pub(in crate::engine) type PreparedRetentionGenerationCommit =
    PreparedCommit<RetentionGenerationContract, Deadline, RetentionGenerationOwner>;

pub(in crate::engine) struct RetentionPreparedAdmissions {
    admission: Admission,
    catalog: CatalogAdmission,
}

impl RetentionPreparedAdmissions {
    /// Runtime finishes all fallible admissions under Engine, then moves these
    /// actual owners into the dedicated ticket after dropping that guard.
    pub(in crate::engine) fn into_ticket(
        self,
        owned: OwnedRetentionPublicationRecord,
        root: RetentionRootCommit,
    ) -> Result<PreparedRetentionGenerationCommit> {
        owned.validate_fee()?;
        let integration = integration_record(&owned.record).expect("validated Retention record");
        Ok(PreparedCommit {
            admission: self.admission,
            tenant: integration.tenant_id.clone(),
            idempotency_key: integration.idempotency_key.clone(),
            deadline: root.original_deadline(),
            record: owned.record,
            _contract: PhantomData,
            _planning: RetentionGenerationOwner {
                catalog: Some(self.catalog),
                root: Some(root),
                planning: owned.planning,
            },
        })
    }
}

impl EncryptedCommitCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_retention_generation_admissions(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        owned: &OwnedRetentionPublicationRecord,
        publication: &PlannedRetentionPublication<'_>,
        source: &EncryptedLocalArtifactStore,
        deadline: Deadline,
    ) -> Result<RetentionPreparedAdmissions> {
        self.require_healthy()?;
        owned.validate_fee()?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if !owned.planning.account().shares_account(memory) {
            return Err(stale());
        }
        publication.validate_original(&owned.planning, source)?;
        let integration = integration_record(&owned.record)?;
        validate_index_admin(&integration.tenant_id, &integration.idempotency_key)?;
        validate_request_digest(
            integration
                .request_digest
                .as_deref()
                .ok_or_else(|| corrupt("Retention request digest missing"))?,
        )?;
        encrypted_publication::validate_receipt(
            encrypted_publication::generation(&owned.record)?,
            publication.receipt(),
        )?;
        hook_rules::validate_record_stamp(state, integration)?;
        hook_rules::validate_business_outbox_route(state, integration)?;
        hook_rules::validate_trigger_audit(state, integration)?;
        let catalog = retention_catalog_admission::prepare(
            &state.catalog.retention_catalog,
            &integration.operation,
            integration.commit_seq,
        )?
        .ok_or_else(|| corrupt("Retention operation has no Catalog admission"))?;
        let mut admission = self.prepare_durable_at_deadline(
            wal,
            storage,
            state,
            memory,
            &owned.record,
            Some(deadline),
        )?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        admission.wal_append = WalAppend::Local {
            ready: None,
            deadline: Some(deadline),
        };
        Ok(RetentionPreparedAdmissions { admission, catalog })
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn validate_retention_generation_ticket(
        &self,
        storage: &LocalStorage,
        state: &State,
        memory: &SharedMemoryBudget,
        publication: &PlannedRetentionPublication<'_>,
        source: &EncryptedLocalArtifactStore,
        prepared: &PreparedRetentionGenerationCommit,
    ) -> Result<()> {
        self.require_healthy()?;
        prepared
            .deadline
            .check()
            .map_err(|_| Error::DeadlineExceeded)?;
        self.validate_retention_before_wal(prepared, storage, state)?;
        if !prepared._planning.planning.account().shares_account(memory)
            || state.commit_seq != prepared.original_head()
            || storage.head().map_err(storage_error)?.0 != prepared.original_head()
        {
            return Err(stale());
        }
        publication.validate_original(&prepared._planning.planning, source)?;
        encrypted_publication::validate_receipt(
            encrypted_publication::generation(&prepared.record)?,
            publication.receipt(),
        )?;
        let integration = integration_record(&prepared.record)?;
        prepared
            ._planning
            .catalog
            .as_ref()
            .ok_or_else(|| corrupt("Retention lost original Catalog ticket"))?
            .validate_current(
                &state.catalog.retention_catalog,
                &integration.operation,
                integration.commit_seq,
            )?;
        if !matches!(prepared.admission.storage, PreparedStorage::Admitted(_))
            || !matches!(prepared.admission.wal_append, WalAppend::Local { .. })
        {
            return Err(stale());
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_retention_generation_ticket(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        prepared: PreparedRetentionGenerationCommit,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        self.require_healthy()?;
        if !matches!(prepared.admission.wal_append, WalAppend::Persisted(seq) if seq == prepared.admission.commit_seq)
            || prepared._planning.root.is_some()
        {
            return Err(self.fence(
                "ENCRYPTED_RETENTION_NOT_DURABLE",
                "Retention final apply requires the original durable root-bound WAL",
            ));
        }
        // No deadline or old-head check: the original DurableWal task alone
        // invokes this final consumer after physical persistence succeeded.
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

impl PreparedRetentionGenerationCommit {
    #[cfg(test)]
    pub(in crate::engine) fn clear_catalog_for_test(&mut self) {
        self._planning.catalog.take();
    }
    #[cfg(test)]
    pub(in crate::engine) fn use_foreign_catalog_for_test(
        &mut self,
        parent: &SharedMemoryBudget,
    ) -> Result<()> {
        let catalog = cognivium_retention_catalog::RetentionCatalog::with_memory(parent)
            .map_err(crate::engine::retention_runtime::runtime_error)?;
        let record = integration_record(&self.record)?;
        self._planning.catalog =
            retention_catalog_admission::prepare(&catalog, &record.operation, record.commit_seq)?;
        Ok(())
    }
    pub(in crate::engine) fn record(&self) -> &DurableRecord {
        &self.record
    }
    pub(in crate::engine) fn root(&self) -> Result<&RetentionRootCommit> {
        self._planning.root.as_ref().ok_or_else(stale)
    }
    pub(in crate::engine) fn payload(&self) -> &[u8] {
        &self.admission.payload
    }
    pub(in crate::engine) fn take_root(&mut self) -> Result<RetentionRootCommit> {
        self._planning.root.take().ok_or_else(stale)
    }
    pub(in crate::engine) fn request_identity(&self) -> Result<(&str, &str, &str)> {
        let record = integration_record(&self.record)?;
        Ok((
            &record.tenant_id,
            &record.idempotency_key,
            record.request_digest.as_deref().ok_or_else(stale)?,
        ))
    }
    pub(in crate::engine) fn detach_for_rotation(&mut self, storage: &LocalStorage) -> Result<()> {
        let current = std::mem::replace(&mut self.admission.storage, PreparedStorage::Refused);
        self.admission.storage = current.detach(storage, Some(self.deadline))?;
        Ok(())
    }
    pub(in crate::engine) fn reattach_after_rotation(
        &mut self,
        storage: &LocalStorage,
        ready: cognivium_wal::AuthenticatedEncryptedWalFreeze,
    ) -> Result<()> {
        let current = std::mem::replace(&mut self.admission.storage, PreparedStorage::Refused);
        self.admission.storage = current.reattach(storage, Some(self.deadline))?;
        self.admission.wal_append = WalAppend::Local {
            ready: Some(Box::new(ready)),
            deadline: Some(self.deadline),
        };
        Ok(())
    }
    pub(in crate::engine) fn persist_root_bound_wal(
        &mut self,
        reserved: ReservedRetentionWal,
    ) -> Result<DurableRetentionWal> {
        if !matches!(self.admission.storage, PreparedStorage::Admitted(_)) {
            return Err(stale());
        }
        if let Some(delta) = &self.admission.retention_delta {
            delta.require_prepared()?;
        }
        let mode = std::mem::replace(&mut self.admission.wal_append, WalAppend::Consumed);
        let WalAppend::Local { ready, .. } = mode else {
            return Err(stale());
        };
        let durable = reserved.persist(&self.admission.payload, ready)?;
        self.admission.wal_append = WalAppend::Persisted(self.admission.commit_seq);
        if let Some(delta) = &mut self.admission.retention_delta {
            delta.mark_durable(&self.record)?;
        }
        Ok(durable)
    }
}

fn stale() -> Error {
    Error::Backpressure {
        code: "ENCRYPTED_RETENTION_COMMIT_STALE".into(),
        message: "Retention original account, parent or admitted ticket changed".into(),
    }
}
