//! A real competing record; never a fabricated State or unrelated DTO.
use super::*;
use crate::engine::indexes::{
    encrypted_build::competing_publication_record_for_test,
    generation_metadata::{add, record_clone_bytes},
};

impl EncryptedCommitCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn test_prepare_competing_publication(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        publication: &PlannedPublication<'_>,
        original: &PreparedIndexPublicationCommit,
    ) -> Result<(PreparedIndexPublicationCommit, MemoryReservation, String)> {
        let integration = integration_record(&original.record)?;
        let IntegrationOperation::PublishIndexGeneration { generation } = &integration.operation
        else {
            return Err(Error::InvalidInput("probe lost native publication".into()));
        };
        let memory = original.original_index_account();
        // Covers the cloned native generation and the observer's two responses
        // and trace. Envelope independently funds the second real record.
        let metadata = memory
            .reserve(add(record_clone_bytes(generation)?, 4096)?)
            .map_err(index_error)?;
        let envelope = IndexCommitEnvelope::reserve(
            memory,
            &integration.tenant_id,
            &integration.idempotency_key,
            integration
                .request_digest
                .as_deref()
                .expect("native digest"),
        )?;
        let original_trace = integration.audit.id.clone();
        let record = competing_publication_record_for_test(integration)?;
        let ticket = self.prepare_index_publication_commit(
            wal,
            storage,
            state,
            publication,
            record,
            envelope,
        )?;
        Ok((ticket, metadata, original_trace))
    }

    /// Test observer intentionally retains the actual outer artifact guard.
    /// Complete real WAL/Storage/State/active work so the old ticket must resolve
    /// Catalog ownership on replay, rather than destroying a committed artifact.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn test_commit_competing_publication_admission(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        prepared: PreparedIndexPublicationCommit,
    ) -> Result<ManagedWriteResponse> {
        self.require_healthy()?;
        let _planning = prepared._planning;
        let PreparedCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            ..
        } = prepared;
        let head = admission.commit_seq;
        self.commit_admission(wal, storage, state, admission, record, CommitFault::None)?;
        self.synchronize_active(state, active, head)?;
        self.integration_response(state, tenant, idempotency_key)
    }
}
