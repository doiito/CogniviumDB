//! A real competing durable record, preserving the original detached ticket.
use super::*;
use crate::engine::indexes::generation_metadata::{add, allocation, digest, mul, string};
use std::mem::size_of;

impl EncryptedCommitCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn test_prepare_competing_rebinding<O: Clone>(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        active: &EncryptedActiveIndexSet,
        publication: &PreparedEncryptedArtifactReencryption<'_>,
        original: &PreparedIndexRebindingCommit<O>,
    ) -> Result<(PreparedIndexRebindingCommit<O>, MemoryReservation, String)> {
        let integration = integration_record(&original.record)?;
        let rebinding = artifact_rebinding_payload(integration)?;
        let memory = original.original_index_account();
        // Envelope funds the second Integration/Audit/Outbox and identity.
        // This separate original-account admission funds the operation/swap
        // copies and observer's responses/trace before any actual clone.
        let mut bytes = add(allocation(size_of::<PreparedActiveRebinding>())?, 8192)?;
        bytes = add(bytes, mul(string(rebinding.index_id.as_str())?, 4)?)?;
        for value in [
            &rebinding.logical_manifest_digest,
            &rebinding.expected_encryption.encrypted_manifest_digest,
            &rebinding.replacement_encryption.encrypted_manifest_digest,
        ] {
            bytes = add(bytes, mul(digest(value)?, 4)?)?;
        }
        let metadata = memory.reserve(bytes).map_err(index_error)?;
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
        let mut record = original.record.clone();
        let DurableRecord::Integration(competing) = &mut record else {
            unreachable!("native rebind");
        };
        competing.audit.id = crate::engine::resource_id("system", "audit");
        if let Some(outbox) = &mut competing.outbox {
            outbox.id = crate::engine::resource_id("system", "outbox");
        }
        let swap = original
            ._planning
            .native
            .swap
            .as_ref()
            .map(PreparedActiveRebinding::duplicate_for_rebinding_probe);
        let ticket = self.prepare_index_rebinding_commit(
            wal,
            storage,
            state,
            active,
            publication,
            record,
            swap,
            original._planning.native.original.clone(),
            envelope,
        )?;
        Ok((ticket, metadata, original_trace))
    }

    /// Intentionally retain the real outer physical guard while committing
    /// actual WAL/Storage/State/active changes, so the old ticket must resolve
    /// ownership from authenticated Catalog data before any compensation.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn test_commit_competing_rebinding_admission<O>(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &mut EncryptedActiveIndexSet,
        prepared: PreparedIndexRebindingCommit<O>,
    ) -> Result<(ManagedWriteResponse, bool)> {
        self.require_healthy()?;
        let mut planning = prepared._planning;
        let PreparedCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            ..
        } = prepared;
        let commit_seq = admission.commit_seq;
        let replaced = planning.native.swap.is_some();
        self.commit_admission(wal, storage, state, admission, record, CommitFault::None)?;
        if let Some(swap) = planning.native.swap.take() {
            active.install_rebinding(state, swap)?;
        }
        self.synchronize_active(state, active, commit_seq)?;
        self.integration_response(state, tenant, idempotency_key)
            .map(|response| (response, replaced))
    }
}
