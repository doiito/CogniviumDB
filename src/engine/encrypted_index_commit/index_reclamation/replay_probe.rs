//! A real competing reclamation while the original ticket stays detached.
use super::*;
use crate::engine::indexes::generation_metadata::{add, allocation, mul, string};
use std::mem::size_of;

impl EncryptedCommitCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn test_prepare_competing_reclamation<'claims, 'store, O: Clone>(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        original: &PreparedIndexReclamationCommit<'claims, 'store, O>,
        empty_winner: bool,
    ) -> Result<(
        PreparedIndexReclamationCommit<'claims, 'store, O>,
        MemoryReservation,
        String,
    )> {
        assert!(matches!(
            original.admission.storage,
            PreparedStorage::Detached(_)
        ));
        let integration = integration_record(&original.record)?;
        let reclamation = reclamation_payload(state, integration)?;
        let memory = original.original_index_account();
        let mut bytes = add(allocation(size_of::<Reclamation>())?, 8192)?;
        bytes = add(bytes, mul(string(reclamation.index_id.as_str())?, 4)?)?;
        bytes = add(
            bytes,
            allocation(mul(
                reclamation.generations.len(),
                size_of::<cognivium_types::Generation>(),
            )?)?,
        )?;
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
        let trace = integration.audit.id.clone();
        let mut record = original.record.clone();
        let DurableRecord::Integration(competing) = &mut record else {
            unreachable!("native reclamation");
        };
        competing.audit.id = crate::engine::resource_id("system", "audit");
        if let Some(outbox) = &mut competing.outbox {
            outbox.id = crate::engine::resource_id("system", "outbox");
        }
        if empty_winner {
            let IntegrationOperation::ReclaimIndexGenerations { reclamation } =
                &mut competing.operation
            else {
                unreachable!("actual competing reclamation");
            };
            reclamation.generations.clear();
        }
        let ticket = self.prepare_index_reclamation_commit(
            wal,
            storage,
            state,
            if empty_winner {
                &[]
            } else {
                original._planning.native.claims
            },
            record,
            original._planning.native.original.clone(),
            envelope,
        )?;
        Ok((ticket, metadata, trace))
    }
}
