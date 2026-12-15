//! One fixed-generation encrypted Index revision rebind.

use cognivium_common::{Digest, MemoryReservation};
use cognivium_index_api::ArtifactKey;
use cognivium_index_artifact_local::{EncryptedArtifactPhysicalBinding, MAX_ARTIFACT_FILES};
use cognivium_index_catalog::{
    GenerationArtifactEncryption, GenerationRecord, IndexGenerationArtifactRebinding,
    IndexMaintenanceEpoch, LifecycleState,
};
use cognivium_index_runtime::IndexMemoryRuntime;

use super::*;

mod capture;
mod commit;
use capture::CapturedMetadata;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) struct EncryptedIndexReencryptionProgress {
    pub(in crate::engine) scanned: bool,
    pub(in crate::engine) migrated: bool,
    pub(in crate::engine) source_historical_files: usize,
    pub(in crate::engine) replacement_files: usize,
    pub(in crate::engine) replacement_physical_bytes: u64,
    pub(in crate::engine) active_handle_replaced: bool,
    pub(in crate::engine) commit_seq: Option<u64>,
}

struct CapturedGeneration {
    head: u64,
    commit_seq: u64,
    store: Arc<cognivium_index_artifact_local::EncryptedLocalArtifactStore>,
    registry: Arc<cognivium_index_api::IndexRegistry>,
    index_memory: IndexMemoryRuntime,
    _original_reader: Option<Arc<dyn MutableIndex>>,
    metadata: CapturedMetadata,
}

pub(super) struct PendingRevisionCleanup {
    pub(super) key: ArtifactKey,
    pub(super) logical_manifest_digest: Digest,
    pub(super) physical: EncryptedArtifactPhysicalBinding,
    _planning: MemoryReservation,
}

impl std::fmt::Debug for PendingRevisionCleanup {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PendingRevisionCleanup")
            .field("identity", &"[REDACTED]")
            .finish()
    }
}

pub(super) struct ReencryptionStep {
    pub(super) progress: EncryptedIndexReencryptionProgress,
    pub(super) cleanup: Option<PendingRevisionCleanup>,
    pub(super) epoch: IndexMaintenanceEpoch,
}

use crate::engine::encrypted_index_commit::RebindingFault;

impl EncryptedDatabaseRuntime {
    #[cfg(test)]
    pub(in crate::engine) fn test_rebinding_commit_fault(
        &self,
        index_id: &IndexId,
        generation: Generation,
        fault: RebindingFault,
    ) -> Result<EncryptedIndexReencryptionProgress> {
        self.reencrypt_index_generation_using(index_id, generation, || {}, fault)
    }

    #[cfg(test)]
    pub(in crate::engine) fn reencrypt_index_generation_without_active_preparation_for_test(
        &self,
        index_id: &IndexId,
        generation: Generation,
    ) -> Result<EncryptedIndexReencryptionProgress> {
        self.reencrypt_index_generation_using(
            index_id,
            generation,
            || {},
            RebindingFault::MissingActivePreparation,
        )
    }
    #[cfg(test)]
    pub(in crate::engine) fn test_reencryption_transaction_account(
        &self,
    ) -> Result<SharedMemoryBudget> {
        Ok(self.lock()?.transaction_memory.clone())
    }

    #[cfg(test)]
    pub(in crate::engine) fn active_index_for_test(
        &self,
        index_id: &IndexId,
    ) -> Result<Option<Arc<dyn MutableIndex>>> {
        let inner = self.lock()?;
        Ok(inner.active.get(index_id).cloned())
    }

    #[cfg(test)]
    pub(in crate::engine) fn hold_background_maintenance_with_hook_for_test(
        &self,
        hook: impl FnOnce(),
    ) -> Result<()> {
        let (_maintenance, _) = self.background_maintenance_guard()?;
        hook();
        Ok(())
    }

    pub(in crate::engine) fn reencrypt_index_generation_once(
        &self,
        index_id: &IndexId,
        generation: Generation,
    ) -> Result<EncryptedIndexReencryptionProgress> {
        self.reencrypt_index_generation_using(index_id, generation, || {}, RebindingFault::None)
    }

    #[cfg(test)]
    pub(in crate::engine) fn reencrypt_index_generation_with_owner_hook(
        &self,
        index_id: &IndexId,
        generation: Generation,
        after_owner: impl FnOnce(),
    ) -> Result<EncryptedIndexReencryptionProgress> {
        self.reencrypt_index_generation_using(
            index_id,
            generation,
            after_owner,
            RebindingFault::None,
        )
    }

    #[cfg(test)]
    pub(in crate::engine) fn reencrypt_index_generation_with_state_apply_fault(
        &self,
        index_id: &IndexId,
        generation: Generation,
    ) -> Result<EncryptedIndexReencryptionProgress> {
        self.reencrypt_index_generation_using(
            index_id,
            generation,
            || {},
            RebindingFault::AfterStateApply,
        )
    }

    fn reencrypt_index_generation_using(
        &self,
        index_id: &IndexId,
        generation: Generation,
        after_owner: impl FnOnce(),
        fault: RebindingFault,
    ) -> Result<EncryptedIndexReencryptionProgress> {
        let (_maintenance, recovered_maintenance_poison) = self.background_maintenance_guard()?;
        let mut budget = ResourceBudget::new(MAX_ARTIFACT_FILES, u64::MAX, Deadline::unbounded());
        let step = self.reencrypt_index_generation_controlled_using(
            index_id,
            generation,
            &mut budget,
            after_owner,
            fault,
            recovered_maintenance_poison,
        )?;
        Ok(step.progress)
    }

    pub(super) fn reencrypt_index_generation_controlled_under_maintenance(
        &self,
        index_id: &IndexId,
        generation: Generation,
        budget: &mut ResourceBudget,
    ) -> Result<ReencryptionStep> {
        self.reencrypt_index_generation_controlled_using(
            index_id,
            generation,
            budget,
            || {},
            RebindingFault::None,
            false,
        )
    }

    fn reencrypt_index_generation_controlled_using(
        &self,
        index_id: &IndexId,
        generation: Generation,
        budget: &mut ResourceBudget,
        after_owner: impl FnOnce(),
        fault: RebindingFault,
        recovered_maintenance_poison: bool,
    ) -> Result<ReencryptionStep> {
        let mut captured = {
            let inner = self.lock()?;
            inner.coordinator.require_healthy()?;
            require_commit_owners(&inner)?;
            capture_generation(&inner, index_id, generation)?
        };
        if recovered_maintenance_poison {
            self.background_maintenance.clear_poison();
        }

        // Candidate borrows this stable store, not the capture moved into Arc.
        let store = captured.store.clone();
        let candidate = store
            .prepare_reencryption_candidate_controlled(
                &captured.metadata.key,
                &captured.metadata.physical,
                budget,
            )
            .map_err(super::super::encrypted_index_artifact_error)?;
        let Some(candidate) = candidate else {
            after_owner();
            let inner = self.lock()?;
            require_capture_current(&inner, &captured)?;
            let epoch = inner
                .replayed
                .state
                .catalog
                .index_catalog
                .maintenance_epoch()
                .map_err(index_error)?;
            return Ok(ReencryptionStep {
                progress: EncryptedIndexReencryptionProgress {
                    scanned: true,
                    migrated: false,
                    source_historical_files: 0,
                    replacement_files: 0,
                    replacement_physical_bytes: 0,
                    active_handle_replaced: false,
                    commit_seq: None,
                },
                cleanup: None,
                epoch,
            });
        };
        let source_historical_files = candidate.source_historical_files();
        let cleanup = captured.metadata.prepare_cleanup()?;
        captured
            .metadata
            .admit_active_rebinding(candidate.receipt().replacement_binding())?;
        let envelope = captured.metadata.admit_commit(
            candidate.receipt().replacement_binding(),
            std::mem::size_of::<CapturedGeneration>()
                + 2 * std::mem::size_of::<usize>()
                + std::mem::size_of::<commit::RebindingWork<'_>>(),
        )?;
        let captured = Arc::new(captured);
        let publication = candidate
            .publish()
            .map_err(super::super::encrypted_index_artifact_error)?;
        let replacement_files = publication.receipt().key_dependency_snapshot().total_files;
        let replacement_physical_bytes = publication.receipt().total_physical_bytes();
        let committed =
            self.publish_rebinding_work(&captured, publication, envelope, after_owner, fault)?;

        Ok(ReencryptionStep {
            progress: EncryptedIndexReencryptionProgress {
                scanned: true,
                migrated: true,
                source_historical_files,
                replacement_files,
                replacement_physical_bytes,
                active_handle_replaced: committed.active_handle_replaced,
                commit_seq: Some(committed.response.commit_seq),
            },
            cleanup: Some(cleanup),
            epoch: committed.epoch,
        })
    }
}

fn capture_generation(
    inner: &Inner,
    index_id: &IndexId,
    generation: Generation,
) -> Result<CapturedGeneration> {
    let head = common_ready_head_locked(inner)?;
    let commit_seq = head
        .checked_add(1)
        .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
    let metadata = CapturedMetadata::capture(
        &inner.transaction_memory,
        &inner.replayed.state.catalog.index_catalog,
        index_id,
        generation,
    )?;
    Ok(CapturedGeneration {
        head,
        commit_seq,
        store: inner.replayed.artifact_store.clone(),
        registry: inner.active.registry().clone(),
        index_memory: inner.index_memory.clone(),
        _original_reader: inner.active.get(index_id).cloned(),
        metadata,
    })
}

fn require_capture_current(inner: &Inner, captured: &CapturedGeneration) -> Result<()> {
    require_commit_owners(inner)?;
    if common_ready_head_locked(inner)? != captured.head
        || !Arc::ptr_eq(&inner.replayed.artifact_store, &captured.store)
        || !Arc::ptr_eq(inner.active.registry(), &captured.registry)
        || !captured.metadata.shares_account(&inner.transaction_memory)
    {
        return Err(stale());
    }
    let matches = inner
        .replayed
        .state
        .catalog
        .index_catalog
        .visit_generation(
            &captured.metadata.key.index_id,
            captured.metadata.key.generation,
            |current| Ok::<_, Error>(captured.metadata.matches(current)),
        )
        .map_err(index_error)?
        .ok_or_else(stale)??;
    if matches { Ok(()) } else { Err(stale()) }
}

pub(super) fn validate_index_admin_generation(
    record: &GenerationRecord,
    index_id: &IndexId,
    generation: Generation,
) -> Result<()> {
    if record.descriptor.id != *index_id
        || record.descriptor.generation != generation
        || !matches!(
            record.state,
            LifecycleState::Ready | LifecycleState::Active | LifecycleState::Retired
        )
    {
        return Err(stale());
    }
    crate::engine::indexes::validate_index_generation(record)
}

fn rebinding_record(rebinding: IndexGenerationArtifactRebinding) -> Result<DurableRecord> {
    let request_digest = index_request_digest(
        b"encrypted-artifact-rebind",
        rebinding.index_id.as_str(),
        &rebinding,
    )?;
    let commit_seq = rebinding.commit_seq.0;
    let timestamp = now_millis();
    let index_id = rebinding.index_id.as_str().to_owned();
    Ok(DurableRecord::Integration(Box::new(IntegrationRecord {
        decoded_memory: None,
        format_version: 5,
        commit_seq,
        committed_at: timestamp,
        tenant_id: "system".into(),
        idempotency_key: format!("index-artifact-rebind:{request_digest}"),
        request_digest: Some(request_digest),
        hook_stamp: None,
        operation: IntegrationOperation::RebindIndexGenerationArtifact { rebinding },
        audit: AuditEvent {
            id: crate::engine::resource_id("system", "audit"),
            tenant_id: "system".into(),
            action: "index.artifact.rebind".into(),
            subject: "system".into(),
            object_ids: vec![index_id.clone()],
            outcome: "committed".into(),
            timestamp,
            commit_seq,
            hook: None,
        },
        outbox: Some(OutboxEvent {
            id: crate::engine::resource_id("system", "outbox"),
            tenant_id: "system".into(),
            event_type: "index.artifact.rebound".into(),
            aggregate_id: index_id,
            commit_seq,
            created_at: timestamp,
            hook: None,
        }),
    })))
}

fn stale() -> Error {
    Error::Backpressure {
        code: "ENCRYPTED_INDEX_REENCRYPT_STALE".into(),
        message: "encrypted index generation changed during reencryption".into(),
    }
}
