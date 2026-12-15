//! Borrow the actual Catalog source, admit its copies, then retain their fee.
use super::*;
use crate::engine::indexes::generation_metadata::{
    add, allocation, digest, mul, record_clone_bytes, same_record, string,
};
use cognivium_index_catalog::IndexCatalog;
use std::mem::size_of;

pub(super) struct CapturedMetadata {
    pub(super) key: ArtifactKey,
    pub(super) record: GenerationRecord,
    pub(super) physical: EncryptedArtifactPhysicalBinding,
    pub(super) expected_encryption: GenerationArtifactEncryption,
    memory: SharedMemoryBudget,
    // Every owned string, configuration and binding drops before this charge.
    _planning: MemoryReservation,
}

impl CapturedMetadata {
    pub(super) fn capture(
        memory: &SharedMemoryBudget,
        catalog: &IndexCatalog,
        index_id: &IndexId,
        generation: Generation,
    ) -> Result<Self> {
        // visit_generation itself makes one temporary point-key copy.
        let planning = memory.reserve(envelope(index_id)?).map_err(index_error)?;
        catalog
            .visit_generation(index_id, generation, |source| {
                let mut planning = planning;
                planning.grow(source_bytes(source)?).map_err(index_error)?;
                validate_index_admin_generation(source, index_id, generation)?;
                let artifact = source.artifact.as_ref().ok_or_else(|| {
                    Error::IncompatibleFormat("encrypted index generation has no artifact".into())
                })?;
                let expected_encryption =
                    artifact.encryption.as_deref().cloned().ok_or_else(|| {
                        Error::IncompatibleFormat(
                            "encrypted index generation is not encrypted".into(),
                        )
                    })?;
                let physical =
                    crate::engine::initialization::encrypted_index_artifact_physical_binding(
                        artifact,
                    )?;
                Ok(Self {
                    key: ArtifactKey {
                        index_id: index_id.clone(),
                        generation,
                    },
                    record: source.clone(),
                    physical,
                    expected_encryption,
                    memory: memory.clone(),
                    _planning: planning,
                })
            })
            .map_err(index_error)?
            .ok_or_else(stale)?
    }

    pub(super) fn shares_account(&self, memory: &SharedMemoryBudget) -> bool {
        self.memory.shares_account(memory)
    }

    pub(super) fn admit_active_rebinding(
        &mut self,
        replacement: &EncryptedArtifactPhysicalBinding,
    ) -> Result<()> {
        if self.record.state != LifecycleState::Active {
            return Ok(());
        }
        let mut bytes = allocation(size_of::<
            crate::engine::indexes::encrypted_active::PreparedActiveRebinding,
        >())?;
        bytes = add(bytes, string(self.key.index_id.as_str())?)?;
        // Final entry plus local validation/open binding scratch. The opened
        // index handle retains its own original index-memory admission.
        bytes = add(
            bytes,
            mul(digest(self.physical.encrypted_manifest_digest())?, 2)?,
        )?;
        bytes = add(
            bytes,
            mul(digest(replacement.encrypted_manifest_digest())?, 2)?,
        )?;
        self._planning.grow(bytes).map_err(index_error)
    }

    pub(super) fn admit_commit(
        &mut self,
        replacement: &EncryptedArtifactPhysicalBinding,
        shared_owner_bytes: usize,
    ) -> Result<crate::engine::encrypted_index_commit::IndexCommitEnvelope> {
        // BLAKE3 identity and its prefix have fixed lengths. Fund their real
        // producer before hashing/formatting allocates either dynamic string.
        const DIGEST: &str = "0000000000000000000000000000000000000000000000000000000000000000";
        const KEY: &str = concat!(
            "index-artifact-rebind:",
            "0000000000000000000000000000000000000000000000000000000000000000"
        );
        let envelope = crate::engine::encrypted_index_commit::IndexCommitEnvelope::reserve(
            &self.memory,
            "system",
            KEY,
            DIGEST,
        )?;
        let logical = &self
            .record
            .artifact
            .as_ref()
            .expect("captured artifact")
            .manifest_digest;
        let bytes = commit_bytes(
            &self.key.index_id,
            logical,
            self.physical.encrypted_manifest_digest(),
            replacement.encrypted_manifest_digest(),
            shared_owner_bytes,
        )?;
        self._planning.grow(bytes).map_err(index_error)?;
        Ok(envelope)
    }

    pub(super) fn prepare_cleanup(&self) -> Result<PendingRevisionCleanup> {
        let artifact = self
            .record
            .artifact
            .as_ref()
            .expect("captured encrypted artifact");
        let planning = self
            .memory
            .reserve(cleanup_bytes(
                &self.key,
                &artifact.manifest_digest,
                &self.physical,
            )?)
            .map_err(index_error)?;
        Ok(PendingRevisionCleanup {
            key: self.key.clone(),
            logical_manifest_digest: artifact.manifest_digest.clone(),
            physical: self.physical.clone(),
            _planning: planning,
        })
    }

    pub(super) fn matches(&self, current: &GenerationRecord) -> bool {
        let original = &self.record;
        same_record(current, original)
            && current
                .artifact
                .as_ref()
                .and_then(|a| a.encryption.as_deref())
                .is_some_and(|e| {
                    e.format_version == self.physical.format_version()
                        && &e.encrypted_manifest_digest == self.physical.encrypted_manifest_digest()
                })
    }
}

fn commit_bytes(
    id: &IndexId,
    logical: &Digest,
    source: &Digest,
    replacement: &Digest,
    shared_owner_bytes: usize,
) -> Result<usize> {
    let mut dynamic = string(id.as_str())?;
    for value in [logical, source, replacement] {
        dynamic = add(dynamic, digest(value)?)?;
    }
    // Operation/Audit/Outbox and receipt validation, plus original JSON identity
    // scratch (6-byte escaping, geometric Vec growth). No fresh budget pool.
    let scratch = allocation(add(1024, mul(dynamic, 6)?)?)?;
    add(
        allocation(shared_owner_bytes)?,
        add(mul(dynamic, 6)?, scratch)?,
    )
}

fn envelope(id: &IndexId) -> Result<usize> {
    add(
        allocation(size_of::<CapturedMetadata>())?,
        mul(string(id.as_str())?, 2)?,
    )
}

fn source_bytes(record: &GenerationRecord) -> Result<usize> {
    let mut bytes = record_clone_bytes(record)?;
    if let Some(encryption) = record
        .artifact
        .as_ref()
        .and_then(|a| a.encryption.as_deref())
    {
        // In addition to the record, capture owns expected and physical digests.
        bytes = add(
            bytes,
            mul(digest(&encryption.encrypted_manifest_digest)?, 2)?,
        )?;
    }
    Ok(bytes)
}

fn cleanup_bytes(
    key: &ArtifactKey,
    logical: &Digest,
    physical: &EncryptedArtifactPhysicalBinding,
) -> Result<usize> {
    let mut bytes = allocation(size_of::<PendingRevisionCleanup>())?;
    bytes = add(bytes, string(key.index_id.as_str())?)?;
    bytes = add(bytes, digest(logical)?)?;
    add(bytes, digest(physical.encrypted_manifest_digest())?)
}
#[cfg(test)]
mod tests;
