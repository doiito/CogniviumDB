//! Borrowed Catalog custody and authenticated Retention restore, never a writer.
mod identity;
use super::*;
use crate::engine::retention_runtime::{self, ActiveRetentionRuntime, RetentionRuntimeConfig};
use cognivium_index_artifact_local::EncryptedArtifactCatalogSnapshot;
use cognivium_retention_catalog::{RetentionArtifactBinding, RetentionGenerationRecord};
pub(super) use identity::Identity;

pub(super) fn generation_count(state: &State) -> Result<usize> {
    let indexes = state
        .catalog
        .index_catalog
        .generation_count()
        .map_err(encrypted_index_artifact_error)?;
    let retention = state
        .catalog
        .retention_catalog
        .summary()
        .map_err(retention_runtime::runtime_error)?
        .total;
    usize::try_from(retention)
        .ok()
        .and_then(|n| indexes.checked_add(n))
        .ok_or_else(|| Error::InvalidInput("encrypted artifact Catalog count overflows".into()))
}

pub(super) fn require_bindings(state: &State) -> Result<()> {
    state
        .catalog
        .retention_catalog
        .visit_bound_generations(|_, artifact| {
            let encryption = artifact.encryption.as_ref().ok_or_else(|| {
                Error::IncompatibleFormat(
                    "encrypted database contains a plaintext retention artifact binding".into(),
                )
            })?;
            encryption
                .validate()
                .map_err(retention_runtime::runtime_error)
        })
        .map_err(retention_runtime::runtime_error)??;
    Ok(())
}

pub(super) fn bind_snapshot(
    state: &State,
    snapshot: &mut EncryptedArtifactCatalogSnapshot<'_>,
    memory: &SharedMemoryBudget,
) -> Result<()> {
    state
        .catalog
        .index_catalog
        .visit_bound_generation_artifacts(|generation, artifact| {
            let binding = encrypted_index_artifact_physical_binding(artifact)?;
            snapshot
                .bind_encrypted(
                    &ArtifactKey {
                        index_id: generation.descriptor.id.clone(),
                        generation: generation.descriptor.generation,
                    },
                    &binding,
                )
                .map_err(encrypted_index_artifact_error)
        })
        .map_err(encrypted_index_artifact_error)??;
    state
        .catalog
        .retention_catalog
        .visit_bound_generations(|generation, artifact| {
            let _working = memory
                .reserve(1024)
                .map_err(encrypted_index_artifact_error)?;
            let binding = retention_runtime::encrypted_artifact_binding(artifact, memory)?;
            snapshot
                .bind_encrypted(&key(generation)?, &binding)
                .map_err(encrypted_index_artifact_error)
        })
        .map_err(retention_runtime::runtime_error)??;
    Ok(())
}

pub(super) fn authenticate(state: &State, store: &EncryptedLocalArtifactStore) -> Result<()> {
    state
        .catalog
        .retention_catalog
        .visit_bound_generations(|generation, artifact| {
            let _working = store
                .load_memory_budget()
                .reserve(1024)
                .map_err(encrypted_index_artifact_error)?;
            let binding = retention_runtime::encrypted_artifact_binding(
                artifact,
                store.load_memory_budget(),
            )?;
            let snapshot = store
                .open_range_bound(&key(generation)?, &binding)
                .map_err(encrypted_index_artifact_error)?;
            validate(generation, artifact, &snapshot.manifest)
        })
        .map_err(retention_runtime::runtime_error)??;
    Ok(())
}

fn key(record: &RetentionGenerationRecord) -> Result<ArtifactKey> {
    Ok(ArtifactKey {
        index_id: cognivium_types::IndexId::parse(retention_runtime::RETENTION_ARTIFACT_INDEX_ID)
            .map_err(retention_runtime::runtime_error)?,
        generation: record.descriptor.generation,
    })
}

fn validate(
    record: &RetentionGenerationRecord,
    artifact: &RetentionArtifactBinding,
    manifest: &cognivium_index_api::ArtifactManifest,
) -> Result<()> {
    let descriptor_digest = record.descriptor.canonical_digest();
    let identity = Identity {
        generation: record.descriptor.generation,
        provider: &record.descriptor.provider,
        major: record.descriptor.format.major,
        minor: record.descriptor.format.minor,
        descriptor_digest: &descriptor_digest,
        config_digest: &record.descriptor.config_digest,
        manifest_digest: &artifact.manifest_digest,
        target: record.target_seq,
        total_bytes: artifact.total_bytes,
    };
    if !identity.matches(&manifest.body, &manifest.manifest_digest) {
        return Err(Error::Corruption {
            offset: 0,
            reason: "encrypted Retention artifact differs from authenticated Catalog binding"
                .into(),
        });
    }
    Ok(())
}

pub(super) fn restore(
    state: &State,
    config: RetentionRuntimeConfig,
    memory: SharedMemoryBudget,
    codecs: PageCodecRuntime,
    store: &EncryptedLocalArtifactStore,
    storage: &LocalStorage,
) -> Result<Option<ActiveRetentionRuntime>> {
    if state
        .catalog
        .retention_catalog
        .read_status()
        .map_err(retention_runtime::runtime_error)?
        .active_generation
        .is_none()
    {
        return Ok(None);
    }
    let runtime = retention_runtime::with_paged_defaults(config, memory, codecs, None)?;
    if runtime
        .restore_encrypted_active(
            &state.catalog.retention_catalog,
            CommitSeq(state.commit_seq),
            store,
            storage,
        )?
        .is_none()
    {
        return Err(Error::Corruption {
            offset: 0,
            reason: "encrypted active Retention disappeared before handoff".into(),
        });
    }
    Ok(Some(runtime))
}
