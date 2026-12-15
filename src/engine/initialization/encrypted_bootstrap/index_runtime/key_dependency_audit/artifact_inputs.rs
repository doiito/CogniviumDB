//! Compact, prepaid immutable Catalog inputs. No physical leases or I/O.
use super::*;
use crate::engine::State;
use cognivium_common::{Digest, MemoryReservation, StableError};
use cognivium_index_api::ArtifactManifestBody;
use cognivium_retention_catalog::{RetentionArtifactBinding, RetentionGenerationRecord};
use cognivium_types::{IndexId, ProviderId};
use std::mem::size_of;

#[cfg(test)]
pub(super) fn empty_for_test() -> Captured {
    static PARENT: std::sync::OnceLock<SharedMemoryBudget> = std::sync::OnceLock::new();
    let parent = PARENT.get_or_init(|| SharedMemoryBudget::new(1024 * 1024));
    Captured {
        rows: Vec::new(),
        parent: parent.clone(),
        _memory: parent.reserve(512).unwrap(),
    }
}

#[cfg(test)]
pub(super) fn changed_for_test() -> Captured {
    let mut inputs = empty_for_test();
    inputs._memory = inputs.parent.reserve(2048).unwrap();
    inputs.rows.try_reserve_exact(1).unwrap();
    inputs.rows.push(Binding {
        kind: Kind::Index,
        key: ArtifactKey {
            index_id: IndexId::parse("audit-stale-index").unwrap(),
            generation: cognivium_types::Generation(1),
        },
        physical: EncryptedArtifactPhysicalBinding::new(1, Digest::blake3(b"audit-stale-index"))
            .unwrap(),
        retention: None,
    });
    inputs
}

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Index,
    Retention,
}

#[derive(Debug, PartialEq, Eq)]
struct RetentionLogical {
    provider: ProviderId,
    major: u16,
    minor: u16,
    descriptor_digest: Digest,
    config_digest: Digest,
    manifest_digest: Digest,
    target: CommitSeq,
    total_bytes: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Binding {
    pub kind: Kind,
    pub key: ArtifactKey,
    pub physical: EncryptedArtifactPhysicalBinding,
    retention: Option<Box<RetentionLogical>>,
}

impl Binding {
    pub fn validate(
        &self,
        body: &ArtifactManifestBody,
        digest: &Digest,
    ) -> cognivium_common::Result<()> {
        let Some(expected) = &self.retention else {
            return Ok(());
        };
        let identity = super::super::super::retention_artifacts::Identity {
            generation: self.key.generation,
            provider: &expected.provider,
            major: expected.major,
            minor: expected.minor,
            descriptor_digest: &expected.descriptor_digest,
            config_digest: &expected.config_digest,
            manifest_digest: &expected.manifest_digest,
            target: expected.target,
            total_bytes: expected.total_bytes,
        };
        if !identity.matches(body, digest) || body.seed.key != self.key {
            return Err(StableError::new(
                "RETENTION_KEY_AUDIT_BINDING",
                "authenticated Retention Manifest differs from captured Catalog metadata",
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct Captured {
    rows: Vec<Binding>,
    parent: SharedMemoryBudget,
    // Allocations leave before their original sponsor.
    _memory: MemoryReservation,
}

impl PartialEq for Captured {
    fn eq(&self, other: &Self) -> bool {
        self.parent.shares_account(&other.parent) && self.rows == other.rows
    }
}
impl Eq for Captured {}

impl Captured {
    #[cfg(test)]
    pub fn retained_bytes(&self) -> usize {
        self._memory.bytes()
    }
    pub fn rows(&self) -> &[Binding] {
        &self.rows
    }
}

fn add(a: usize, b: usize) -> Result<usize> {
    a.checked_add(b).ok_or_else(count_overflow)
}

fn allocation(bytes: usize) -> Result<usize> {
    add(bytes, 4 * size_of::<usize>())
}

fn digest_bytes(digest: &Digest) -> Result<usize> {
    add(
        allocation(digest.algorithm.capacity())?,
        allocation(digest.value.capacity())?,
    )
}

fn retention_quote(
    record: &RetentionGenerationRecord,
    artifact: &RetentionArtifactBinding,
) -> Result<usize> {
    let encryption = artifact.encryption.as_ref().ok_or_else(plaintext)?;
    encryption
        .validate()
        .map_err(retention_runtime::runtime_error)?;
    let mut bytes = add(size_of::<RetentionLogical>(), 128)?;
    bytes = add(
        bytes,
        allocation(retention_runtime::RETENTION_ARTIFACT_INDEX_ID.len())?,
    )?;
    bytes = add(
        bytes,
        allocation(record.descriptor.provider.as_str().len())?,
    )?;
    // canonical_digest produces fixed BLAKE3 strings, independently of config size.
    bytes = add(bytes, 256)?;
    for digest in [
        &record.descriptor.config_digest,
        &artifact.manifest_digest,
        &encryption.encrypted_manifest_digest,
    ] {
        bytes = add(bytes, digest_bytes(digest)?)?;
    }
    Ok(bytes)
}

fn plaintext() -> Error {
    Error::IncompatibleFormat("encrypted key audit contains a plaintext Retention binding".into())
}

/// Caller owns the Engine mutation boundary throughout both metadata passes.
/// Visitors borrow Catalog records; providers and filesystem work are absent.
pub(super) fn capture(
    state: &State,
    parent: &SharedMemoryBudget,
    work: &mut ResourceBudget,
) -> Result<Captured> {
    let deadline = work.deadline();
    deadline.check().map_err(retention_runtime::runtime_error)?;
    let history = add(
        state
            .catalog
            .index_catalog
            .generation_count()
            .map_err(super::super::super::encrypted_index_artifact_error)?,
        usize::try_from(
            state
                .catalog
                .retention_catalog
                .summary()
                .map_err(retention_runtime::runtime_error)?
                .total,
        )
        .map_err(|_| count_overflow())?,
    )?;
    // Both passes inspect history, including unbound and reclaimed entries.
    // Prepay their candidate work before walking any potentially large set.
    work.consume_candidates(history)
        .map_err(retention_runtime::runtime_error)?;
    let mut count = 0usize;
    let mut retention_count = 0usize;
    let mut bytes = size_of::<Captured>() + 256;
    state
        .catalog
        .index_catalog
        .visit_bound_generation_artifacts(|generation, artifact| {
            deadline.check().map_err(retention_runtime::runtime_error)?;
            let encryption = artifact.encryption.as_ref().ok_or_else(|| {
                Error::IncompatibleFormat(
                    "encrypted key audit contains a plaintext Index binding".into(),
                )
            })?;
            count = add(count, 1)?;
            bytes = add(bytes, size_of::<Binding>())?;
            bytes = add(bytes, allocation(generation.descriptor.id.as_str().len())?)?;
            bytes = add(bytes, digest_bytes(&encryption.encrypted_manifest_digest)?)?;
            Ok::<(), Error>(())
        })
        .map_err(super::super::super::encrypted_index_artifact_error)??;
    state
        .catalog
        .retention_catalog
        .visit_bound_generations(|record, artifact| {
            deadline.check().map_err(retention_runtime::runtime_error)?;
            count = add(count, 1)?;
            retention_count = add(retention_count, 1)?;
            bytes = add(
                bytes,
                add(size_of::<Binding>(), retention_quote(record, artifact)?)?,
            )?;
            Ok::<(), Error>(())
        })
        .map_err(retention_runtime::runtime_error)??;
    work.consume_candidates(history)
        .map_err(retention_runtime::runtime_error)?;
    let memory = parent
        .reserve(bytes)
        .map_err(retention_runtime::runtime_error)?;
    let mut rows = Vec::new();
    rows.try_reserve_exact(count)
        .map_err(|_| allocation_failed("artifact binding"))?;
    if rows.capacity() != count {
        return Err(allocation_failed("artifact binding capacity"));
    }
    // Sponsors bounded canonical descriptor serialization while cloning no
    // provider_config or capability tree. Released before the capture escapes.
    let _working = (retention_count != 0)
        .then(|| parent.reserve(cognivium_retention_runtime::MAX_RETENTION_CONFIG_BYTES + 4096))
        .transpose()
        .map_err(retention_runtime::runtime_error)?;
    state
        .catalog
        .index_catalog
        .visit_bound_generation_artifacts(|generation, artifact| {
            deadline.check().map_err(retention_runtime::runtime_error)?;
            if rows.len() >= count {
                return Err(stale());
            }
            rows.push(Binding {
                kind: Kind::Index,
                key: ArtifactKey {
                    index_id: generation.descriptor.id.clone(),
                    generation: generation.descriptor.generation,
                },
                physical: super::super::super::encrypted_index_artifact_physical_binding(artifact)?,
                retention: None,
            });
            Ok::<(), Error>(())
        })
        .map_err(super::super::super::encrypted_index_artifact_error)??;
    state
        .catalog
        .retention_catalog
        .visit_bound_generations(|record, artifact| {
            deadline.check().map_err(retention_runtime::runtime_error)?;
            if rows.len() >= count {
                return Err(stale());
            }
            let encryption = artifact.encryption.as_ref().ok_or_else(plaintext)?;
            rows.push(Binding {
                kind: Kind::Retention,
                key: ArtifactKey {
                    index_id: IndexId::parse(retention_runtime::RETENTION_ARTIFACT_INDEX_ID)
                        .map_err(retention_runtime::runtime_error)?,
                    generation: record.descriptor.generation,
                },
                physical: EncryptedArtifactPhysicalBinding::new(
                    encryption.format_version,
                    encryption.encrypted_manifest_digest.clone(),
                )
                .map_err(retention_runtime::runtime_error)?,
                retention: Some(Box::new(RetentionLogical {
                    provider: record.descriptor.provider.clone(),
                    major: record.descriptor.format.major,
                    minor: record.descriptor.format.minor,
                    descriptor_digest: record.descriptor.canonical_digest(),
                    config_digest: record.descriptor.config_digest.clone(),
                    manifest_digest: artifact.manifest_digest.clone(),
                    target: record.target_seq,
                    total_bytes: artifact.total_bytes,
                })),
            });
            Ok::<(), Error>(())
        })
        .map_err(retention_runtime::runtime_error)??;
    deadline.check().map_err(retention_runtime::runtime_error)?;
    if rows.len() != count {
        return Err(stale());
    }
    Ok(Captured {
        rows,
        parent: parent.clone(),
        _memory: memory,
    })
}
