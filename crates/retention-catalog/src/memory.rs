//! Conservative owned-allocation envelopes for the pinned standard library.
use std::{
    mem::size_of,
    ops::{Deref, DerefMut},
};

use super::*;
use cognivium_common::{MemoryReservation, Result, StableError};
use cognivium_retention_api::RetentionCapability;

#[derive(Debug)]
pub(super) struct StoredRecord {
    pub(super) record: RetentionGenerationRecord,
    pub(super) artifact_pin: Option<Arc<crate::artifact_snapshot::pin::Cell>>,
    pub(super) _memory: MemoryReservation,
}

impl Deref for StoredRecord {
    type Target = RetentionGenerationRecord;
    fn deref(&self) -> &Self::Target {
        &self.record
    }
}
impl DerefMut for StoredRecord {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.record
    }
}

impl From<&StoredRecord> for RetentionGenerationMetadata {
    fn from(stored: &StoredRecord) -> Self {
        Self::from(&stored.record)
    }
}

pub(super) fn sum(parts: impl IntoIterator<Item = usize>) -> Result<usize> {
    parts.into_iter().try_fold(0usize, |total, bytes| {
        total.checked_add(bytes).ok_or_else(overflow)
    })
}

// Rust 1.98: B=6, at most 11 entries/12 edges; each non-root has at least
// five entries. Reserve a full root separately, then 1/4 of this envelope per
// retained entry (greater than the 1/5 occupancy bound). No physical removal
// is performed on this history. This avoids charging a full node per entry.
fn tree_root<K, V>() -> Result<usize> {
    let cell = sum([size_of::<K>(), size_of::<V>(), size_of::<usize>()])?;
    sum([
        cell.checked_mul(16).ok_or_else(overflow)?,
        16 * size_of::<usize>(),
    ])
}

pub(super) fn catalog_metadata_bytes() -> Result<usize> {
    sum([
        size_of::<RetentionCatalog>(),
        tree_root::<Generation, StoredRecord>()?,
    ])
}

fn allocation(capacity: usize) -> Result<usize> {
    sum([
        capacity,
        if capacity == 0 {
            0
        } else {
            4 * size_of::<usize>()
        },
    ])
}

fn digest(digest: &Digest) -> Result<usize> {
    sum([
        allocation(digest.algorithm.capacity())?,
        allocation(digest.value.capacity())?,
    ])
}

pub(super) fn record_bytes(record: &RetentionGenerationRecord) -> Result<usize> {
    record_bytes_with(
        record,
        record.artifact.as_ref(),
        record.failure_code.as_ref().map(String::capacity),
    )
}

pub(super) fn record_bytes_with(
    record: &RetentionGenerationRecord,
    artifact: Option<&RetentionArtifactBinding>,
    failure_capacity: Option<usize>,
) -> Result<usize> {
    let capabilities = record.descriptor.capabilities.capabilities.len();
    let cap_root = tree_root::<RetentionCapability, ()>()?;
    let cap_bytes = if capabilities == 0 {
        0
    } else {
        sum([
            cap_root,
            (cap_root / 4)
                .checked_mul(capabilities)
                .ok_or_else(overflow)?,
        ])?
    };
    let artifact_bytes = artifact
        .map(|artifact| {
            sum([
                digest(&artifact.manifest_digest)?,
                digest(&artifact.publication_digest)?,
                digest(&artifact.authority.source_digest)?,
                artifact
                    .encryption
                    .as_ref()
                    .map(|binding| {
                        sum([
                            size_of::<super::RetentionArtifactEncryption>(),
                            4 * size_of::<usize>(),
                            digest(&binding.encrypted_manifest_digest)?,
                        ])
                    })
                    .transpose()?
                    .unwrap_or(0),
            ])
        })
        .transpose()?
        .unwrap_or(0);
    sum([
        tree_root::<Generation, StoredRecord>()? / 4,
        size_of::<StoredRecord>(),
        16 * size_of::<usize>(),
        allocation(record.provider_config.capacity())?,
        allocation(record.descriptor.provider.allocation_bytes())?,
        digest(&record.descriptor.config_digest)?,
        cap_bytes,
        artifact_bytes,
        failure_capacity.map(allocation).transpose()?.unwrap_or(0),
    ])
}

fn overflow() -> StableError {
    StableError::new(
        "RETENTION_CATALOG_MEMORY_SIZE",
        "retention resident charge overflows",
    )
}
