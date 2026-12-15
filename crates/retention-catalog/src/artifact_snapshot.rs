//! Compact immutable bindings and logical leases. No filesystem or provider work.
pub(crate) mod pin;

use super::*;
use cognivium_common::{Deadline, MemoryReservation};
use cognivium_retention_api::RetentionFormatVersion;
use cognivium_types::ProviderId;
use std::{fmt, mem::size_of, sync::TryLockError};

pub struct CapturedRetentionArtifact {
    generation: Generation,
    provider: ProviderId,
    format: RetentionFormatVersion,
    descriptor_digest: Digest,
    config_digest: Digest,
    manifest_digest: Digest,
    encryption: Option<RetentionArtifactEncryption>,
    target_seq: CommitSeq,
    watermark: RetentionWatermark,
    total_bytes: u64,
    lifecycle: RetentionLifecycleState,
    // Drop owned metadata before releasing its logical protection.
    _pin: pin::Pin,
}

impl CapturedRetentionArtifact {
    pub fn generation(&self) -> Generation {
        self.generation
    }
    pub fn provider(&self) -> &ProviderId {
        &self.provider
    }
    pub fn format(&self) -> RetentionFormatVersion {
        self.format
    }
    pub fn descriptor_digest(&self) -> &Digest {
        &self.descriptor_digest
    }
    pub fn config_digest(&self) -> &Digest {
        &self.config_digest
    }
    pub fn manifest_digest(&self) -> &Digest {
        &self.manifest_digest
    }
    pub fn encryption(&self) -> Option<&RetentionArtifactEncryption> {
        self.encryption.as_ref()
    }
    pub fn target_seq(&self) -> CommitSeq {
        self.target_seq
    }
    pub fn watermark(&self) -> RetentionWatermark {
        self.watermark
    }
    pub fn total_bytes(&self) -> u64 {
        self.total_bytes
    }
    pub fn lifecycle(&self) -> RetentionLifecycleState {
        self.lifecycle
    }
}

impl fmt::Debug for CapturedRetentionArtifact {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CapturedRetentionArtifact")
            .field("lifecycle", &self.lifecycle)
            .field("total_bytes", &self.total_bytes)
            .finish_non_exhaustive()
    }
}

struct SnapshotData {
    bindings: Vec<CapturedRetentionArtifact>,
    identity: Arc<Retained<()>>,
    sponsor: SharedMemoryBudget,
    _memory: MemoryReservation,
}

/// Clones retain one charge and one pin per generation. Final release never
/// acquires the Catalog lock. Physical artifact leases remain the store's duty.
#[derive(Clone)]
pub struct RetentionArtifactSnapshot(Arc<SnapshotData>);

impl fmt::Debug for RetentionArtifactSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RetentionArtifactSnapshot")
            .field("bindings", &self.bindings().len())
            .finish_non_exhaustive()
    }
}

impl RetentionArtifactSnapshot {
    pub fn bindings(&self) -> &[CapturedRetentionArtifact] {
        &self.0.bindings
    }

    /// Validates original identity, account and counter health without locking
    /// the Catalog. This does not authenticate the referenced physical files.
    pub fn require_owner(&self, catalog: &RetentionCatalog) -> Result<()> {
        if !Arc::ptr_eq(&self.0.identity, &catalog.identity) {
            return Err(StableError::new(
                "RETENTION_ARTIFACT_SNAPSHOT_OWNER",
                "retention snapshot belongs to another catalog",
            ));
        }
        if !self.bindings().is_empty() {
            require_parent(&self.0.sponsor, &catalog.original_parent)?;
        }
        for binding in self.bindings() {
            binding._pin.require_healthy()?;
        }
        Ok(())
    }
}

impl RetentionCatalog {
    /// O(history + bound metadata), without cloning configuration or capability
    /// trees. A durable caller must hold its mutation gate across capture and
    /// destructive preflight/WAL/apply; capture itself performs no I/O.
    pub fn capture_artifact_snapshot(
        &self,
        memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<RetentionArtifactSnapshot> {
        deadline.check()?;
        let mut state = self.state.try_write().map_err(|error| match error {
            TryLockError::WouldBlock => busy(),
            TryLockError::Poisoned(_) => poisoned(),
        })?;
        let mut count = 0usize;
        let mut missing = 0usize;
        let mut bytes = size_of::<SnapshotData>() + 2 * size_of::<usize>() + 128;
        for (generation, stored) in &state.entries {
            deadline.check()?;
            let Some(artifact) = eligible(stored) else {
                continue;
            };
            if stored.descriptor.generation != *generation {
                return Err(poisoned());
            }
            if let Some(cell) = &stored.artifact_pin {
                cell.require_healthy()?;
            } else {
                missing = add(missing, 1)?;
            }
            count = add(count, 1)?;
            bytes = add(bytes, quote(stored, artifact)?)?;
        }
        if count != 0 {
            require_parent(memory, &self.original_parent)?;
        }
        let retained = memory.reserve(bytes)?;
        // The descriptor digest streams borrowed fields: no configuration or
        // serializer workspace. Only pending cell pointers need temporary space.
        let _temporary = memory.reserve(add(
            missing
                .checked_mul(size_of::<(Generation, Arc<pin::Cell>)>())
                .ok_or_else(allocation_failed)?,
            128,
        )?)?;
        let mut rows = Vec::new();
        rows.try_reserve_exact(count)
            .map_err(|_| allocation_failed())?;
        let mut pending = Vec::new();
        pending
            .try_reserve_exact(missing)
            .map_err(|_| allocation_failed())?;
        if rows.capacity() != count || pending.capacity() != missing {
            return Err(allocation_failed());
        }
        for stored in state.entries.values() {
            deadline.check()?;
            let Some(artifact) = eligible(stored) else {
                continue;
            };
            let cell = match &stored.artifact_pin {
                Some(cell) => cell.clone(),
                None => {
                    let cell = pin::Cell::new(&self.memory)?;
                    pending.push((stored.descriptor.generation, cell.clone()));
                    cell
                }
            };
            let lease = pin::Pin::acquire(&cell)?;
            let descriptor = &stored.descriptor;
            rows.push(CapturedRetentionArtifact {
                generation: descriptor.generation,
                provider: descriptor.provider.clone(),
                format: descriptor.format,
                descriptor_digest: descriptor.canonical_digest(),
                config_digest: descriptor.config_digest.clone(),
                manifest_digest: artifact.manifest_digest.clone(),
                encryption: artifact.encryption.as_deref().cloned(),
                target_seq: stored.target_seq,
                watermark: stored.watermark,
                total_bytes: artifact.total_bytes,
                lifecycle: stored.state,
                _pin: lease,
            });
        }
        let snapshot = RetentionArtifactSnapshot(Arc::new(SnapshotData {
            bindings: rows,
            identity: self.identity.clone(),
            sponsor: memory.clone(),
            _memory: retained,
        }));
        deadline.check()?;
        // No fallible work after installation. Failures above refund every new
        // cell and lease, leaving both Catalog metadata and revision unchanged.
        for (generation, cell) in pending {
            state
                .entries
                .get_mut(&generation)
                .expect("same locked generation")
                .artifact_pin = Some(cell);
        }
        Ok(snapshot)
    }
}

pub(super) fn require_unpinned(record: &memory::StoredRecord) -> Result<()> {
    record
        .artifact_pin
        .as_ref()
        .map_or(Ok(()), |cell| cell.require_unpinned())
}

pub(super) fn validate_replacement(
    old: &memory::StoredRecord,
    next: &RetentionGenerationRecord,
) -> Result<()> {
    if let Some(cell) = &old.artifact_pin {
        cell.require_healthy()?;
        if old.artifact != next.artifact {
            cell.require_unpinned()?;
        }
    }
    Ok(())
}

fn eligible(record: &RetentionGenerationRecord) -> Option<&RetentionArtifactBinding> {
    if record.state == RetentionLifecycleState::Reclaimed {
        None
    } else {
        record.artifact.as_ref()
    }
}

fn quote(record: &RetentionGenerationRecord, artifact: &RetentionArtifactBinding) -> Result<usize> {
    let mut bytes = memory::sum([
        size_of::<CapturedRetentionArtifact>(),
        128,
        record.descriptor.provider.allocation_bytes(),
        256, // fixed BLAKE3 descriptor digest strings and allocator envelopes
        digest_bytes(&record.descriptor.config_digest)?,
        digest_bytes(&artifact.manifest_digest)?,
    ])?;
    if let Some(binding) = &artifact.encryption {
        bytes = add(bytes, digest_bytes(&binding.encrypted_manifest_digest)?)?;
    }
    Ok(bytes)
}

fn digest_bytes(digest: &Digest) -> Result<usize> {
    memory::sum([
        digest.algorithm.capacity(),
        digest.value.capacity(),
        // Allocator envelopes for two independently owned digest strings.
        2 * size_of::<[usize; 4]>(),
    ])
}
fn add(a: usize, b: usize) -> Result<usize> {
    a.checked_add(b).ok_or_else(allocation_failed)
}
fn require_parent(sponsor: &SharedMemoryBudget, original: &SharedMemoryBudget) -> Result<()> {
    if sponsor.shares_account(original) {
        Ok(())
    } else {
        Err(StableError::new(
            "RETENTION_ARTIFACT_SNAPSHOT_PARENT",
            "retention snapshot requires the original memory account",
        ))
    }
}
fn allocation_failed() -> StableError {
    StableError {
        code: "RETENTION_ARTIFACT_SNAPSHOT_MEMORY".into(),
        message: "retention snapshot allocation admission failed".into(),
        retryable: true,
    }
}
fn busy() -> StableError {
    StableError {
        code: "RETENTION_ARTIFACT_SNAPSHOT_BUSY".into(),
        message: "retention generation is leased or catalog is busy".into(),
        retryable: true,
    }
}
fn poisoned() -> StableError {
    StableError::new(
        "RETENTION_ARTIFACT_SNAPSHOT_POISONED",
        "retention snapshot protection is invalid",
    )
}
