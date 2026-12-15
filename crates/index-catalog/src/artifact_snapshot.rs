//! Owned immutable inputs and logical leases. Physical directory locks remain
//! the artifact store's responsibility; capture performs no provider or I/O work.
mod registry;
pub(super) use registry::Registry;

use super::*;
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use cognivium_index_api::{FormatVersion, descriptor_digest};
use cognivium_types::ProviderId;
use std::fmt;
use std::sync::TryLockError;

pub struct CapturedIndexArtifact {
    index_id: IndexId,
    generation: Generation,
    provider: ProviderId,
    format: FormatVersion,
    descriptor_digest: Digest,
    config_digest: Digest,
    manifest_digest: Digest,
    encryption: Option<GenerationArtifactEncryption>,
    artifact_watermark: IndexWatermark,
    total_bytes: u64,
    verification: IndexVerificationReport,
    lifecycle: LifecycleState,
    record_watermark: IndexWatermark,
    target_seq: CommitSeq,
}

impl CapturedIndexArtifact {
    pub fn index_id(&self) -> &IndexId {
        &self.index_id
    }
    pub fn generation(&self) -> Generation {
        self.generation
    }
    pub fn provider(&self) -> &ProviderId {
        &self.provider
    }
    pub fn format(&self) -> FormatVersion {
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
    pub fn encryption(&self) -> Option<&GenerationArtifactEncryption> {
        self.encryption.as_ref()
    }
    pub fn artifact_watermark(&self) -> IndexWatermark {
        self.artifact_watermark
    }
    pub fn total_bytes(&self) -> u64 {
        self.total_bytes
    }
    pub fn verification(&self) -> &IndexVerificationReport {
        &self.verification
    }
    pub fn lifecycle(&self) -> LifecycleState {
        self.lifecycle
    }
    pub fn record_watermark(&self) -> IndexWatermark {
        self.record_watermark
    }
    pub fn target_seq(&self) -> CommitSeq {
        self.target_seq
    }
}

impl fmt::Debug for CapturedIndexArtifact {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CapturedIndexArtifact")
            .field("lifecycle", &self.lifecycle)
            .field("total_bytes", &self.total_bytes)
            .finish_non_exhaustive()
    }
}

struct SnapshotData {
    bindings: Vec<CapturedIndexArtifact>,
    // Fields drop in declaration order: allocations precede their sponsor.
    _memory: MemoryReservation,
}

struct SnapshotOwner {
    data: Arc<SnapshotData>,
    identity: Arc<()>,
    registration: Option<registry::Registration>,
}

/// Clones share one logical lease and one retained allocation charge. The last
/// clone releases its lease without acquiring the Catalog read/write lock.
#[derive(Clone)]
pub struct IndexArtifactSnapshot(Arc<SnapshotOwner>);

impl fmt::Debug for IndexArtifactSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IndexArtifactSnapshot")
            .field("bindings", &self.bindings().len())
            .finish_non_exhaustive()
    }
}

impl IndexArtifactSnapshot {
    pub fn bindings(&self) -> &[CapturedIndexArtifact] {
        &self.0.data.bindings
    }

    /// Validates provenance and, for nonempty leases, registry health without
    /// taking the Catalog state lock. This does not authenticate physical data.
    pub fn require_owner(&self, catalog: &IndexCatalog) -> Result<()> {
        if !Arc::ptr_eq(&self.0.identity, &catalog.identity) {
            return Err(StableError::new(
                "INDEX_ARTIFACT_SNAPSHOT_OWNER",
                "artifact snapshot belongs to another catalog",
            ));
        }
        if let Some(registration) = &self.0.registration {
            registration.require_healthy()?;
        }
        Ok(())
    }
}

/// Audit authority for two captures around an external operation. This value
/// neither pins a binding nor proves anything about artifact-store file locks.
#[derive(Clone)]
pub struct IndexArtifactSnapshotDependencyCapture {
    identity: Arc<()>,
    epoch: u64,
    owners: usize,
    bindings: usize,
}

impl IndexArtifactSnapshotDependencyCapture {
    pub fn owners(&self) -> usize {
        self.owners
    }
    pub fn bindings(&self) -> usize {
        self.bindings
    }
    pub fn same_authority(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.identity, &other.identity)
            && (self.epoch, self.owners, self.bindings)
                == (other.epoch, other.owners, other.bindings)
    }
}

impl fmt::Debug for IndexArtifactSnapshotDependencyCapture {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IndexArtifactSnapshotDependencyCapture")
            .field("owners", &self.owners)
            .field("bindings", &self.bindings)
            .finish_non_exhaustive()
    }
}

impl IndexCatalog {
    /// Captures sorted compact immutable bindings for every nonreclaimed
    /// artifact. Metadata scan is O(history + bound metadata); provider_config
    /// and capability trees are not cloned. All dynamic allocations are prepaid
    /// by the original caller account. No provider callbacks or filesystem work.
    ///
    /// A durable owner MUST hold its mutation gate across capture as well as
    /// destructive preflight/WAL/apply, so a lease cannot enter the WAL window.
    pub fn capture_artifact_snapshot(
        &self,
        memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<IndexArtifactSnapshot> {
        deadline.check()?;
        let mut state = self.state.try_write().map_err(catalog_lock_error)?;
        if let Some(registry) = &state.artifact_snapshots {
            registry.audit()?;
        }
        let mut count = 0usize;
        let mut bytes =
            size_of::<SnapshotOwner>() + size_of::<SnapshotData>() + 4 * size_of::<usize>() + 128;
        for ((id, generation), record) in &state.entries {
            deadline.check()?;
            if let Some(artifact) = eligible(record) {
                if record.descriptor.id != *id || record.descriptor.generation != *generation {
                    return Err(corrupt());
                }
                count = add(count, 1)?;
                bytes = add(bytes, quote_record(record, artifact)?)?;
            }
        }
        // Reject a foreign nonempty sponsor before charging or cloning from it.
        if count != 0
            && let Some(registry) = &state.artifact_snapshots
        {
            registry.require_parent(memory)?;
        }
        let retained = memory.reserve(bytes)?;
        let mut rows = Vec::new();
        rows.try_reserve_exact(count)
            .map_err(|_| allocation_failed())?;
        if rows.capacity() != count {
            return Err(allocation_failed());
        }
        for record in state.entries.values() {
            deadline.check()?;
            let Some(artifact) = eligible(record) else {
                continue;
            };
            let descriptor = &record.descriptor;
            rows.push(CapturedIndexArtifact {
                index_id: descriptor.id.clone(),
                generation: descriptor.generation,
                provider: descriptor.provider.clone(),
                format: descriptor.format,
                descriptor_digest: descriptor_digest(descriptor)?,
                config_digest: descriptor.config_digest.clone(),
                manifest_digest: artifact.manifest_digest.clone(),
                encryption: artifact.encryption.as_deref().cloned(),
                artifact_watermark: artifact.watermark,
                total_bytes: artifact.total_bytes,
                verification: artifact.verification.clone(),
                lifecycle: record.state,
                record_watermark: record.watermark,
                target_seq: record.target_seq,
            });
        }
        deadline.check()?;
        let data = Arc::new(SnapshotData {
            bindings: rows,
            _memory: retained,
        });
        let registry = if count == 0 {
            None
        } else {
            Some(match state.artifact_snapshots.as_ref() {
                Some(existing) => existing.clone(),
                None => Registry::new(memory)?,
            })
        };
        let registration = registry
            .as_ref()
            .map(|registry| registry.register(&data, deadline))
            .transpose()?;
        deadline.check()?;
        let snapshot = IndexArtifactSnapshot(Arc::new(SnapshotOwner {
            data,
            identity: self.identity.clone(),
            registration,
        }));
        if state.artifact_snapshots.is_none() {
            state.artifact_snapshots = registry;
        }
        Ok(snapshot)
    }

    pub fn capture_artifact_snapshot_dependencies(
        &self,
    ) -> Result<IndexArtifactSnapshotDependencyCapture> {
        let state = self.state.try_read().map_err(catalog_lock_error)?;
        let (epoch, owners, bindings) = state
            .artifact_snapshots
            .as_ref()
            .map(|registry| registry.audit())
            .transpose()?
            .unwrap_or((0, 0, 0));
        Ok(IndexArtifactSnapshotDependencyCapture {
            identity: self.identity.clone(),
            epoch,
            owners,
            bindings,
        })
    }
}

fn eligible(record: &GenerationRecord) -> Option<&GenerationArtifact> {
    (record.state != LifecycleState::Reclaimed)
        .then_some(record.artifact.as_ref())
        .flatten()
}

fn quote_record(record: &GenerationRecord, artifact: &GenerationArtifact) -> Result<usize> {
    let descriptor = &record.descriptor;
    let mut strings = add(
        descriptor.id.as_str().len(),
        descriptor.provider.as_str().len(),
    )?;
    for digest in [&descriptor.config_digest, &artifact.manifest_digest]
        .into_iter()
        .chain(
            artifact
                .encryption
                .as_deref()
                .map(|v| &v.encrypted_manifest_digest),
        )
    {
        strings = add(strings, add(digest.algorithm.len(), digest.value.len())?)?;
    }
    // JSON's worst six-byte escape and capacity growth need <=12x the input;
    // permanent cloned strings need <=2x. Fixed enum/numeric fields, computed
    // descriptor digest and allocation headers are covered by the 4096 envelope.
    add(
        size_of::<CapturedIndexArtifact>() + 4096,
        strings.checked_mul(16).ok_or_else(allocation_failed)?,
    )
}

fn add(a: usize, b: usize) -> Result<usize> {
    a.checked_add(b).ok_or_else(allocation_failed)
}
fn allocation_failed() -> StableError {
    StableError::new(
        "INDEX_ARTIFACT_SNAPSHOT_ALLOCATION",
        "artifact snapshot allocation exceeds admitted capacity",
    )
}
fn catalog_lock_error<T>(error: TryLockError<T>) -> StableError {
    match error {
        TryLockError::WouldBlock => busy("index catalog is busy"),
        TryLockError::Poisoned(_) => {
            StableError::new("LOCK_POISONED", "index catalog lock poisoned")
        }
    }
}
fn busy(message: &str) -> StableError {
    StableError {
        code: "INDEX_ARTIFACT_SNAPSHOT_BUSY".into(),
        message: message.into(),
        retryable: true,
    }
}
fn corrupt() -> StableError {
    StableError::new(
        "INDEX_ARTIFACT_SNAPSHOT_CORRUPT",
        "artifact snapshot registry requires recovery",
    )
}

pub(super) fn require_unpinned(
    state: &State,
    index_id: &IndexId,
    generations: &[Generation],
) -> Result<()> {
    if generations.is_empty() {
        return Ok(());
    }
    if let Some(registry) = &state.artifact_snapshots {
        registry.require_unpinned(index_id, generations)?;
    }
    Ok(())
}
