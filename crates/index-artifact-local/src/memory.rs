use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{MemoryReservation, MemoryUsage, Result, SharedMemoryBudget, StableError};

const MANIFEST_WORKING_MULTIPLIER: usize = 4;
const MANIFEST_FIXED_OVERHEAD: usize = 512;
const SNAPSHOT_ENTRY_OVERHEAD: usize = 128;
const SNAPSHOT_FIXED_OVERHEAD: usize = 256;
const RANGE_ENTRY_OVERHEAD: usize = 1_024;
const RANGE_SNAPSHOT_FIXED_OVERHEAD: usize = 1_024;

#[derive(Debug, Clone)]
pub struct ArtifactLoadMemory {
    budget: SharedMemoryBudget,
    manifest_admissions: Arc<AtomicU64>,
    snapshot_admissions: Arc<AtomicU64>,
    range_snapshot_admissions: Arc<AtomicU64>,
    verification_admissions: Arc<AtomicU64>,
    reconcile_admissions: Arc<AtomicU64>,
    generation_guard_admissions: Arc<AtomicU64>,
    rejections: Arc<AtomicU64>,
}

#[derive(Debug, Clone, Copy, serde::Serialize, PartialEq, Eq)]
pub struct ArtifactLoadMemorySnapshot {
    pub memory: MemoryUsage,
    pub manifest_admissions: u64,
    pub snapshot_admissions: u64,
    pub range_snapshot_admissions: u64,
    pub verification_admissions: u64,
    pub reconcile_admissions: u64,
    pub generation_guard_admissions: u64,
    pub rejections: u64,
}

#[derive(Debug)]
pub(crate) struct ArtifactLoadReservation(MemoryReservation);

impl ArtifactLoadReservation {
    pub(crate) fn into_memory(self) -> MemoryReservation {
        self.0
    }

    pub(crate) fn into_prepaid_budget(self) -> SharedMemoryBudget {
        self.0.into_prepaid_budget()
    }

    pub(crate) fn bytes(&self) -> usize {
        self.0.bytes()
    }

    pub(crate) fn shrink_to(&mut self, bytes: usize) -> Result<()> {
        if bytes > self.0.bytes() {
            return Err(memory_size_overflow());
        }
        self.0.shrink(self.0.bytes() - bytes)
    }
}

impl crate::LocalArtifactStore {
    /// Charges batch identities/owners against this store's original load pool
    /// and its actual process parent, not a freshly created child account.
    pub fn reserve_reclamation_batch_memory(&self, bytes: usize) -> Result<MemoryReservation> {
        self.require_writable()?;
        self.load_memory
            .reserve_reconcile(bytes)
            .map(ArtifactLoadReservation::into_memory)
    }
}

impl ArtifactLoadMemory {
    pub fn new(budget: SharedMemoryBudget) -> Self {
        Self {
            budget,
            manifest_admissions: Arc::new(AtomicU64::new(0)),
            snapshot_admissions: Arc::new(AtomicU64::new(0)),
            range_snapshot_admissions: Arc::new(AtomicU64::new(0)),
            verification_admissions: Arc::new(AtomicU64::new(0)),
            reconcile_admissions: Arc::new(AtomicU64::new(0)),
            generation_guard_admissions: Arc::new(AtomicU64::new(0)),
            rejections: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn isolated(limit: usize) -> Self {
        Self::new(SharedMemoryBudget::new(limit))
    }

    pub(crate) fn budget(&self) -> &SharedMemoryBudget {
        &self.budget
    }

    pub fn snapshot(&self) -> ArtifactLoadMemorySnapshot {
        ArtifactLoadMemorySnapshot {
            memory: self.budget.usage(),
            manifest_admissions: self.manifest_admissions.load(Ordering::Relaxed),
            snapshot_admissions: self.snapshot_admissions.load(Ordering::Relaxed),
            range_snapshot_admissions: self.range_snapshot_admissions.load(Ordering::Relaxed),
            verification_admissions: self.verification_admissions.load(Ordering::Relaxed),
            reconcile_admissions: self.reconcile_admissions.load(Ordering::Relaxed),
            generation_guard_admissions: self.generation_guard_admissions.load(Ordering::Relaxed),
            rejections: self.rejections.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn reserve_manifest(&self, bytes: usize) -> Result<ArtifactLoadReservation> {
        self.reserve(bytes, &self.manifest_admissions)
    }

    pub(crate) fn reserve_snapshot(&self, bytes: usize) -> Result<ArtifactLoadReservation> {
        self.reserve(bytes, &self.snapshot_admissions)
    }

    pub(crate) fn reserve_range_snapshot(&self, bytes: usize) -> Result<ArtifactLoadReservation> {
        self.reserve(bytes, &self.range_snapshot_admissions)
    }

    pub(crate) fn reserve_verification(&self, bytes: usize) -> Result<ArtifactLoadReservation> {
        self.reserve(bytes, &self.verification_admissions)
    }

    pub(crate) fn reserve_reconcile(&self, bytes: usize) -> Result<ArtifactLoadReservation> {
        self.reserve(bytes, &self.reconcile_admissions)
    }

    pub(crate) fn reserve_generation_guard(&self, bytes: usize) -> Result<ArtifactLoadReservation> {
        self.reserve(bytes, &self.generation_guard_admissions)
    }

    fn reserve(&self, bytes: usize, admissions: &AtomicU64) -> Result<ArtifactLoadReservation> {
        self.budget
            .reserve(bytes)
            .map(|reservation| {
                admissions.fetch_add(1, Ordering::Relaxed);
                ArtifactLoadReservation(reservation)
            })
            .map_err(|error| {
                self.rejections.fetch_add(1, Ordering::Relaxed);
                StableError {
                    code: "ARTIFACT_MEMORY".into(),
                    message: format!(
                        "index artifact load memory admission failed: {}",
                        error.message
                    ),
                    retryable: true,
                }
            })
    }
}

pub(crate) fn manifest_working_charge(encoded_bytes: usize) -> Result<usize> {
    encoded_bytes
        .checked_mul(MANIFEST_WORKING_MULTIPLIER)
        .and_then(|bytes| bytes.checked_add(MANIFEST_FIXED_OVERHEAD))
        .ok_or_else(memory_size_overflow)
}

pub(crate) fn snapshot_charge(
    payload_bytes: u64,
    manifest_encoded_bytes: usize,
    file_count: usize,
) -> Result<usize> {
    let payload_bytes = usize::try_from(payload_bytes).map_err(|_| memory_size_overflow())?;
    let manifest = manifest_working_charge(manifest_encoded_bytes)?;
    let entries = file_count
        .checked_mul(SNAPSHOT_ENTRY_OVERHEAD)
        .ok_or_else(memory_size_overflow)?;
    payload_bytes
        .checked_add(manifest)
        .and_then(|bytes| bytes.checked_add(entries))
        .and_then(|bytes| bytes.checked_add(SNAPSHOT_FIXED_OVERHEAD))
        .and_then(|bytes| bytes.checked_add(size_of::<ArtifactLoadReservation>()))
        .ok_or_else(memory_size_overflow)
}

pub(crate) fn range_snapshot_charge(
    manifest_encoded_bytes: usize,
    file_count: usize,
) -> Result<usize> {
    let manifest = manifest_working_charge(manifest_encoded_bytes)?;
    let entries = file_count
        .checked_mul(RANGE_ENTRY_OVERHEAD)
        .ok_or_else(memory_size_overflow)?;
    manifest
        .checked_add(entries)
        .and_then(|bytes| bytes.checked_add(RANGE_SNAPSHOT_FIXED_OVERHEAD))
        .and_then(|bytes| bytes.checked_add(size_of::<ArtifactLoadReservation>()))
        .ok_or_else(memory_size_overflow)
}

pub(crate) fn range_open_peak_charge(
    manifest_encoded_bytes: usize,
    file_count: usize,
    verification_buffer_bytes: usize,
) -> Result<usize> {
    range_snapshot_charge(manifest_encoded_bytes, file_count)?
        .checked_add(verification_buffer_bytes)
        .ok_or_else(memory_size_overflow)
}

fn memory_size_overflow() -> StableError {
    StableError::new(
        "ARTIFACT_MEMORY_SIZE",
        "index artifact load memory charge exceeds the address space",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn charges_are_checked_monotonic_and_cover_payload() {
        assert!(manifest_working_charge(1).unwrap() > 1);
        let small = snapshot_charge(1, 128, 1).unwrap();
        let more_payload = snapshot_charge(2, 128, 1).unwrap();
        let more_manifest = snapshot_charge(2, 129, 1).unwrap();
        let more_files = snapshot_charge(2, 129, 2).unwrap();
        assert!(small >= 1);
        assert!(more_payload > small);
        assert!(more_manifest > more_payload);
        assert!(more_files > more_manifest);
        assert_eq!(
            snapshot_charge(u64::MAX, usize::MAX, usize::MAX)
                .unwrap_err()
                .code,
            "ARTIFACT_MEMORY_SIZE"
        );
        let range = range_snapshot_charge(129, 2).unwrap();
        assert!(range < snapshot_charge(1024 * 1024, 129, 2).unwrap());
        assert_eq!(
            range_open_peak_charge(129, 2, 128 * 1024).unwrap(),
            range + 128 * 1024
        );
        assert_eq!(
            range_open_peak_charge(usize::MAX, usize::MAX, usize::MAX)
                .unwrap_err()
                .code,
            "ARTIFACT_MEMORY_SIZE"
        );
    }

    #[test]
    fn clones_share_parent_and_last_reservation_releases() {
        let parent = SharedMemoryBudget::new(1_024);
        let memory = ArtifactLoadMemory::new(parent.child(1_024));
        let first = Arc::new(memory.reserve_snapshot(512).unwrap());
        let second = first.clone();
        assert_eq!(memory.snapshot().memory.used, 512);
        assert_eq!(parent.usage().used, 512);
        drop(first);
        assert_eq!(memory.snapshot().memory.used, 512);
        drop(second);
        assert_eq!(memory.snapshot().memory.used, 0);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn rejection_is_retryable_counted_and_retry_succeeds() {
        let memory = ArtifactLoadMemory::isolated(512);
        let held = memory.reserve_snapshot(400).unwrap();
        let error = memory.reserve_snapshot(200).unwrap_err();
        assert_eq!(error.code, "ARTIFACT_MEMORY");
        assert!(error.retryable);
        assert_eq!(memory.snapshot().rejections, 1);
        drop(held);
        let retry = memory.reserve_snapshot(512).unwrap();
        assert_eq!(memory.snapshot().snapshot_admissions, 2);
        assert_eq!(memory.snapshot().memory.used, 512);
        drop(retry);
        assert_eq!(memory.snapshot().memory.used, 0);
    }
}
