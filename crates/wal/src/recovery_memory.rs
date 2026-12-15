use std::{
    mem::size_of,
    sync::Arc,
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
};

use cognivium_common::{MemoryReservation, MemoryUsage, Result, SharedMemoryBudget, StableError};
use serde::Serialize;

use crate::RecoveredFrame;

#[cfg(test)]
mod bench;

pub(crate) const READER_BUFFER_BYTES: usize = 64 * 1024;
const ALLOCATION_ENVELOPE_BYTES: usize = size_of::<[usize; 8]>();
const FRAME_COLLECTION_SLOTS: usize = 4;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct WalRecoveryMemorySnapshot {
    pub memory: MemoryUsage,
    pub reader_admissions_total: u64,
    pub frame_admissions_total: u64,
    pub frames_delivered_total: u64,
    pub rejections_total: u64,
    pub allocation_failures_total: u64,
    pub maximum_frame_request_bytes: usize,
}

#[derive(Debug, Default)]
struct Counters {
    reader_admissions: AtomicU64,
    frame_admissions: AtomicU64,
    frames_delivered: AtomicU64,
    rejections: AtomicU64,
    allocation_failures: AtomicU64,
    maximum_frame_request_bytes: AtomicUsize,
}

/// Cloneable capability for one WAL recovery-memory domain. Reservations remain
/// charged to the same account after a frame is moved into a caller collection.
#[derive(Debug, Clone)]
pub struct WalRecoveryMemory {
    budget: SharedMemoryBudget,
    counters: Arc<Counters>,
}

impl WalRecoveryMemory {
    pub(crate) fn shares_account(&self, other: &Self) -> bool {
        self.budget.shares_account(&other.budget)
    }
    pub fn adapter_recovery_bytes(payload_bytes: usize, decoder_bytes: usize) -> Result<usize> {
        reader_charge_bytes()?
            .checked_add(frame_charge_bytes(payload_bytes)?)
            .and_then(|bytes| bytes.checked_add(decoder_bytes))
            .ok_or_else(size_overflow)
    }
    pub fn reserve_adapter_decode(&self, bytes: usize) -> Result<MemoryReservation> {
        self.reserve(bytes)
    }
    pub fn standalone(limit_bytes: usize) -> Self {
        Self::from_budget(SharedMemoryBudget::new(limit_bytes))
    }

    pub fn from_budget(budget: SharedMemoryBudget) -> Self {
        Self {
            budget,
            counters: Arc::new(Counters::default()),
        }
    }

    pub fn snapshot(&self) -> WalRecoveryMemorySnapshot {
        WalRecoveryMemorySnapshot {
            memory: self.budget.usage(),
            reader_admissions_total: load(&self.counters.reader_admissions),
            frame_admissions_total: load(&self.counters.frame_admissions),
            frames_delivered_total: load(&self.counters.frames_delivered),
            rejections_total: load(&self.counters.rejections),
            allocation_failures_total: load(&self.counters.allocation_failures),
            maximum_frame_request_bytes: self
                .counters
                .maximum_frame_request_bytes
                .load(Ordering::Relaxed),
        }
    }

    pub(crate) fn validate_limit(&self, expected_bytes: usize) -> Result<()> {
        if self.budget.usage().limit != expected_bytes {
            return Err(StableError::new(
                "INVALID_CONFIG",
                "WAL recovery-memory capability does not match configuration",
            ));
        }
        Ok(())
    }

    pub(crate) fn reserve_reader_buffer(&self) -> Result<MemoryReservation> {
        let bytes = reader_charge_bytes()?;
        let reservation = self.reserve(bytes)?;
        increment(&self.counters.reader_admissions);
        Ok(reservation)
    }

    pub(crate) fn reserve_frame(&self, payload_bytes: usize) -> Result<MemoryReservation> {
        let bytes = frame_charge_bytes(payload_bytes)?;
        self.counters
            .maximum_frame_request_bytes
            .fetch_max(bytes, Ordering::Relaxed);
        let reservation = self.reserve(bytes)?;
        increment(&self.counters.frame_admissions);
        Ok(reservation)
    }

    pub(crate) fn delivered(&self) {
        increment(&self.counters.frames_delivered);
    }

    pub(crate) fn push_frame(
        &self,
        frames: &mut Vec<RecoveredFrame>,
        frame: RecoveredFrame,
    ) -> Result<()> {
        frames
            .try_reserve(1)
            .map_err(|_| self.allocation_failed())?;
        frames.push(frame);
        Ok(())
    }

    pub(crate) fn allocation_failed(&self) -> StableError {
        increment(&self.counters.allocation_failures);
        StableError {
            code: "MEMORY_ALLOCATION_FAILED".into(),
            message: "WAL recovery payload allocation failed".into(),
            retryable: true,
        }
    }

    fn reserve(&self, bytes: usize) -> Result<MemoryReservation> {
        self.budget.reserve(bytes).inspect_err(|_| {
            increment(&self.counters.rejections);
        })
    }
}

pub(crate) fn reader_charge_bytes() -> Result<usize> {
    READER_BUFFER_BYTES
        .checked_add(ALLOCATION_ENVELOPE_BYTES)
        .ok_or_else(size_overflow)
}

pub(crate) fn frame_charge_bytes(payload_bytes: usize) -> Result<usize> {
    size_of::<RecoveredFrame>()
        .checked_mul(FRAME_COLLECTION_SLOTS)
        .and_then(|bytes| bytes.checked_add(ALLOCATION_ENVELOPE_BYTES))
        .and_then(|bytes| bytes.checked_add(payload_bytes))
        .ok_or_else(size_overflow)
}

fn size_overflow() -> StableError {
    StableError::new(
        "MEMORY_SIZE_OVERFLOW",
        "WAL recovery allocation charge exceeds address space",
    )
}

fn increment(counter: &AtomicU64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(1))
    });
}

fn load(counter: &AtomicU64) -> u64 {
    counter.load(Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn child_competes_with_parent_and_every_owner_releases() {
        let parent = SharedMemoryBudget::new(1024);
        let memory = WalRecoveryMemory::from_budget(parent.child(768));
        let reader = memory.reserve_reader_buffer().unwrap_err();
        assert_eq!(reader.code, "MEMORY_BUDGET_EXCEEDED");
        assert_eq!(memory.snapshot().rejections_total, 1);
        assert_eq!(parent.usage().used, 0);

        let parent = SharedMemoryBudget::new(256 * 1024);
        let memory = WalRecoveryMemory::from_budget(parent.child(256 * 1024));
        let reservation = memory.reserve_frame(1024).unwrap();
        assert!(memory.snapshot().memory.used > 1024);
        assert_eq!(parent.usage().used, memory.snapshot().memory.used);
        drop(reservation);
        assert_eq!(memory.snapshot().memory.used, 0);
        assert_eq!(parent.usage().used, 0);
    }
}

#[cfg(test)]
mod adapter_tests {
    use super::*;
    #[test]
    fn adapter_decoder_transfers_frame_ancestry_and_releases_after_frame_drop() {
        let parent = SharedMemoryBudget::new(256 * 1024);
        let memory = WalRecoveryMemory::from_budget(parent.child(256 * 1024));
        let charge = frame_charge_bytes(16).unwrap();
        let mut frame = RecoveredFrame {
            segment_id: 1,
            format_version: 2,
            commit_seq: 1,
            offset: 0,
            payload: vec![0; 16],
            _memory: Some(memory.reserve_frame(16).unwrap()),
        };
        let decoder = frame.take_decoder_memory(4096).unwrap();
        assert_eq!(parent.usage().used, charge + 4096);
        drop(frame);
        assert_eq!(parent.usage().used, 4096);
        assert_eq!(memory.snapshot().memory.used, 4096);
        drop(decoder);
        assert_eq!(parent.usage().used, 0);
        assert_eq!(memory.snapshot().memory.used, 0);
    }
    #[test]
    fn adapter_rejects_parent_pressure_missing_owner_and_size_overflow() {
        let charge = frame_charge_bytes(16).unwrap();
        let parent = SharedMemoryBudget::new(charge + 4095);
        let memory = WalRecoveryMemory::from_budget(parent.child(256 * 1024));
        let mut frame = RecoveredFrame {
            segment_id: 1,
            format_version: 2,
            commit_seq: 1,
            offset: 0,
            payload: vec![0; 16],
            _memory: Some(memory.reserve_frame(16).unwrap()),
        };
        assert!(frame.take_decoder_memory(4096).is_err());
        assert_eq!(parent.usage().used, charge);
        drop(frame._memory.take());
        assert_eq!(
            frame.take_decoder_memory(1).unwrap_err().code,
            "WAL_MEMORY_OWNER_REQUIRED"
        );
        assert_eq!(parent.usage().used, 0);
        assert!(WalRecoveryMemory::adapter_recovery_bytes(usize::MAX, 1).is_err());
        assert!(WalRecoveryMemory::adapter_recovery_bytes(1, usize::MAX).is_err());
    }
}
