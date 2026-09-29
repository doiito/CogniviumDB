use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{MemoryReservation, MemoryUsage, SharedMemoryBudget};
use serde::Serialize;

use super::*;

#[derive(Debug)]
pub(super) struct MemoryConsolidationMemory {
    budget: SharedMemoryBudget,
    admissions: AtomicU64,
    rejections: AtomicU64,
    last_required_bytes: AtomicU64,
    maximum_required_bytes: AtomicU64,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct MemoryConsolidationMemorySnapshot {
    pub memory: MemoryUsage,
    pub admissions: u64,
    pub rejections: u64,
    pub last_required_bytes: u64,
    pub maximum_required_bytes: u64,
}

#[derive(Debug)]
pub(super) struct MemoryConsolidationAdmission<'a> {
    owner: &'a MemoryConsolidationMemory,
    reservation: MemoryReservation,
    counted: bool,
}

impl MemoryConsolidationMemory {
    pub(super) fn new(budget: SharedMemoryBudget) -> Self {
        Self {
            budget,
            admissions: AtomicU64::new(0),
            rejections: AtomicU64::new(0),
            last_required_bytes: AtomicU64::new(0),
            maximum_required_bytes: AtomicU64::new(0),
        }
    }

    pub(super) fn begin(&self, required_bytes: usize) -> Result<MemoryConsolidationAdmission<'_>> {
        self.observe(required_bytes);
        let reservation = self.budget.reserve(required_bytes).map_err(|error| {
            self.rejections.fetch_add(1, Ordering::Relaxed);
            memory_error(error)
        })?;
        Ok(MemoryConsolidationAdmission {
            owner: self,
            reservation,
            counted: false,
        })
    }

    pub(super) fn snapshot(&self) -> MemoryConsolidationMemorySnapshot {
        MemoryConsolidationMemorySnapshot {
            memory: self.budget.usage(),
            admissions: self.admissions.load(Ordering::Relaxed),
            rejections: self.rejections.load(Ordering::Relaxed),
            last_required_bytes: self.last_required_bytes.load(Ordering::Relaxed),
            maximum_required_bytes: self.maximum_required_bytes.load(Ordering::Relaxed),
        }
    }

    fn observe(&self, bytes: usize) {
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        self.last_required_bytes.store(bytes, Ordering::Relaxed);
        self.maximum_required_bytes
            .fetch_max(bytes, Ordering::Relaxed);
    }
}

impl MemoryConsolidationAdmission<'_> {
    pub(super) fn grow_to(&mut self, required_bytes: usize) -> Result<()> {
        self.owner.observe(required_bytes);
        if required_bytes <= self.reservation.bytes() {
            return Ok(());
        }
        self.reservation
            .grow(required_bytes - self.reservation.bytes())
            .map_err(|error| {
                self.owner.rejections.fetch_add(1, Ordering::Relaxed);
                memory_error(error)
            })
    }

    pub(super) fn accept(&mut self) {
        if !self.counted {
            self.owner.admissions.fetch_add(1, Ordering::Relaxed);
            self.counted = true;
        }
    }

    pub(super) fn reject_allocation(&self, error: &std::collections::TryReserveError) -> Error {
        self.owner.rejections.fetch_add(1, Ordering::Relaxed);
        Error::Backpressure {
            code: "MEMORY_CONSOLIDATION_MEMORY".into(),
            message: format!("memory consolidation planning allocation failed: {error}"),
        }
    }
}

fn memory_error(error: cognivium_common::StableError) -> Error {
    Error::Backpressure {
        code: "MEMORY_CONSOLIDATION_MEMORY".into(),
        message: format!("memory consolidation allocation was not admitted: {error}"),
    }
}
