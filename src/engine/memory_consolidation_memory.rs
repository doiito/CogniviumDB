use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{MemoryReservation, MemoryUsage, SharedMemoryBudget};
use serde::Serialize;

use super::*;

#[derive(Debug)]
pub(super) struct MemoryConsolidationMemory {
    budget: SharedMemoryBudget,
    role: MemoryConsolidationMemoryRole,
    admissions: AtomicU64,
    rejections: AtomicU64,
    last_required_bytes: AtomicU64,
    maximum_required_bytes: AtomicU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MemoryConsolidationMemoryRole {
    Online,
    Replay,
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
    #[cfg(test)]
    pub(super) fn test_budget(&self) -> &SharedMemoryBudget {
        &self.budget
    }

    pub(super) fn new(budget: SharedMemoryBudget) -> Self {
        Self::with_role(budget, MemoryConsolidationMemoryRole::Online)
    }

    pub(super) fn new_replay(budget: SharedMemoryBudget) -> Self {
        Self::with_role(budget, MemoryConsolidationMemoryRole::Replay)
    }

    fn with_role(budget: SharedMemoryBudget, role: MemoryConsolidationMemoryRole) -> Self {
        Self {
            budget,
            role,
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
            self.memory_error(error)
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

    fn memory_error(&self, error: cognivium_common::StableError) -> Error {
        Error::Backpressure {
            code: self.error_code().into(),
            message: format!("{} allocation was not admitted: {error}", self.label()),
        }
    }

    const fn error_code(&self) -> &'static str {
        match self.role {
            MemoryConsolidationMemoryRole::Online => "MEMORY_CONSOLIDATION_MEMORY",
            MemoryConsolidationMemoryRole::Replay => "MEMORY_CONSOLIDATION_REPLAY_MEMORY",
        }
    }

    const fn label(&self) -> &'static str {
        match self.role {
            MemoryConsolidationMemoryRole::Online => "memory consolidation",
            MemoryConsolidationMemoryRole::Replay => "memory consolidation replay",
        }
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
                self.owner.memory_error(error)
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
            code: self.owner.error_code().into(),
            message: format!("{} planning allocation failed: {error}", self.owner.label()),
        }
    }
}
