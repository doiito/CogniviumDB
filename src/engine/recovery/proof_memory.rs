use std::{
    mem::size_of,
    sync::Arc,
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
};

use cognivium_common::{MemoryReservation, MemoryUsage, SharedMemoryBudget, StableError};
use serde::Serialize;

use super::{Error, RecoveryConfig, Result};

pub(super) const CANONICAL_BUFFER_BYTES: usize = 8 * 1024;
const ALLOCATION_ENVELOPE_BYTES: usize = size_of::<[usize; 8]>();
const PROOF_TABLE_COUNT: usize = 2;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct RecoveryProofMemorySnapshot {
    pub memory: MemoryUsage,
    pub attempts_total: u64,
    pub completions_total: u64,
    pub allocation_admissions_total: u64,
    pub rejections_total: u64,
    pub allocation_failures_total: u64,
    pub maximum_allocation_request_bytes: usize,
}

#[derive(Debug, Default)]
struct Counters {
    attempts: AtomicU64,
    completions: AtomicU64,
    allocation_admissions: AtomicU64,
    rejections: AtomicU64,
    allocation_failures: AtomicU64,
    maximum_allocation_request_bytes: AtomicUsize,
}

#[derive(Debug, Clone)]
pub(in crate::engine) struct RecoveryProofMemory {
    budget: SharedMemoryBudget,
    counters: Arc<Counters>,
}

impl RecoveryProofMemory {
    pub(in crate::engine) fn required_limit(config: &RecoveryConfig) -> Result<usize> {
        let table = cognivium_common::ordinal_proof::OrdinalProofTable::maximum_governed_charge(
            config.proof_budget_bytes,
            PROOF_TABLE_COUNT,
        )
        .map_err(invalid_memory_config)?;
        table
            .checked_add(canonical_charge_bytes()?)
            .ok_or_else(|| Error::InvalidInput("recovery proof memory limit overflow".into()))
    }

    #[cfg(test)]
    pub(super) fn standalone(config: &RecoveryConfig) -> Result<Self> {
        let limit = Self::required_limit(config)?;
        Self::from_budget(SharedMemoryBudget::new(limit), config)
    }

    pub(in crate::engine) fn from_budget(
        budget: SharedMemoryBudget,
        config: &RecoveryConfig,
    ) -> Result<Self> {
        let expected = Self::required_limit(config)?;
        if budget.usage().limit != expected {
            return Err(Error::InvalidInput(
                "recovery proof memory capability does not match configuration".into(),
            ));
        }
        Ok(Self {
            budget,
            counters: Arc::new(Counters::default()),
        })
    }

    pub(in crate::engine) fn snapshot(&self) -> RecoveryProofMemorySnapshot {
        RecoveryProofMemorySnapshot {
            memory: self.budget.usage(),
            attempts_total: load(&self.counters.attempts),
            completions_total: load(&self.counters.completions),
            allocation_admissions_total: load(&self.counters.allocation_admissions),
            rejections_total: load(&self.counters.rejections),
            allocation_failures_total: load(&self.counters.allocation_failures),
            maximum_allocation_request_bytes: self
                .counters
                .maximum_allocation_request_bytes
                .load(Ordering::Relaxed),
        }
    }

    pub(super) fn budget(&self) -> &SharedMemoryBudget {
        &self.budget
    }

    pub(super) fn begin(&self) {
        increment(&self.counters.attempts, 1);
    }

    pub(super) fn complete(&self) {
        increment(&self.counters.completions, 1);
    }

    pub(super) fn reserve_canonical_buffer(&self) -> Result<MemoryReservation> {
        let bytes = canonical_charge_bytes()?;
        self.observe_request(bytes);
        match self.budget.reserve(bytes) {
            Ok(reservation) => {
                increment(&self.counters.allocation_admissions, 1);
                Ok(reservation)
            }
            Err(error) => {
                self.observe_error(&error);
                Err(map_memory_error(error))
            }
        }
    }

    pub(super) fn grow_canonical_buffer(
        &self,
        reservation: &mut MemoryReservation,
        additional: usize,
    ) -> Result<()> {
        if additional == 0 {
            return Ok(());
        }
        self.observe_request(additional);
        reservation.grow(additional).map_err(|error| {
            self.observe_error(&error);
            map_memory_error(error)
        })
    }

    pub(super) fn observe_table_allocations(&self, count: u64, maximum_request: usize) {
        increment(&self.counters.allocation_admissions, count);
        self.observe_request(maximum_request);
    }

    pub(super) fn observe_error(&self, error: &StableError) {
        match error.code.as_str() {
            "MEMORY_BUDGET_EXCEEDED" => increment(&self.counters.rejections, 1),
            "MEMORY_ALLOCATION_FAILED" => increment(&self.counters.allocation_failures, 1),
            _ => {}
        }
    }

    pub(super) fn allocation_failed(&self) -> Error {
        increment(&self.counters.allocation_failures, 1);
        Error::Backpressure {
            code: "MEMORY_ALLOCATION_FAILED".into(),
            message: "recovery canonical buffer allocation failed".into(),
        }
    }

    fn observe_request(&self, bytes: usize) {
        self.counters
            .maximum_allocation_request_bytes
            .fetch_max(bytes, Ordering::Relaxed);
    }
}

pub(super) fn canonical_charge_bytes() -> Result<usize> {
    CANONICAL_BUFFER_BYTES
        .checked_add(ALLOCATION_ENVELOPE_BYTES)
        .ok_or_else(|| Error::InvalidInput("recovery canonical buffer charge overflow".into()))
}

fn invalid_memory_config(error: StableError) -> Error {
    Error::InvalidInput(format!("{}: {}", error.code, error.message))
}

fn map_memory_error(error: StableError) -> Error {
    if error.retryable {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else {
        invalid_memory_config(error)
    }
}

fn increment(counter: &AtomicU64, amount: u64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(amount))
    });
}

fn load(counter: &AtomicU64) -> u64 {
    counter.load(Ordering::Relaxed)
}
