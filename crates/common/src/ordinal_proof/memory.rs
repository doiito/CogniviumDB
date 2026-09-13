use std::mem::size_of;

use crate::{MemoryReservation, Result, SharedMemoryBudget, StableError};

pub(super) const ALLOCATION_ENVELOPE_BYTES: usize = size_of::<[usize; 8]>();

#[derive(Debug)]
pub(super) struct AllocationOwner {
    reservation: MemoryReservation,
    allocations: u64,
    maximum_request_bytes: usize,
}

impl AllocationOwner {
    pub(super) fn new(budget: &SharedMemoryBudget, payload_bytes: usize) -> Result<Self> {
        let request = charge(payload_bytes)?;
        Ok(Self {
            reservation: budget.reserve(request)?,
            allocations: 1,
            maximum_request_bytes: request,
        })
    }

    pub(super) fn grow(&mut self, payload_bytes: usize) -> Result<usize> {
        let request = charge(payload_bytes)?;
        self.reservation.grow(request)?;
        Ok(request)
    }

    pub(super) fn commit_growth(&mut self, request: usize) {
        self.allocations = self.allocations.saturating_add(1);
        self.maximum_request_bytes = self.maximum_request_bytes.max(request);
    }

    pub(super) fn rollback_growth(&mut self, request: usize) {
        self.reservation
            .shrink(request)
            .expect("proof allocation growth is owned by this reservation");
    }

    pub(super) fn reconcile_payload(
        &mut self,
        requested_payload: usize,
        actual_payload: usize,
    ) -> Result<()> {
        match actual_payload.cmp(&requested_payload) {
            std::cmp::Ordering::Greater => {
                self.reservation.grow(actual_payload - requested_payload)
            }
            std::cmp::Ordering::Less => self.reservation.shrink(requested_payload - actual_payload),
            std::cmp::Ordering::Equal => Ok(()),
        }?;
        self.maximum_request_bytes = self.maximum_request_bytes.max(charge(actual_payload)?);
        Ok(())
    }

    pub(super) const fn charged_bytes(&self) -> usize {
        self.reservation.bytes()
    }

    pub(super) const fn allocations(&self) -> u64 {
        self.allocations
    }

    pub(super) const fn maximum_request_bytes(&self) -> usize {
        self.maximum_request_bytes
    }
}

pub(super) fn charge(payload_bytes: usize) -> Result<usize> {
    payload_bytes
        .checked_add(ALLOCATION_ENVELOPE_BYTES)
        .ok_or_else(|| {
            StableError::new(
                "MEMORY_SIZE_OVERFLOW",
                "proof allocation charge exceeds address space",
            )
        })
}

pub(super) fn allocation_failed() -> StableError {
    StableError {
        code: "MEMORY_ALLOCATION_FAILED".into(),
        message: "proof table allocation failed".into(),
        retryable: true,
    }
}
