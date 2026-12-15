//! One original request's byte/work endpoint and transferable admitted charge.
use super::super::*;
use cognivium_common::{Deadline, MemoryReservation, ResourceBudget};

pub(in crate::engine) struct ExpiryReadWork {
    work: ResourceBudget,
    remaining_object_bytes: usize,
    validated_object_bytes: usize,
    credit: MemoryReservation,
}

impl ExpiryReadWork {
    pub(super) fn new(
        max_items: usize,
        object_bytes: usize,
        deadline: Deadline,
        credit: MemoryReservation,
    ) -> Result<Self> {
        if object_bytes == 0 || credit.bytes() != object_bytes {
            return Err(limit(
                "expiry original admission does not match its object plan",
            ));
        }
        let points = max_items
            .checked_mul(2)
            .and_then(|n| n.checked_add(1))
            .ok_or_else(|| limit("expiry point plan overflows"))?;
        let physical_bytes = points
            .checked_mul(authority::OBSERVATION_FRAME_BYTES)
            .and_then(|n| n.checked_add(object_bytes))
            .ok_or_else(|| limit("expiry physical point plan overflows"))?;
        Ok(Self {
            work: ResourceBudget::new(points, physical_bytes as u64, deadline),
            remaining_object_bytes: object_bytes,
            validated_object_bytes: 0,
            credit,
        })
    }

    pub(in crate::engine) fn deadline(&self) -> Deadline {
        self.work.deadline()
    }
    pub(in crate::engine) fn validated_bytes(&self) -> usize {
        self.validated_object_bytes
    }

    pub(super) fn read(
        &mut self,
        snapshot: &dyn authority::AuthorityReadSnapshot,
        tenant: &str,
        id: &str,
    ) -> Result<(Observation, MemoryReservation)> {
        self.work
            .check_deadline()
            .map_err(|_| Error::DeadlineExceeded)?;
        if self.remaining_object_bytes == 0 {
            return Err(limit(
                "observation authority validation exceeds requested byte limit",
            ));
        }
        let payload_limit = self
            .remaining_object_bytes
            .checked_add(authority::OBSERVATION_FRAME_BYTES)
            .ok_or_else(|| limit("expiry point payload plan overflows"))?;
        let credit = &mut self.credit;
        let parts = snapshot
            .observation_admitted(tenant, id, payload_limit, &mut self.work, &mut |bytes| {
                reserve_credit(credit, bytes)
            })
            .map_err(read_error)?;
        let owner = parts.1;
        let object = parts.0;
        let bytes = crate::wire_json::encoded_len(&object)?;
        self.remaining_object_bytes =
            self.remaining_object_bytes
                .checked_sub(bytes)
                .ok_or_else(|| {
                    limit("observation authority validation exceeds requested byte limit")
                })?;
        self.validated_object_bytes = self
            .validated_object_bytes
            .checked_add(bytes)
            .ok_or_else(|| limit("expiry validation receipt overflows"))?;
        self.work
            .check_deadline()
            .map_err(|_| Error::DeadlineExceeded)?;
        Ok((object, owner))
    }

    /// The caller drops its actual decoded value before returning this charge.
    pub(super) fn recycle(&mut self, owner: MemoryReservation) -> Result<()> {
        self.credit.absorb(owner).map_err(memory_error)
    }

    pub(super) fn reserve(&mut self, bytes: usize) -> Result<MemoryReservation> {
        self.work
            .check_deadline()
            .map_err(|_| Error::DeadlineExceeded)?;
        reserve_credit(&mut self.credit, bytes)
    }
}

fn reserve_credit(credit: &mut MemoryReservation, bytes: usize) -> Result<MemoryReservation> {
    if bytes > credit.bytes() {
        credit.grow(bytes - credit.bytes()).map_err(memory_error)?;
    }
    credit.split_off(bytes).map_err(memory_error)
}

fn read_error(error: Error) -> Error {
    match error {
        Error::Backpressure { code, .. }
            if matches!(code.as_str(), "STORAGE_LIMIT" | "BUDGET_EXCEEDED") =>
        {
            limit("observation authority validation exceeds requested byte limit")
        }
        other => other,
    }
}
fn memory_error(error: cognivium_common::StableError) -> Error {
    Error::Backpressure {
        code: "OBSERVATION_EXPIRY_MEMORY".into(),
        message: error.message,
    }
}
fn limit(message: &str) -> Error {
    Error::Backpressure {
        code: "OBSERVATION_EXPIRY_LIMIT".into(),
        message: message.into(),
    }
}
