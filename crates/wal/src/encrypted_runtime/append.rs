//! Explicit off-runtime rotation admission for caller-owned commit plans.

use cognivium_common::{Deadline, Result};
use cognivium_resource_governor::DeviceCapacityPermit;

use super::{EncryptedWalFreezeRequest, EncryptedWalRuntime};
use crate::{
    encrypted_record::RecordPlan,
    encrypted_segment_files::ReplacementTransition,
    model::{corrupt, limit},
};

/// One admitted record for the newly published current segment. Dropping this
/// value releases its capacity and leaves the replacement available to the runtime.
#[must_use = "append the admitted record or drop it to release its reservation"]
pub struct RotatedEncryptedWalAppend<'a> {
    pub(super) runtime: &'a mut EncryptedWalRuntime,
    pub(super) payload: &'a [u8],
    pub(super) capacity: DeviceCapacityPermit,
    pub(super) deadline: Option<Deadline>,
}

impl std::fmt::Debug for RotatedEncryptedWalAppend<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RotatedEncryptedWalAppend")
            .finish_non_exhaustive()
    }
}

impl RotatedEncryptedWalAppend<'_> {
    /// Check the original endpoint before the first record write. Once writing
    /// starts, the normal WAL and witness durability contract applies.
    pub fn append(self) -> Result<u64> {
        self.runtime
            .append_record(self.payload, Some(self.capacity), self.deadline)
    }
}

impl EncryptedWalRuntime {
    /// Capture the exact ordinary rotation only when this record cannot use
    /// the original current writer. This performs no filesystem or KMS access.
    ///
    /// The caller must keep its original record, authorization, memory owners
    /// and deadline, prepare/authenticate outside its transaction lock, then
    /// revalidate them before calling [`Self::rotate_for_authenticated_append`].
    pub fn capture_append_rotation(
        &self,
        payload_bytes: usize,
    ) -> Result<Option<EncryptedWalFreezeRequest>> {
        self.require_active()?;
        let seq = self
            .head
            .checked_add(1)
            .ok_or_else(|| limit("encrypted WAL commit sequence exhausted"))?;
        // A rejected oversized record must never trigger fresh-key preparation.
        RecordPlan::new(payload_bytes as u64, 0)?;
        match self
            .current
            .as_ref()
            .expect("checked active")
            .plan_append(seq, payload_bytes as u64)
        {
            Ok(_) => Ok(None),
            Err(error) if error.code == "WAL_ROTATION_REQUIRED" => self
                .capture_prepared_freeze()?
                .map(Some)
                .ok_or_else(|| corrupt("empty encrypted WAL current requires rotation")),
            Err(error) => Err(error),
        }
    }

    /// Ordinary native append holds its record and witness reservation across any rotation.
    pub fn append(&mut self, payload: &[u8]) -> Result<u64> {
        match self.append_without_rotation(payload) {
            Err(error) if error.code == "WAL_ROTATION_REQUIRED" => {
                // The replacement already contains its prelude at frame zero.
                let record = RecordPlan::new(payload.len() as u64, 1)?;
                let capacity = self
                    .rotate_with_admission(ReplacementTransition::Rotate, |old| {
                        old.reserve_append_capacity(record, None)
                    })?;
                self.append_record(payload, Some(capacity), None)
            }
            result => result,
        }
    }

    /// Append with the live sealers only. A rotation requirement is returned
    /// before any I/O or nonce use, without invoking an external provider.
    /// A later I/O failure keeps the original recovery-fence semantics.
    pub fn append_without_rotation(&mut self, payload: &[u8]) -> Result<u64> {
        self.append_record(payload, None, None)
    }

    /// Bound pre-write capacity admission by the caller's original endpoint.
    /// Once the record write begins it follows the existing durability contract.
    pub fn append_without_rotation_until(
        &mut self,
        payload: &[u8],
        deadline: Deadline,
    ) -> Result<u64> {
        self.append_record(payload, None, Some(deadline))
    }

    fn append_record(
        &mut self,
        payload: &[u8],
        capacity: Option<DeviceCapacityPermit>,
        deadline: Option<Deadline>,
    ) -> Result<u64> {
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        self.require_active()?;
        let seq = self
            .head
            .checked_add(1)
            .ok_or_else(|| limit("encrypted WAL commit sequence exhausted"))?;
        self.current
            .as_mut()
            .expect("checked active")
            .append_with_capacity(seq, payload, &self.hooks, capacity, deadline)?;
        self.head = seq;
        Ok(seq)
    }
}
