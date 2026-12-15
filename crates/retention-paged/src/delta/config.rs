use std::mem::size_of;

use cognivium_common::{Result, StableError};

use crate::format::{MAX_KEY_BYTES, MAX_STRING_BYTES, MAX_VALUE_BYTES, RetentionRecord};

const ALLOCATION_OVERHEAD: usize = 4 * size_of::<usize>();

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionDeltaConfig {
    pub maximum_entries: usize,
    pub maximum_batch_mutations: usize,
    pub maximum_overlay_bytes: usize,
}

impl From<cognivium_retention_api::delta::RetentionDeltaLimits> for RetentionDeltaConfig {
    fn from(limits: cognivium_retention_api::delta::RetentionDeltaLimits) -> Self {
        Self {
            maximum_entries: limits.maximum_entries,
            maximum_batch_mutations: limits.maximum_batch_mutations,
            maximum_overlay_bytes: limits.maximum_overlay_bytes,
        }
    }
}

impl RetentionDeltaConfig {
    pub fn validate(self) -> Result<()> {
        if self.maximum_entries == 0
            || self.maximum_batch_mutations == 0
            || self.maximum_batch_mutations > self.maximum_entries
            || self.maximum_overlay_bytes < self.coordinator_bytes()
        {
            return Err(limit("retention delta limits are invalid"));
        }
        self.cursor_stack_bytes()?;
        self.apply_scratch_bytes(self.maximum_batch_mutations)?;
        self.verify_scratch_bytes()?;
        self.read_scratch_bytes(2)?;
        Ok(())
    }

    /// Fixed shared publication state, including its Arc and allocation fee.
    /// This is retained even for an empty overlay; entry/node charges are extra.
    pub const fn coordinator_bytes(self) -> usize {
        super::publication::coordinator_bytes()
    }

    pub fn cursor_stack_bytes(self) -> Result<usize> {
        let height = maximum_avl_height(self.maximum_entries)?;
        height
            .checked_mul(size_of::<usize>())
            .ok_or_else(|| limit("retention delta cursor memory overflow"))
    }

    pub fn apply_scratch_bytes(self, mutations: usize) -> Result<usize> {
        if mutations > self.maximum_batch_mutations {
            return Err(limit("retention delta batch exceeds its mutation limit"));
        }
        cognivium_retention_api::delta::retention_delta_preparation_bytes(mutations)
    }

    pub fn verify_scratch_bytes(self) -> Result<usize> {
        [
            self.cursor_stack_bytes()?,
            checked_mul(MAX_KEY_BYTES, 3, "verification keys")?,
            checked_mul(MAX_STRING_BYTES, 3, "verification strings")?,
            MAX_VALUE_BYTES,
            checked_mul(ALLOCATION_OVERHEAD, 8, "verification allocations")?,
        ]
        .into_iter()
        .try_fold(0_usize, |total, value| {
            total
                .checked_add(value)
                .ok_or_else(|| limit("retention delta verification scratch overflow"))
        })
    }

    pub fn read_scratch_bytes(self, concurrent_cursors: usize) -> Result<usize> {
        if concurrent_cursors == 0 || concurrent_cursors > 2 {
            return Err(limit(
                "retention delta concurrent cursor count is outside its hard limit",
            ));
        }
        let per_cursor = [
            self.cursor_stack_bytes()?,
            checked_mul(MAX_KEY_BYTES, 3, "read keys")?,
            size_of::<RetentionRecord>(),
            checked_mul(MAX_STRING_BYTES, 3, "read strings")?,
            checked_mul(ALLOCATION_OVERHEAD, 8, "read allocations")?,
        ]
        .into_iter()
        .try_fold(0_usize, |total, value| {
            total
                .checked_add(value)
                .ok_or_else(|| limit("retention delta read scratch overflow"))
        })?;
        checked_mul(per_cursor, concurrent_cursors, "read cursors")
    }
}

fn maximum_avl_height(entries: usize) -> Result<usize> {
    let bits = usize::BITS
        .checked_sub(entries.leading_zeros())
        .ok_or_else(|| limit("retention delta cursor height underflow"))?;
    usize::try_from(bits)
        .ok()
        .and_then(|value| value.checked_mul(2))
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| limit("retention delta cursor height overflow"))
}

fn checked_mul(left: usize, right: usize, label: &'static str) -> Result<usize> {
    left.checked_mul(right)
        .ok_or_else(|| limit(format!("retention delta {label} memory overflow")))
}

pub(super) fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_DELTA_CONTRACT", message)
}

pub(super) fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_DELTA_CORRUPT", message)
}

pub(super) fn limit(message: impl Into<String>) -> StableError {
    StableError::new("RETENTION_DELTA_LIMIT", message)
}
