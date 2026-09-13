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

impl RetentionDeltaConfig {
    pub fn validate(self) -> Result<()> {
        if self.maximum_entries == 0
            || self.maximum_batch_mutations == 0
            || self.maximum_batch_mutations > self.maximum_entries
            || self.maximum_overlay_bytes == 0
        {
            return Err(limit("retention delta limits are invalid"));
        }
        self.cursor_stack_bytes()?;
        self.apply_scratch_bytes(self.maximum_batch_mutations)?;
        self.verify_scratch_bytes()?;
        self.read_scratch_bytes(2)?;
        Ok(())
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
        let record_strings = checked_mul(MAX_STRING_BYTES, 3, "record strings")?;
        let copied_keys = checked_mul(MAX_KEY_BYTES, 2, "copied encoded keys")?;
        let allocation_overhead = checked_mul(ALLOCATION_OVERHEAD, 10, "allocations")?;
        let per_mutation = [
            size_of::<RetentionRecord>(),
            size_of::<Vec<u8>>() * 2,
            record_strings,
            copied_keys,
            MAX_VALUE_BYTES,
            allocation_overhead,
        ]
        .into_iter()
        .try_fold(0_usize, |total, value| {
            total
                .checked_add(value)
                .ok_or_else(|| limit("retention delta apply scratch overflow"))
        })?;
        checked_mul(per_mutation, mutations, "apply scratch")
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

pub(super) fn sequence(message: impl Into<String>) -> StableError {
    StableError::new("RETENTION_DELTA_SEQUENCE", message)
}
