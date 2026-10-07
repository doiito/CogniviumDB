use cognivium_common::Result;

use super::{limit, retention_delta_preparation_bytes};

/// Algorithm-neutral hard limits; algorithm-specific plans remain in adapters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionDeltaLimits {
    pub maximum_entries: usize,
    pub maximum_batch_mutations: usize,
    pub maximum_overlay_bytes: usize,
}

impl RetentionDeltaLimits {
    pub fn validate(self) -> Result<()> {
        if self.maximum_entries == 0
            || self.maximum_batch_mutations == 0
            || self.maximum_batch_mutations > self.maximum_entries
            || self.maximum_overlay_bytes == 0
        {
            return Err(limit("retention delta limits are invalid"));
        }
        retention_delta_preparation_bytes(self.maximum_batch_mutations)?;
        Ok(())
    }
}
