use cognivium_common::Result;
use cognivium_index_api::memory::to_usize;
use serde::{Deserialize, Serialize};

/// Both zero means disabled; no cache allocation or identity clone is made.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DocumentReuseConfig {
    pub maximum_entries: u32,
    pub memory_hard_bytes: u64,
}

impl DocumentReuseConfig {
    pub fn validate(self) -> Result<Self> {
        if (self.maximum_entries == 0) != (self.memory_hard_bytes == 0) {
            return Err(super::error(
                "document reuse limits must both be zero or positive",
            ));
        }
        to_usize(self.memory_hard_bytes)?;
        to_usize(u64::from(self.maximum_entries))?;
        Ok(self)
    }

    pub const fn enabled(self) -> bool {
        self.maximum_entries != 0
    }
}
