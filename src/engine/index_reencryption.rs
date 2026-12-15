use crate::{Error, Result};

#[derive(Debug, Clone, Copy, serde::Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum IndexReencryptionPhase {
    Audit,
    Migration,
    Cleanup,
    Ready,
}

pub const DEFAULT_INDEX_REENCRYPTION_CATALOG_SCAN_CANDIDATES: usize = 256;
pub const DEFAULT_INDEX_REENCRYPTION_IO_BUDGET_BYTES: u64 = 32 * 1024 * 1024 * 1024 * 1024;
pub const MAX_INDEX_REENCRYPTION_IO_BUDGET_BYTES: u64 = 256 * 1024 * 1024 * 1024 * 1024;
pub const DEFAULT_INDEX_REENCRYPTION_TIMEOUT_MILLIS: u64 = 24 * 60 * 60 * 1_000;
pub const MAX_INDEX_REENCRYPTION_TIMEOUT_MILLIS: u64 = 7 * 24 * 60 * 60 * 1_000;

/// Opt-in bounded discovery and migration of encrypted Index generations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexReencryptionConfig {
    pub enabled: bool,
    pub catalog_scan_candidates: usize,
    pub io_budget_bytes: u64,
    pub timeout_millis: u64,
}

impl Default for IndexReencryptionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            catalog_scan_candidates: DEFAULT_INDEX_REENCRYPTION_CATALOG_SCAN_CANDIDATES,
            io_budget_bytes: DEFAULT_INDEX_REENCRYPTION_IO_BUDGET_BYTES,
            timeout_millis: DEFAULT_INDEX_REENCRYPTION_TIMEOUT_MILLIS,
        }
    }
}

impl IndexReencryptionConfig {
    pub fn validate(self) -> Result<()> {
        if !(1..=cognivium_index_catalog::MAX_INDEX_MAINTENANCE_SCAN_CANDIDATES)
            .contains(&self.catalog_scan_candidates)
            || !(1..=MAX_INDEX_REENCRYPTION_IO_BUDGET_BYTES).contains(&self.io_budget_bytes)
            || !(1..=MAX_INDEX_REENCRYPTION_TIMEOUT_MILLIS).contains(&self.timeout_millis)
        {
            return Err(Error::InvalidInput(
                "Index reencryption policy is outside its bounds".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn policy_requires_nonzero_bounded_scan_io_and_timeout() {
        IndexReencryptionConfig::default().validate().unwrap();
        for invalid in [
            IndexReencryptionConfig {
                catalog_scan_candidates: 0,
                ..IndexReencryptionConfig::default()
            },
            IndexReencryptionConfig {
                catalog_scan_candidates:
                    cognivium_index_catalog::MAX_INDEX_MAINTENANCE_SCAN_CANDIDATES + 1,
                ..IndexReencryptionConfig::default()
            },
            IndexReencryptionConfig {
                io_budget_bytes: 0,
                ..IndexReencryptionConfig::default()
            },
            IndexReencryptionConfig {
                io_budget_bytes: MAX_INDEX_REENCRYPTION_IO_BUDGET_BYTES + 1,
                ..IndexReencryptionConfig::default()
            },
            IndexReencryptionConfig {
                timeout_millis: 0,
                ..IndexReencryptionConfig::default()
            },
            IndexReencryptionConfig {
                timeout_millis: MAX_INDEX_REENCRYPTION_TIMEOUT_MILLIS + 1,
                ..IndexReencryptionConfig::default()
            },
        ] {
            assert!(matches!(invalid.validate(), Err(Error::InvalidInput(_))));
        }
    }
}
