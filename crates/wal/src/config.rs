use cognivium_common::{Result, StableError};

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct WalConfig {
    pub segment_bytes: u64,
    pub max_manifest_bytes: usize,
    pub max_sealed_segments: usize,
    pub max_directory_entries: usize,
    pub recovery_memory_hard_bytes: usize,
    pub capacity_emergency_reserve_bytes: u64,
}

pub const DEFAULT_RECOVERY_MEMORY_HARD_BYTES: usize = 128 * 1024 * 1024;
pub const MAX_RECOVERY_MEMORY_HARD_BYTES: usize = 1024 * 1024 * 1024;

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            segment_bytes: 64 * 1024 * 1024,
            max_manifest_bytes: 16 * 1024 * 1024,
            max_sealed_segments: 16_384,
            max_directory_entries: 65_536,
            recovery_memory_hard_bytes: DEFAULT_RECOVERY_MEMORY_HARD_BYTES,
            capacity_emergency_reserve_bytes: 1024 * 1024 * 1024,
        }
    }
}

impl WalConfig {
    pub fn validate(&self) -> Result<()> {
        if self.segment_bytes < 1024
            || self.max_manifest_bytes < 1024
            || self.max_manifest_bytes > 64 * 1024 * 1024
            || self.max_sealed_segments == 0
            || self.max_directory_entries < 4
            || self.max_sealed_segments > self.max_directory_entries - 3
            || self.recovery_memory_hard_bytes == 0
            || self.recovery_memory_hard_bytes > MAX_RECOVERY_MEMORY_HARD_BYTES
            || self.capacity_emergency_reserve_bytes == 0
        {
            return Err(StableError::new(
                "INVALID_CONFIG",
                "invalid WAL segment or metadata capacity",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn emergency_reserve_is_nonzero_and_part_of_config_identity() {
        let valid = WalConfig::default();
        valid.validate().unwrap();
        let mut disabled = valid.clone();
        disabled.capacity_emergency_reserve_bytes = 0;
        assert_eq!(disabled.validate().unwrap_err().code, "INVALID_CONFIG");
        assert_ne!(
            serde_json::to_vec(&valid).unwrap(),
            serde_json::to_vec(&disabled).unwrap()
        );
        let mut no_recovery_memory = valid.clone();
        no_recovery_memory.recovery_memory_hard_bytes = 0;
        assert_eq!(
            no_recovery_memory.validate().unwrap_err().code,
            "INVALID_CONFIG"
        );
        let mut excessive_recovery_memory = valid;
        excessive_recovery_memory.recovery_memory_hard_bytes = MAX_RECOVERY_MEMORY_HARD_BYTES + 1;
        assert_eq!(
            excessive_recovery_memory.validate().unwrap_err().code,
            "INVALID_CONFIG"
        );
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenMode {
    /// Requires every active file. Never recreates missing WAL state.
    Existing,
    /// Requires complete durable state and never modifies the WAL namespace.
    /// Recoverable tail bytes are rejected instead of truncated.
    ExistingReadOnly,
    /// Root FORMAT is absent: only a proven empty initialization can resume.
    InitializeEmpty,
    /// Standalone API: may initialize an absent, proven empty WAL namespace.
    OpenOrCreate,
}
