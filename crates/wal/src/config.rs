use cognivium_common::{Result, StableError};

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct WalConfig {
    pub segment_bytes: u64,
    pub max_manifest_bytes: usize,
    pub max_sealed_segments: usize,
    pub max_directory_entries: usize,
}

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            segment_bytes: 64 * 1024 * 1024,
            max_manifest_bytes: 16 * 1024 * 1024,
            max_sealed_segments: 16_384,
            max_directory_entries: 65_536,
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
        {
            return Err(StableError::new(
                "INVALID_CONFIG",
                "invalid WAL segment or metadata capacity",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenMode {
    /// Requires every active file. Never recreates missing WAL state.
    Existing,
    /// Root FORMAT is absent: only a proven empty initialization can resume.
    InitializeEmpty,
    /// Standalone API: may initialize an absent, proven empty WAL namespace.
    OpenOrCreate,
}
