use cognivium_common::{Result, StableError};
use cognivium_page_codec::CompressionProbeKey;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PackCompression {
    #[default]
    Raw,
    AdaptiveZstdLevel1,
    AdaptiveLz4Fast,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryPackConfig {
    pub page_decoded_bytes: usize,
    pub max_record_bytes: usize,
    pub max_file_bytes: u64,
    pub max_records: u64,
    pub max_directory_entries: usize,
    pub max_expansion_ratio: usize,
    pub min_compression_savings_bytes: usize,
    pub compression: PackCompression,
    #[serde(default = "default_compression_probe")]
    pub compression_probe: CompressionProbeKey,
    #[serde(default = "default_capacity_emergency_reserve_bytes")]
    pub capacity_emergency_reserve_bytes: u64,
}

impl Default for RecoveryPackConfig {
    fn default() -> Self {
        Self {
            page_decoded_bytes: 64 * 1024,
            max_record_bytes: 64 * 1024 * 1024,
            max_file_bytes: 1 << 40,
            max_records: 1_000_000_000,
            max_directory_entries: 65_536,
            max_expansion_ratio: 64,
            min_compression_savings_bytes: 64,
            compression: PackCompression::Raw,
            compression_probe: default_compression_probe(),
            capacity_emergency_reserve_bytes: default_capacity_emergency_reserve_bytes(),
        }
    }
}

impl RecoveryPackConfig {
    pub fn maximum_decoded_page_bytes(&self) -> Result<usize> {
        self.max_record_bytes
            .checked_add(crate::format::RECORD_HEADER_BYTES)
            .map(|record_page| record_page.max(self.page_decoded_bytes))
            .ok_or_else(|| {
                StableError::new("RECOVERY_PACK_INVALID_CONFIG", "record size overflows")
            })
    }

    pub fn validate(&self) -> Result<()> {
        if !(4096..=1024 * 1024).contains(&self.page_decoded_bytes)
            || !(1..=64 * 1024 * 1024).contains(&self.max_record_bytes)
            || self.max_file_bytes < 64
            || self.max_file_bytes > (1_u64 << 50)
            || self.max_records == 0
            || self.max_records > 10_000_000_000
            || !(4..=1_000_000).contains(&self.max_directory_entries)
            || !(1..=1024).contains(&self.max_expansion_ratio)
            || self.min_compression_savings_bytes > self.page_decoded_bytes
            || self.compression_probe.id == 0
            || self.compression_probe.version == 0
            || self.capacity_emergency_reserve_bytes == 0
        {
            return Err(StableError::new(
                "RECOVERY_PACK_INVALID_CONFIG",
                "recovery pack limits are outside supported bounded ranges",
            ));
        }
        self.maximum_decoded_page_bytes()?;
        Ok(())
    }
}

const fn default_compression_probe() -> CompressionProbeKey {
    CompressionProbeKey::sampled_correlation()
}

const fn default_capacity_emergency_reserve_bytes() -> u64 {
    crate::DEFAULT_RECOVERY_PACK_CAPACITY_EMERGENCY_RESERVE_BYTES
}
