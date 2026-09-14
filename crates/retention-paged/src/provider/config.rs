use cognivium_common::{Result, StableError};
use serde::{Deserialize, Serialize};

use crate::build::RetentionGenerationBuildConfig;
use crate::format::{DataReadLimits, TreeReadLimits};
use crate::generation::RetentionGenerationScrubConfig;
use crate::query::RetentionRangeLimits;

pub const PAGED_RETENTION_CONFIG_WIRE_VERSION: u16 = 1;
pub const MAX_PAGED_RETENTION_CONFIG_WIRE_BYTES: usize = 64 * 1024;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PagedRetentionConfigEnvelope {
    version: u16,
    config: PagedRetentionProviderConfig,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PagedRetentionQueryLimits {
    pub maximum_due_results: usize,
    pub maximum_dependencies: usize,
    /// Per table and per provider operation.
    pub tree_reads: TreeReadLimits,
    /// Per table and per provider operation.
    pub data_reads: DataReadLimits,
    pub range: RetentionRangeLimits,
}

impl PagedRetentionQueryLimits {
    pub fn validate(self) -> Result<()> {
        self.tree_reads.validate()?;
        self.data_reads.validate()?;
        self.range.validate()?;
        if self.maximum_due_results == 0
            || self.maximum_dependencies == 0
            || u64::try_from(self.maximum_due_results).unwrap_or(u64::MAX)
                > self.range.maximum_records
        {
            return Err(limit(
                "paged retention provider query limits are inconsistent",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PagedRetentionProviderConfig {
    pub generation: RetentionGenerationBuildConfig,
    pub queries: PagedRetentionQueryLimits,
    pub verification: RetentionGenerationScrubConfig,
}

impl PagedRetentionProviderConfig {
    pub fn validate(self) -> Result<()> {
        self.generation.validate()?;
        self.queries.validate()?;
        self.verification.validate()?;
        if self.verification.generation != self.generation
            || self.generation.base_seq() != self.generation.schedule.data.delta_seq
        {
            return Err(contract(
                "paged retention provider requires one base-only verified generation",
            ));
        }
        Ok(())
    }

    /// Returns the single durable representation accepted by
    /// [`Self::decode_canonical`]. The representation is independent of native
    /// byte order and structure layout.
    pub fn encode_canonical(self) -> Result<Vec<u8>> {
        self.validate()?;
        let encoded = serde_json::to_vec(&PagedRetentionConfigEnvelope {
            version: PAGED_RETENTION_CONFIG_WIRE_VERSION,
            config: self,
        })
        .map_err(|_| wire("paged retention configuration encoding failed"))?;
        if encoded.len() > MAX_PAGED_RETENTION_CONFIG_WIRE_BYTES {
            return Err(wire(
                "paged retention configuration exceeds its durable wire limit",
            ));
        }
        Ok(encoded)
    }

    /// Decodes only the exact output of [`Self::encode_canonical`]. Requiring
    /// byte-for-byte re-encoding prevents multiple durable identities for one
    /// semantic configuration.
    pub fn decode_canonical(encoded: &[u8]) -> Result<Self> {
        if encoded.is_empty() || encoded.len() > MAX_PAGED_RETENTION_CONFIG_WIRE_BYTES {
            return Err(wire("paged retention configuration wire length is invalid"));
        }
        let envelope: PagedRetentionConfigEnvelope = serde_json::from_slice(encoded)
            .map_err(|_| wire("paged retention configuration wire is invalid"))?;
        if envelope.version != PAGED_RETENTION_CONFIG_WIRE_VERSION {
            return Err(wire(
                "paged retention configuration wire version is unsupported",
            ));
        }
        envelope.config.validate()?;
        let canonical = envelope.config.encode_canonical()?;
        if canonical != encoded {
            return Err(wire("paged retention configuration wire is not canonical"));
        }
        Ok(envelope.config)
    }
}

pub(super) fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_PROVIDER_CONTRACT", message)
}

pub(super) fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_PROVIDER_LIMIT", message)
}

fn wire(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_CONFIG_WIRE", message)
}
