use cognivium_common::{Result, StableError};

use crate::build::RetentionGenerationBuildConfig;
use crate::format::{DataReadLimits, TreeReadLimits};
use crate::generation::RetentionGenerationScrubConfig;
use crate::query::RetentionRangeLimits;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
}

pub(super) fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_PROVIDER_CONTRACT", message)
}

pub(super) fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_PROVIDER_LIMIT", message)
}
