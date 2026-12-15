//! Operational policy, independent of durable wire and resident parent accounting.
use cognivium_common::{Result, StableError};
use serde::{Deserialize, Serialize};

use super::RetentionCatalogSummary;

pub const DEFAULT_MAX_RETENTION_HISTORY_GENERATIONS: u64 = 65_536;
pub const DEFAULT_MAX_RETENTION_LIVE_GENERATIONS: u64 = 1_024;
pub const DEFAULT_MAX_RETENTION_BUILDING_GENERATIONS: u64 = 16;
pub const DEFAULT_MAX_RETENTION_CONFIG_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionCatalogLimits {
    pub maximum_history_generations: u64,
    pub maximum_live_generations: u64,
    pub maximum_building_generations: u64,
    pub maximum_provider_config_bytes: u64,
}

impl Default for RetentionCatalogLimits {
    fn default() -> Self {
        Self {
            maximum_history_generations: DEFAULT_MAX_RETENTION_HISTORY_GENERATIONS,
            maximum_live_generations: DEFAULT_MAX_RETENTION_LIVE_GENERATIONS,
            maximum_building_generations: DEFAULT_MAX_RETENTION_BUILDING_GENERATIONS,
            maximum_provider_config_bytes: DEFAULT_MAX_RETENTION_CONFIG_BYTES,
        }
    }
}

impl RetentionCatalogLimits {
    pub fn validate(self) -> Result<()> {
        if self.maximum_building_generations == 0
            || self.maximum_provider_config_bytes == 0
            || self.maximum_building_generations > self.maximum_live_generations
            || self.maximum_live_generations > self.maximum_history_generations
        {
            return Err(StableError::new(
                "INVALID_RETENTION_CATALOG_LIMITS",
                "retention limits require nonzero building <= live <= history and config bytes",
            ));
        }
        Ok(())
    }

    pub(super) fn check_summary(self, summary: RetentionCatalogSummary) -> Result<()> {
        let live = summary
            .total
            .checked_sub(summary.counts.reclaimed)
            .ok_or_else(|| {
                StableError::new(
                    "RETENTION_CATALOG_STATISTICS",
                    "reclaimed exceeds catalog history",
                )
            })?;
        for (name, actual, maximum) in [
            (
                "history generations",
                summary.total,
                self.maximum_history_generations,
            ),
            ("live generations", live, self.maximum_live_generations),
            (
                "building generations",
                summary.counts.building,
                self.maximum_building_generations,
            ),
            (
                "provider config bytes",
                summary.provider_config_bytes,
                self.maximum_provider_config_bytes,
            ),
        ] {
            if actual > maximum {
                return Err(StableError {
                    code: "RETENTION_CATALOG_LIMIT_EXCEEDED".into(),
                    message: format!(
                        "retention catalog {name}: {actual} exceeds configured maximum {maximum}; reclaim only releases live entries, not history/config"
                    ),
                    retryable: true,
                });
            }
        }
        Ok(())
    }
}
