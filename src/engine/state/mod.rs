//! Transitional Engine state ownership, split by domain and lifetime.
//!
//! These compatibility views are migrated to disk authority domain by domain
//! under ADR-0113. Persistence and query algorithms belong behind authority
//! ports, not in these data-only containers.

use super::*;

mod catalog;
mod delivery;
mod knowledge;
mod resource;
mod semantic;

use catalog::CatalogState;
use delivery::DeliveryState;
use knowledge::KnowledgeState;
use resource::ResourceState;
use semantic::SemanticState;

#[derive(Debug, Default)]
pub(crate) struct State {
    pub commit_seq: u64,
    pub knowledge: KnowledgeState,
    pub semantic: SemanticState,
    pub resource: ResourceState,
    pub delivery: DeliveryState,
    pub catalog: CatalogState,
}

impl State {
    /// Private replay state: monotonic history/config caps remain enforced at
    /// every prefix; transient counts are validated at the proven final head.
    pub(super) fn for_retention_recovery(
        parent: &cognivium_common::SharedMemoryBudget,
        limits: cognivium_retention_catalog::RetentionCatalogLimits,
    ) -> Result<Self> {
        limits
            .validate()
            .map_err(|error| Error::InvalidInput(error.to_string()))?;
        let replay_limits = cognivium_retention_catalog::RetentionCatalogLimits {
            maximum_live_generations: limits.maximum_history_generations,
            maximum_building_generations: limits.maximum_history_generations,
            ..limits
        };
        Ok(Self {
            commit_seq: 0,
            knowledge: KnowledgeState::default(),
            semantic: SemanticState::default(),
            resource: ResourceState::default(),
            delivery: DeliveryState::default(),
            catalog: CatalogState {
                index_catalog: Arc::default(),
                retention_catalog: Arc::new(
                    cognivium_retention_catalog::RetentionCatalog::with_memory_and_limits(
                        parent,
                        replay_limits,
                    )
                    .map_err(retention_catalog::catalog_error)?,
                ),
                statistics: StatisticsCatalog::default(),
            },
        })
    }

    pub(super) fn finish_retention_recovery(
        &mut self,
        limits: cognivium_retention_catalog::RetentionCatalogLimits,
    ) -> Result<()> {
        Arc::get_mut(&mut self.catalog.retention_catalog)
            .ok_or_else(|| {
                corrupt_message("retention replay catalog escaped before final policy admission")
            })?
            .set_limits(limits)
            .map_err(retention_catalog::catalog_error)
    }
}
