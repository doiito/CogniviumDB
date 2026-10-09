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
    pub(super) fn with_retention_memory(
        parent: &cognivium_common::SharedMemoryBudget,
    ) -> Result<Self> {
        Ok(Self {
            commit_seq: 0,
            knowledge: KnowledgeState::default(),
            semantic: SemanticState::default(),
            resource: ResourceState::default(),
            delivery: DeliveryState::default(),
            catalog: CatalogState {
                index_catalog: Arc::default(),
                retention_catalog: Arc::new(
                    cognivium_retention_catalog::RetentionCatalog::with_memory(parent)
                        .map_err(retention_catalog::catalog_error)?,
                ),
                statistics: StatisticsCatalog::default(),
            },
        })
    }
}
