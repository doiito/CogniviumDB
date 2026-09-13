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
