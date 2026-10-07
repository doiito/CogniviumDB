mod admission;
mod config;
mod implementation;
mod memory;
mod merge;
mod overlay;
mod semantics;
mod table;

#[cfg(test)]
mod config_tests;
#[cfg(test)]
mod memory_domain_tests;

pub use admission::{
    PAGED_RETENTION_PROVIDER_ID, PagedRetentionOpenPlan, plan_paged_retention_open,
};
pub use config::{
    MAX_PAGED_RETENTION_CONFIG_WIRE_BYTES, PAGED_RETENTION_CONFIG_WIRE_VERSION,
    PagedRetentionProviderConfig, PagedRetentionQueryLimits,
};
pub use implementation::{PagedRetentionProvider, PagedRetentionResources};
pub use memory::{PagedRetentionMemoryPlan, plan_paged_retention_memory};
pub use overlay::{PagedRetentionOverlayOpen, PagedRetentionOverlayProvider};
