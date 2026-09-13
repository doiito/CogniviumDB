//! Bounded sequential recovery packs with immutable durable publication.
#![forbid(unsafe_code)]

mod capacity;
mod config;
mod files;
mod format;
mod model;
mod namespace;
mod reader;
mod reclaim;
mod resources;
mod writer;

pub use capacity::{
    DEFAULT_RECOVERY_PACK_CAPACITY_EMERGENCY_RESERVE_BYTES, RecoveryPackCapacityCounters,
    RecoveryPackCapacitySnapshot, RecoveryPackGrowthCapacityPlan,
    RecoveryPackNamespaceCapacityPlan,
};
pub use config::{PackCompression, RecoveryPackConfig};
#[cfg(any(test, feature = "fault-injection"))]
pub use model::{FaultAction, FaultController, FaultPoint};
pub use model::{
    PackDescriptor, PackInspection, PublishedPack, ReclaimReport, RecoveryPackCodecUsage,
};
pub use namespace::{RecoveryPackNamespaceCounters, RecoveryPackNamespaceSnapshot};
pub use reader::{
    verify, verify_with_governor, verify_with_resources, visit, visit_with_governor,
    visit_with_resources,
};
pub use reclaim::{reconcile, reconcile_with_governor, reconcile_with_governor_and_counters};
pub use resources::RecoveryPackResources;
pub use writer::{publish, publish_with_governor, publish_with_resources};
#[cfg(any(test, feature = "fault-injection"))]
pub use writer::{
    publish_with_faults, publish_with_faults_and_governor, publish_with_faults_and_resources,
};

fn default_governor() -> cognivium_common::Result<cognivium_resource_governor::DeviceIoGovernor> {
    cognivium_resource_governor::DeviceIoGovernor::new(
        cognivium_resource_governor::IoGovernorConfig::default(),
    )
}

fn default_codec_runtime() -> cognivium_page_codec::PageCodecRuntime {
    cognivium_page_codec::PageCodecRuntime::isolated_with_builtins()
}

#[cfg(test)]
mod tests;
