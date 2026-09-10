//! Bounded sequential recovery packs with immutable durable publication.
#![forbid(unsafe_code)]

mod config;
mod files;
mod format;
mod model;
mod reader;
mod reclaim;
mod writer;

pub use config::{PackCompression, RecoveryPackConfig};
#[cfg(any(test, feature = "fault-injection"))]
pub use model::{FaultAction, FaultController, FaultPoint};
pub use model::{
    PackDescriptor, PackInspection, PublishedPack, ReclaimReport, RecoveryPackCodecUsage,
};
pub use reader::{verify, verify_with_governor, visit, visit_with_governor};
pub use reclaim::{reconcile, reconcile_with_governor};
pub use writer::{publish, publish_with_governor};
#[cfg(any(test, feature = "fault-injection"))]
pub use writer::{publish_with_faults, publish_with_faults_and_governor};

fn default_governor() -> cognivium_common::Result<cognivium_resource_governor::DeviceIoGovernor> {
    cognivium_resource_governor::DeviceIoGovernor::new(
        cognivium_resource_governor::IoGovernorConfig::default(),
    )
}

#[cfg(test)]
mod tests;
