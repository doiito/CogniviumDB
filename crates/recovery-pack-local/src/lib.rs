//! Bounded sequential recovery packs with immutable durable publication.
#![forbid(unsafe_code)]

mod capacity;
mod config;
mod encrypted_descriptor;
mod encrypted_reader;
mod encrypted_source;
mod encrypted_writer;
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
pub use encrypted_descriptor::{
    EncryptedPackDescriptor, EncryptedPackReadExpectation, ValidatedEncryptedPack,
};
pub use encrypted_reader::{
    EncryptedPackReadContext, verify_encrypted_with_resources, visit_encrypted_with_resources,
};
pub use encrypted_source::{
    EncryptedPackPhysicalSource, open_encrypted_source_and_visit_with_resources,
    open_encrypted_source_with_resources,
};
pub use encrypted_writer::{
    EncryptedPackWriteContext, PublishedEncryptedPack, publish_encrypted_with_resources,
};
#[cfg(any(test, feature = "fault-injection"))]
pub use model::{
    FaultAction, FaultController, FaultPoint, ReclaimFaultController, ReclaimFaultPoint,
};
pub use model::{
    PackDescriptor, PackInspection, PublishedPack, ReclaimReport, RecoveryPackCodecUsage,
};
pub use namespace::{RecoveryPackNamespaceCounters, RecoveryPackNamespaceSnapshot};
pub use reader::{
    verify, verify_with_governor, verify_with_resources, visit, visit_with_governor,
    visit_with_resources,
};
#[cfg(any(test, feature = "fault-injection"))]
pub use reclaim::{
    EncryptedReclaimFaultControl, reconcile_encrypted_with_faults_and_counters_until,
};
pub use reclaim::{
    reconcile, reconcile_encrypted_with_governor, reconcile_encrypted_with_governor_and_counters,
    reconcile_encrypted_with_governor_and_counters_until, reconcile_with_governor,
    reconcile_with_governor_and_counters,
};
pub use resources::RecoveryPackResources;
pub use writer::{publish, publish_with_governor, publish_with_resources};
#[cfg(any(test, feature = "fault-injection"))]
pub use writer::{
    publish_with_faults, publish_with_faults_and_governor, publish_with_faults_and_resources,
};

/// Parent-governed envelope memory required by one encrypted pack reader or
/// writer. Page-codec and RecoveryProof memory remain independent domains.
pub const ENCRYPTED_PACK_ENVELOPE_MEMORY_HARD_BYTES: usize =
    cognivium_envelope_immutable::ENCRYPTED_IO_MEMORY_HARD_BYTES;

/// Fixed envelope working set for one online checkpoint stream: the new pack
/// writer and, after the first retention publication, the authenticated old
/// pack reader are live at the same time. Verification and retirement reuse
/// this budget only after publication has released both streaming owners.
pub const ENCRYPTED_PACK_CHECKPOINT_ENVELOPE_MEMORY_HARD_BYTES: usize =
    2 * ENCRYPTED_PACK_ENVELOPE_MEMORY_HARD_BYTES;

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
