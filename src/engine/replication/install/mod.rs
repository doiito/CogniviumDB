//! Stopped, generation-based replica installation.

mod advance;
mod encrypted_advance;
#[cfg(test)]
mod encrypted_faults;
mod encrypted_generation;
mod encrypted_online;
mod encrypted_seed;
mod encrypted_wal_apply;
mod generation;
mod online;
mod plan;
mod promotion;
mod scrub;
mod seed;
mod serve;
mod verify;
mod wal_apply;

#[cfg(test)]
pub(super) use generation::generation_validation_context_digest;
pub(super) use generation::{ManagedGenerationRuntime, validate_generation_context_mode};
pub(super) use verify::verify_generation_database_inventory;

pub use advance::{ManagedReplicaInstallReceipt, ManagedReplicaInstallRequest};
pub use cognivium_replication_api::PackageSource;
pub use cognivium_replication_encrypted_local::EncryptedPackageSource;
pub use cognivium_replication_local::GenerationReclamationReceipt;
pub use encrypted_advance::{
    EncryptedManagedReplicaInstallReceipt, EncryptedManagedReplicaInstallRequest,
};
pub use encrypted_online::{EncryptedManagedReplicaQueryLease, EncryptedManagedReplicaService};
pub use encrypted_seed::EncryptedManagedReplicaSeedReceipt;
pub use generation::{
    ManagedGenerationBuildSummary, ReplicationGenerationConfig, ReplicationGenerationFormat,
};
pub use online::{ManagedReplicaQueryLease, ManagedReplicaRefreshReceipt, ManagedReplicaService};
pub use plan::{ReplicationInstallConfig, ReplicationInstallPlanSummary};
pub use promotion::{ManagedReplicaPromotionReceipt, ManagedReplicaPromotionRequest};
pub use scrub::{ManagedReplicaScrubReceipt, ManagedReplicaScrubStatus, ReplicationScrubConfig};
pub use seed::{ManagedReplicaSeedReceipt, ManagedReplicaSeedRequest};
