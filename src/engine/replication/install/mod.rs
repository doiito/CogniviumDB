//! Stopped, generation-based replica installation.

mod advance;
mod generation;
mod online;
mod plan;
mod promotion;
mod seed;
mod serve;
mod verify;
mod wal_apply;

pub use advance::{ManagedReplicaInstallReceipt, ManagedReplicaInstallRequest};
pub use cognivium_replication_api::PackageSource;
pub use cognivium_replication_local::GenerationReclamationReceipt;
pub use generation::{
    ManagedGenerationBuildSummary, ReplicationGenerationConfig, ReplicationGenerationFormat,
};
pub use online::{ManagedReplicaQueryLease, ManagedReplicaRefreshReceipt, ManagedReplicaService};
pub use plan::{ReplicationInstallConfig, ReplicationInstallPlanSummary};
pub use promotion::{ManagedReplicaPromotionReceipt, ManagedReplicaPromotionRequest};
pub use seed::{ManagedReplicaSeedReceipt, ManagedReplicaSeedRequest};
