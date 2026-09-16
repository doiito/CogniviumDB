//! Stopped, generation-based replica installation.

mod advance;
mod plan;
mod seed;
mod serve;
mod verify;
mod wal_apply;

pub use advance::{ManagedReplicaInstallReceipt, ManagedReplicaInstallRequest};
pub use cognivium_replication_api::PackageSource;
pub use plan::{ReplicationInstallConfig, ReplicationInstallPlanSummary};
pub use seed::{ManagedReplicaSeedReceipt, ManagedReplicaSeedRequest};
