//! Stopped, generation-based replica installation.

mod plan;
mod seed;
mod serve;
mod wal_apply;

pub use plan::{ReplicationInstallConfig, ReplicationInstallPlanSummary};
pub use seed::{ManagedReplicaSeedReceipt, ManagedReplicaSeedRequest};
