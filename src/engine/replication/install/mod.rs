//! Stopped, generation-based replica installation.

mod plan;
mod seed;
mod serve;

pub use plan::{ReplicationInstallConfig, ReplicationInstallPlanSummary};
pub use seed::{ManagedReplicaSeedReceipt, ManagedReplicaSeedRequest};
