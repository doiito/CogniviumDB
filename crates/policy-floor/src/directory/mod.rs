//! Trusted host source; existing-only opens and explicit bootstrap are distinct.
//! Network adapters must never select this source or bootstrap from a body.
use crate::succession::{SecurityChainState, VerifiedSecuritySuccession};
use crate::{
    FloorError, MAXIMUM_FRESHNESS, MAXIMUM_TENANTS, PolicyFloor, PolicyFloorProvider,
    SecurityStateFloor, valid_identity,
};
use cognivium_common::{
    Deadline, ExclusiveGate, MemoryReservation, ResourceBudget, SharedMemoryBudget, StableError,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use std::{
    collections::BTreeMap,
    fs::File,
    path::PathBuf,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
mod cache;
mod codec;
mod disk;
pub mod faults;
mod task;
pub use cache::DirectorySecurityAnchors;
pub use disk::AnchorPublication;

#[derive(Debug, Clone)]
pub struct DirectoryAnchorConfig {
    /// Must already be a private host-created directory outside the database.
    pub source: PathBuf,
    pub database_root: PathBuf,
    pub authority: String,
    pub freshness: Duration,
    pub emergency_reserve_bytes: u64,
    #[cfg(any(test, feature = "fault-injection"))]
    pub faults: Option<faults::FaultController>,
}
impl DirectoryAnchorConfig {
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn with_fault_controller(mut self, controller: faults::FaultController) -> Self {
        self.faults = Some(controller);
        self
    }
    /// Trusted host configuration; feature-specific hooks stay internal.
    pub fn trusted_host(
        source: PathBuf,
        database_root: PathBuf,
        authority: String,
        freshness: Duration,
        emergency_reserve_bytes: u64,
    ) -> Self {
        Self {
            source,
            database_root,
            authority,
            freshness,
            emergency_reserve_bytes,
            #[cfg(any(test, feature = "fault-injection"))]
            faults: None,
        }
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct AnchorState {
    pub policy_generation: u64,
    pub policy_digest: [u8; 32],
    pub security: SecurityChainState,
}
/// One trusted cache observation. It is data for a later ancestry proof,
/// never a request-supplied authorization capability.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CachedAnchorState {
    pub floor: PolicyFloor,
    pub state: AnchorState,
}
impl CachedAnchorState {
    /// Rechecks the original cache origin and complete head in one nonblocking
    /// read. A later refresh never extends this receipt's original lifetime.
    pub fn verify_current(
        self,
        source: &DirectorySecurityAnchors,
        tenant: &str,
        deadline: Instant,
    ) -> std::result::Result<(), FloorError> {
        crate::check_deadline(deadline)?;
        self.floor.validate()?;
        self.state.validate().map_err(|_| FloorError::Unavailable)?;
        let current = source.cached_anchor_state(tenant, deadline)?;
        if !current.floor.same_origin(&self.floor) || current.state != self.state {
            return Err(FloorError::Changed);
        }
        crate::check_deadline(deadline)
    }
}
impl std::fmt::Debug for AnchorState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AnchorState")
            .field("policy_generation", &self.policy_generation)
            .field("security", &self.security)
            .finish_non_exhaustive()
    }
}
impl AnchorState {
    fn validate(self) -> Result<()> {
        if self.policy_generation == 0
            || self.policy_digest == [0; 32]
            || self.security.generation == 0
            || self.security.commit_seq == 0
            || self.security.digest == [0; 32]
            || self.security.labels_root == [0; 32]
        {
            return Err(AnchorError::InvalidSource);
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnchorError {
    InvalidConfiguration,
    InvalidSource,
    IdentityChanged,
    Changed,
    Busy,
    DeadlineExceeded,
    BudgetExceeded,
    MemoryBudgetExceeded,
    CapacityExceeded,
    TenantUnavailable,
    SourceUnavailable,
    SuccessionRejected,
    PublicationUncertain,
}
impl std::fmt::Display for AnchorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "security anchor operation rejected: {self:?}")
    }
}
impl std::error::Error for AnchorError {}
type Result<T> = std::result::Result<T, AnchorError>;
fn stable(error: StableError) -> AnchorError {
    match error.code.as_str() {
        "DEADLINE_EXCEEDED" | "IO_ADMISSION_TIMEOUT" | "IO_OPERATION_DEADLINE" => {
            AnchorError::DeadlineExceeded
        }
        "BUDGET_EXCEEDED" => AnchorError::BudgetExceeded,
        "MEMORY_BUDGET_EXCEEDED" => AnchorError::MemoryBudgetExceeded,
        code if code.contains("CAPACITY") => AnchorError::CapacityExceeded,
        _ => AnchorError::SourceUnavailable,
    }
}
