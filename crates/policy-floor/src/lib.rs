#![forbid(unsafe_code)]

//! Independent operator policy authority. Request paths only read immutable
//! state; the trusted host refreshes the source separately. Database backups
//! must never restore this control-plane source along with business data.

use std::time::Instant;

pub mod directory;
mod file;
mod manifest;
pub mod succession;

pub use file::PrivateFilePolicyFloors;

pub const MAXIMUM_SOURCE_BYTES: usize = 1024 * 1024;
pub const MAXIMUM_TENANTS: usize = 4096;
pub const MAXIMUM_FRESHNESS: std::time::Duration = std::time::Duration::from_secs(30);

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SecurityStateFloor {
    pub generation: u64,
    pub digest: [u8; 32],
}

impl std::fmt::Debug for SecurityStateFloor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecurityStateFloor")
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

/// A data receipt, not an authentication capability. An embedding chooses the
/// trusted provider; callers cannot supply a receipt instead of that provider.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct PolicyFloor {
    pub catalog_generation: u64,
    pub catalog_digest: [u8; 32],
    pub policy_generation: u64,
    pub policy_digest: [u8; 32],
    pub security: Option<SecurityStateFloor>,
    pub invalidation_epoch: u64,
    pub valid_until: Instant,
}

impl std::fmt::Debug for PolicyFloor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PolicyFloor")
            .field("catalog_generation", &self.catalog_generation)
            .field("policy_generation", &self.policy_generation)
            .finish_non_exhaustive()
    }
}

/// Providers must use a trusted independent source, enforce freshness and
/// invalidate receipts on unavailability. Neither method may do request-path
/// network/file I/O or queue behind a writer. See the concrete file provider.
pub trait PolicyFloorProvider: std::fmt::Debug + Send + Sync {
    fn current_floor(&self, tenant: &str, deadline: Instant) -> Result<PolicyFloor, FloorError>;

    fn verify_current(
        &self,
        tenant: &str,
        floor: &PolicyFloor,
        deadline: Instant,
    ) -> Result<(), FloorError> {
        check_deadline(deadline)?;
        floor.validate()?;
        let current = self.current_floor(tenant, deadline)?;
        current.validate()?;
        if !current.same_origin(floor) {
            return Err(FloorError::Changed);
        }
        check_deadline(deadline)
    }
}

impl PolicyFloor {
    pub(crate) fn same_origin(&self, other: &Self) -> bool {
        self.catalog_generation == other.catalog_generation
            && self.catalog_digest == other.catalog_digest
            && self.policy_generation == other.policy_generation
            && self.policy_digest == other.policy_digest
            && self.security == other.security
            && self.invalidation_epoch == other.invalidation_epoch
    }
    /// Defensive validation for receipts from pluggable trusted providers.
    pub fn validate(&self) -> Result<(), FloorError> {
        let now = Instant::now();
        if self.catalog_generation == 0
            || self.policy_generation == 0
            || self.catalog_digest == [0; 32]
            || self.policy_digest == [0; 32]
            || self
                .security
                .is_some_and(|s| s.generation == 0 || s.digest == [0; 32])
            || self.invalidation_epoch == u64::MAX
            || self.valid_until <= now
            || self.valid_until > now + MAXIMUM_FRESHNESS
        {
            return Err(FloorError::Unavailable);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FloorError {
    InvalidConfiguration,
    InvalidSource,
    SourceUnavailable,
    InsideDatabase,
    MemoryBudgetExceeded,
    SuccessionRejected,
    TenantUnavailable,
    Unavailable,
    Changed,
    Busy,
    DeadlineExceeded,
}

impl std::fmt::Display for FloorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidConfiguration => "policy floor configuration is invalid",
            Self::InvalidSource => "policy floor source is invalid or excessive",
            Self::SourceUnavailable => "policy floor source is unavailable",
            Self::InsideDatabase => "policy floor source must be outside the database root",
            Self::MemoryBudgetExceeded => "policy floor shared memory budget exhausted",
            Self::SuccessionRejected => "policy floor succession rejected",
            Self::TenantUnavailable => "policy floor tenant is unavailable",
            Self::Unavailable => "policy floor is unavailable or expired",
            Self::Changed => "policy floor changed before result publication",
            Self::Busy => "policy floor is busy",
            Self::DeadlineExceeded => "policy floor absolute deadline exceeded",
        })
    }
}

impl std::error::Error for FloorError {}

fn check_deadline(deadline: Instant) -> Result<(), FloorError> {
    if Instant::now() >= deadline {
        Err(FloorError::DeadlineExceeded)
    } else {
        Ok(())
    }
}

fn valid_identity(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value.trim() == value
        && !value.chars().any(char::is_control)
}

#[cfg(test)]
mod tests;
