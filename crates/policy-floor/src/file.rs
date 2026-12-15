use std::{
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use arc_swap::ArcSwapOption;
use cognivium_common::{MemoryReservation, SharedMemoryBudget};

use crate::{
    FloorError, MAXIMUM_FRESHNESS, MAXIMUM_SOURCE_BYTES, PolicyFloor, PolicyFloorProvider,
    check_deadline,
    manifest::{Catalog, TRANSIENT_BYTES},
    valid_identity,
};

struct State {
    catalog: Catalog,
    expires: Instant,
}

/// Operator-maintained, read-only source outside a database root. The host
/// must refresh it; no database mutation ever updates or creates this file.
pub struct PrivateFilePolicyFloors {
    source: PathBuf,
    database_root: PathBuf,
    authority: String,
    freshness: Duration,
    memory: SharedMemoryBudget,
    state: ArcSwapOption<State>,
    reload: Mutex<()>,
    available: AtomicBool,
    invalidations: AtomicU64,
    _ownership: MemoryReservation,
}

impl std::fmt::Debug for PrivateFilePolicyFloors {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PrivateFilePolicyFloors")
            .field("available", &self.available.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}

impl PrivateFilePolicyFloors {
    /// A successful open includes a real private-source refresh. Both paths
    /// must be absolute, and database_root must already exist.
    pub fn open(
        source: &Path,
        database_root: &Path,
        authority: &str,
        memory: SharedMemoryBudget,
        freshness: Duration,
        deadline: Instant,
    ) -> Result<Self, FloorError> {
        check_deadline(deadline)?;
        if !valid_identity(authority)
            || freshness.is_zero()
            || freshness > MAXIMUM_FRESHNESS
            || !source.is_absolute()
            || !database_root.is_absolute()
            || [source, database_root]
                .iter()
                .any(|p| p.to_str().is_none_or(|s| s.len() > 4096))
        {
            return Err(FloorError::InvalidConfiguration);
        }
        let ownership = memory
            .reserve(64 * 1024)
            .map_err(|_| FloorError::MemoryBudgetExceeded)?;
        let root = database_root
            .canonicalize()
            .map_err(|_| FloorError::SourceUnavailable)?;
        if !root.is_dir() {
            return Err(FloorError::InvalidConfiguration);
        }
        let provider = Self {
            source: source.to_owned(),
            database_root: root,
            authority: authority.to_owned(),
            freshness,
            memory,
            state: ArcSwapOption::empty(),
            reload: Mutex::new(()),
            available: AtomicBool::new(false),
            invalidations: AtomicU64::new(0),
            _ownership: ownership,
        };
        provider.refresh(deadline)?;
        Ok(provider)
    }

    /// Only the host control loop calls this method. Errors invalidate every
    /// previously issued receipt and retain the last good succession floor.
    pub fn refresh(&self, deadline: Instant) -> Result<(), FloorError> {
        let _gate = self.reload.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => FloorError::Busy,
            std::sync::TryLockError::Poisoned(_) => {
                self.invalidate();
                FloorError::Unavailable
            }
        })?;
        let result = self.refresh_inner(deadline);
        if result.is_err() {
            self.invalidate();
        }
        result
    }

    fn invalidate(&self) {
        self.available.store(false, Ordering::Release);
        let _ = self
            .invalidations
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1));
    }

    fn checked_source(&self) -> Result<PathBuf, FloorError> {
        let canonical = self
            .source
            .canonicalize()
            .map_err(|_| FloorError::SourceUnavailable)?;
        if canonical.starts_with(&self.database_root) {
            return Err(FloorError::InsideDatabase);
        }
        Ok(canonical)
    }

    fn refresh_inner(&self, deadline: Instant) -> Result<(), FloorError> {
        check_deadline(deadline)?;
        if self.invalidations.load(Ordering::Acquire) == u64::MAX {
            return Err(FloorError::Unavailable);
        }
        let transient = self
            .memory
            .reserve(TRANSIENT_BYTES)
            .map_err(|_| FloorError::MemoryBudgetExceeded)?;
        let canonical = self.checked_source()?;
        let bytes = cognivium_private_file::read_private_bytes(
            &self.source,
            "policy floor source",
            MAXIMUM_SOURCE_BYTES as u64,
        )
        .map_err(|_| FloorError::SourceUnavailable)?;
        if self.checked_source()? != canonical {
            return Err(FloorError::SourceUnavailable);
        }
        check_deadline(deadline)?;
        let candidate = Catalog::compile(&bytes.bytes, &self.authority, &self.memory)?;
        check_deadline(deadline)?;
        if let Some(current) = self.state.load_full() {
            current.catalog.validate_successor(&candidate)?;
        }
        check_deadline(deadline)?;
        // Charge stays alive through the swap; old state is released only
        // after all validation. A failed admission cannot drop the old floor.
        self.state.store(Some(Arc::new(State {
            catalog: candidate,
            expires: Instant::now() + self.freshness,
        })));
        self.available.store(true, Ordering::Release);
        drop(transient);
        Ok(())
    }
}

#[cfg(test)]
#[path = "lock_tests.rs"]
mod tests;

impl PolicyFloorProvider for PrivateFilePolicyFloors {
    fn current_floor(&self, tenant: &str, deadline: Instant) -> Result<PolicyFloor, FloorError> {
        check_deadline(deadline)?;
        if !valid_identity(tenant) {
            return Err(FloorError::InvalidConfiguration);
        }
        if !self.available.load(Ordering::Acquire) {
            return Err(FloorError::Unavailable);
        }
        let epoch = self.invalidations.load(Ordering::Acquire);
        let state = self.state.load_full().ok_or(FloorError::Unavailable)?;
        if Instant::now() >= state.expires || epoch == u64::MAX {
            return Err(FloorError::Unavailable);
        }
        let catalog = &state.catalog;
        let entry = catalog.entry(tenant).ok_or(FloorError::TenantUnavailable)?;
        let receipt = PolicyFloor {
            catalog_generation: catalog.generation,
            catalog_digest: catalog.digest,
            policy_generation: entry.policy_generation,
            policy_digest: entry.policy_digest,
            security: entry.security,
            invalidation_epoch: epoch,
            valid_until: state.expires,
        };
        if !self.available.load(Ordering::Acquire)
            || self.invalidations.load(Ordering::Acquire) != epoch
        {
            return Err(FloorError::Unavailable);
        }
        receipt.validate()?;
        check_deadline(deadline)?;
        Ok(receipt)
    }
}
