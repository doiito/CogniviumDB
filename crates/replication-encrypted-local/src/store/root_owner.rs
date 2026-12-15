//! Physical-root lease and the unique source coordinator across store clones.
use std::sync::{Arc, Mutex, MutexGuard, TryLockError, Weak};

use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget, StableError};
use cognivium_file_lock::OwnedFileLock;

use crate::control::RuntimeOwner;

pub(crate) struct PackageRootOwner {
    _lock: OwnedFileLock,
    factory: Mutex<()>,
    source: Mutex<Weak<RuntimeOwner>>,
    _memory: MemoryReservation,
}

impl std::fmt::Debug for PackageRootOwner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedPackageRootOwner")
            .finish_non_exhaustive()
    }
}

pub(crate) const fn root_owner_memory_bytes() -> usize {
    // Weak retains one expired coordinator allocation until replacement/root
    // destruction. Sponsor that storage as well as this fixed root service.
    size_of::<PackageRootOwner>() + size_of::<RuntimeOwner>() + 4 * size_of::<usize>() + 128
}

impl PackageRootOwner {
    pub(crate) fn admit(memory: &SharedMemoryBudget) -> Result<MemoryReservation> {
        memory.reserve(root_owner_memory_bytes())
    }

    pub(super) fn new(lock: OwnedFileLock, memory: MemoryReservation) -> Arc<Self> {
        Arc::new(Self {
            _lock: lock,
            factory: Mutex::new(()),
            source: Mutex::new(Weak::new()),
            _memory: memory,
        })
    }

    pub(crate) fn begin_source_factory(&self) -> Result<MutexGuard<'_, ()>> {
        match self.factory.try_lock() {
            Ok(guard) => Ok(guard),
            // Only constructor serialization lives here, not durable state.
            // A retry must still authenticate authority. Do not clear runtime
            // or operation poison through this gate.
            Err(TryLockError::Poisoned(error)) => Ok(error.into_inner()),
            Err(TryLockError::WouldBlock) => Err(source_busy()),
        }
    }

    pub(crate) fn finish_source_factory(&self) {
        self.factory.clear_poison();
    }

    pub(crate) fn source(&self) -> Result<Option<Arc<RuntimeOwner>>> {
        Ok(self.source.lock().map_err(root_lock_error)?.upgrade())
    }

    pub(crate) fn install_source(&self, owner: &Arc<RuntimeOwner>) -> Result<()> {
        let mut slot = self.source.lock().map_err(root_lock_error)?;
        // Do not create/drop a temporary last strong reference under the slot
        // mutex: RuntimeOwner teardown can release a user provider capability.
        if slot.strong_count() != 0 {
            return Err(source_busy());
        }
        *slot = Arc::downgrade(owner);
        Ok(())
    }
}

pub(crate) fn source_busy() -> StableError {
    StableError {
        code: "REPLICATION_SOURCE_BUSY".into(),
        message: "encrypted replication source coordinator is busy".into(),
        retryable: true,
    }
}

fn root_lock_error<T>(_: std::sync::PoisonError<T>) -> StableError {
    StableError::new(
        "REPLICATION_ENCRYPTED_LOCK",
        "encrypted replication root ownership is unavailable",
    )
}
