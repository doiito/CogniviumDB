//! Promote the original root guard only after its shared lifetime is funded.
use super::{
    DatabaseLock, DatabaseLockMode, Deadline, Error, OwnedFileLock, Result, RootDirectory,
};
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use std::{fmt, fs::File, sync::Arc};

pub(super) struct DatabaseLockOwner {
    raw: Option<OriginalRootGuard>,
    shared: Option<Arc<SharedRootOwner>>,
}

struct SharedRootOwner {
    // Declaration order releases the actual OS guard before its memory sponsor.
    lock: Option<OriginalRootGuard>,
    parent: SharedMemoryBudget,
    _memory: MemoryReservation,
}

struct OriginalRootGuard {
    lock: OwnedFileLock,
    directory: RootDirectory,
    mode: DatabaseLockMode,
}

/// A phase owns the same guard as the root, never a duplicated descriptor.
/// No runtime or catalog backreference is retained by this acyclic owner.
#[derive(Clone)]
pub(in crate::engine) struct DatabaseRootLease(Arc<SharedRootOwner>);

/// Move-only write authority; a shared reader cannot construct or clone it.
#[cfg(unix)]
pub(in crate::engine) struct ExclusiveDatabaseRootLease(DatabaseRootLease);

/// Startup borrows the original guard without an Arc, allocation or FD clone.
#[cfg(unix)]
pub(super) struct ExclusiveRootDirectoryRef<'a>(&'a File);

#[cfg(unix)]
impl ExclusiveRootDirectoryRef<'_> {
    pub(super) fn directory(&self) -> &File {
        self.0
    }
}

impl DatabaseLockOwner {
    #[cfg(unix)]
    pub(super) fn borrow_exclusive_directory(&self) -> Result<ExclusiveRootDirectoryRef<'_>> {
        if self.original().mode != DatabaseLockMode::WritableOwner {
            return Err(Error::CodedConflict {
                code: "DATABASE_ROOT_EXCLUSIVE_REQUIRED".into(),
                message: "root mutation requires the original exclusive owner".into(),
            });
        }
        Ok(ExclusiveRootDirectoryRef(
            self.original().directory.as_file(),
        ))
    }

    pub(super) fn new(
        lock: OwnedFileLock,
        directory: RootDirectory,
        mode: DatabaseLockMode,
    ) -> Self {
        Self {
            raw: Some(OriginalRootGuard {
                lock,
                directory,
                mode,
            }),
            shared: None,
        }
    }

    fn original(&self) -> &OriginalRootGuard {
        self.raw
            .as_ref()
            .or_else(|| self.shared.as_ref().and_then(|owner| owner.lock.as_ref()))
            .expect("database root owner always retains its original guard")
    }

    pub(super) fn as_file(&self) -> &File {
        self.original().lock.as_file()
    }

    pub(super) fn as_file_mut(&mut self) -> Result<&mut File> {
        self.raw
            .as_mut()
            .map(|original| original.lock.as_file_mut())
            .ok_or_else(invalid_owner)
    }

    pub(super) fn require_directory(
        &self,
        path: &std::path::Path,
        governor: &DeviceIoGovernor,
        context: IoContext,
    ) -> Result<()> {
        self.original()
            .directory
            .require_named(path, governor, context)?;
        self.original()
            .directory
            .require_lock(self.as_file(), governor, context)
    }

    #[cfg(unix)]
    pub(super) fn capture_exclusive(
        &mut self,
        original_memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<ExclusiveDatabaseRootLease> {
        if self.original().mode != DatabaseLockMode::WritableOwner {
            return Err(Error::CodedConflict {
                code: "DATABASE_ROOT_EXCLUSIVE_REQUIRED".into(),
                message: "root mutation requires the original exclusive owner".into(),
            });
        }
        self.capture(original_memory, deadline)
            .map(ExclusiveDatabaseRootLease)
    }

    pub(super) fn capture(
        &mut self,
        original_memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<DatabaseRootLease> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if let Some(shared) = &self.shared {
            if !shared.parent.shares_account(original_memory) {
                return Err(Error::CodedConflict {
                    code: "DATABASE_ROOT_LEASE_ACCOUNT".into(),
                    message: "root lease requires its original memory account".into(),
                });
            }
            return Ok(DatabaseRootLease(Arc::clone(shared)));
        }
        if self.raw.is_none() {
            return Err(invalid_owner());
        }
        // Prepay the owner, Arc counters and alignment/header margin. No new
        // pool, descriptor, filesystem access or external callback is involved.
        let bytes = size_of::<SharedRootOwner>() + 2 * size_of::<usize>() + 64;
        let memory = original_memory
            .reserve(bytes)
            .map_err(|error| Error::Backpressure {
                code: error.code,
                message: error.message,
            })?;
        // All allocation and fallible checks precede removing the raw guard.
        let mut pending = Arc::new(SharedRootOwner {
            lock: None,
            parent: original_memory.clone(),
            _memory: memory,
        });
        let owner = Arc::get_mut(&mut pending).ok_or_else(invalid_owner)?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        owner.lock = Some(self.raw.take().ok_or_else(invalid_owner)?);
        self.shared = Some(Arc::clone(&pending));
        Ok(DatabaseRootLease(pending))
    }
}

#[cfg(unix)]
impl ExclusiveDatabaseRootLease {
    pub(super) fn directory(&self) -> &File {
        self.0
            .0
            .lock
            .as_ref()
            .expect("original root guard is retained")
            .directory
            .as_file()
    }

    pub(in crate::engine) fn require_owner(&self, root: &DatabaseLock) -> Result<()> {
        self.0.require_owner(root)
    }
}

#[cfg(unix)]
impl fmt::Debug for ExclusiveDatabaseRootLease {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ExclusiveDatabaseRootLease")
            .finish_non_exhaustive()
    }
}

impl DatabaseRootLease {
    pub(in crate::engine) fn require_owner(&self, root: &DatabaseLock) -> Result<()> {
        if root
            ._lock
            .shared
            .as_ref()
            .is_some_and(|owner| Arc::ptr_eq(&self.0, owner))
        {
            Ok(())
        } else {
            Err(Error::CodedConflict {
                code: "DATABASE_ROOT_LEASE_OWNER".into(),
                message: "root lease belongs to another database".into(),
            })
        }
    }
}

fn invalid_owner() -> Error {
    Error::CodedConflict {
        code: "DATABASE_ROOT_LEASE_STATE".into(),
        message: "database root owner is not available for initialization".into(),
    }
}

impl fmt::Debug for DatabaseLockOwner {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DatabaseLockOwner")
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for DatabaseRootLease {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DatabaseRootLease")
            .finish_non_exhaustive()
    }
}
