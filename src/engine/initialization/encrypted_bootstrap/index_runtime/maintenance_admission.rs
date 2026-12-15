//! Per-database backup readers and exclusive maintenance, funded by the original catalog.
use std::{
    sync::{
        Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, TryLockError,
        TryLockResult,
    },
    thread::{self, ThreadId},
};

use cognivium_common::{MemoryReservation, SharedMemoryBudget};

use crate::engine::{Error, Result};

use super::super::encrypted_index_artifact_error;

#[cfg(test)]
mod tests;

pub(super) struct MaintenanceAdmission {
    state: Mutex<ActiveLeases>,
    gate: RwLock<()>,
    memory: SharedMemoryBudget,
    _owner: MemoryReservation,
}

#[derive(Default)]
struct ActiveLeases {
    backups: Option<Box<BackupThread>>,
    writer: Option<ThreadId>,
}

struct BackupThread {
    thread: ThreadId,
    depth: usize,
    next: Option<Box<Self>>,
    owner: Option<MemoryReservation>,
}

const BACKUP_THREAD_BYTES: usize = size_of::<BackupThread>() + size_of::<[usize; 8]>();

pub(super) struct BackupLease<'a> {
    admission: &'a MaintenanceAdmission,
    thread: ThreadId,
    _guard: RwLockReadGuard<'a, ()>,
}

pub(super) struct MaintenanceGuard<'a> {
    admission: &'a MaintenanceAdmission,
    _guard: RwLockWriteGuard<'a, ()>,
}

impl MaintenanceAdmission {
    pub(super) fn new(memory: &SharedMemoryBudget) -> Result<Self> {
        let owner = memory
            .reserve(size_of::<Self>())
            .map_err(encrypted_index_artifact_error)?;
        Ok(Self {
            state: Mutex::new(ActiveLeases::default()),
            gate: RwLock::new(()),
            memory: memory.clone(),
            _owner: owner,
        })
    }

    fn state(&self) -> MutexGuard<'_, ActiveLeases> {
        // Only bounded, callback-free registration updates occur under this
        // mutex. Recover the records; physical health belongs to the caller.
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }

    pub(super) fn try_write(&self) -> TryLockResult<MaintenanceGuard<'_>> {
        let (guard, poisoned) = match self.gate.try_write() {
            Ok(guard) => (guard, false),
            Err(TryLockError::Poisoned(error)) => (error.into_inner(), true),
            Err(TryLockError::WouldBlock) => return Err(TryLockError::WouldBlock),
        };
        self.state().writer = Some(thread::current().id());
        let guard = MaintenanceGuard {
            admission: self,
            _guard: guard,
        };
        if poisoned {
            Err(TryLockError::Poisoned(PoisonError::new(guard)))
        } else {
            Ok(guard)
        }
    }

    pub(super) fn try_backup(&self) -> Result<(BackupLease<'_>, bool)> {
        let (guard, poisoned) = match self.gate.try_read() {
            Ok(guard) => (guard, false),
            Err(TryLockError::Poisoned(error)) => (error.into_inner(), true),
            Err(TryLockError::WouldBlock) => {
                return Err(Error::Backpressure {
                    code: "ENCRYPTED_MAINTENANCE_BUSY".into(),
                    message: "encrypted maintenance prevents backup capture".into(),
                });
            }
        };
        let thread = thread::current().id();
        let mut state = self.state();
        let mut current = state.backups.as_deref_mut();
        while let Some(entry) = current {
            if entry.thread == thread {
                entry.depth = entry
                    .depth
                    .checked_add(1)
                    .ok_or_else(|| Error::Conflict("backup lease nesting exhausted".into()))?;
                return Ok((
                    BackupLease {
                        admission: self,
                        thread,
                        _guard: guard,
                    },
                    poisoned,
                ));
            }
            current = entry.next.as_deref_mut();
        }
        let owner = self
            .memory
            .reserve(BACKUP_THREAD_BYTES)
            .map_err(encrypted_index_artifact_error)?;
        state.backups = Some(Box::new(BackupThread {
            thread,
            depth: 1,
            next: state.backups.take(),
            owner: Some(owner),
        }));
        Ok((
            BackupLease {
                admission: self,
                thread,
                _guard: guard,
            },
            poisoned,
        ))
    }

    pub(super) fn reject_checkpoint_reentry(&self) -> Result<()> {
        let thread = thread::current().id();
        let state = self.state();
        let mut reentrant = state.writer == Some(thread);
        let mut current = state.backups.as_deref();
        while let Some(entry) = current {
            reentrant |= entry.thread == thread;
            current = entry.next.as_deref();
        }
        if reentrant {
            Err(Error::Backpressure {
                code: "ENCRYPTED_CHECKPOINT_REENTRANT_MAINTENANCE".into(),
                message: "checkpoint cannot wait on this thread's backup or maintenance lease"
                    .into(),
            })
        } else {
            Ok(())
        }
    }

    /// The caller must first validate its coordinator and physical owners.
    pub(super) fn clear_poison(&self) {
        self.gate.clear_poison();
    }

    fn release_backup_thread(&self, thread: ThreadId) {
        let mut state = self.state();
        let mut link = &mut state.backups;
        while link.as_ref().is_some_and(|entry| entry.thread != thread) {
            let Some(entry) = link.as_mut() else {
                return;
            };
            link = &mut entry.next;
        }
        let Some(entry) = link.as_mut() else {
            return;
        };
        if entry.depth > 1 {
            entry.depth -= 1;
            return;
        }
        let Some(mut entry) = link.take() else {
            return;
        };
        *link = entry.next.take();
        let owner = entry.owner.take();
        drop(entry);
        drop(owner);
    }
}

impl Drop for BackupLease<'_> {
    fn drop(&mut self) {
        self.admission.release_backup_thread(self.thread);
    }
}

impl Drop for MaintenanceGuard<'_> {
    fn drop(&mut self) {
        self.admission.state().writer = None;
    }
}
