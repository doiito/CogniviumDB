//! Single-use continuation of an admitted candidate without its writer permit.

use std::{fmt, mem, sync::TryLockError};

use cognivium_common::{Deadline, ExclusiveGate, MemoryReservation, Result, StableError};
use cognivium_storage_api::PreparedWrite;
use cognivium_storage_delta::DeltaMemTable;
use cognivium_types::CommitSeq;

use super::Prepared;
use crate::LocalStorage;

/// Owns the original candidate and memory while external preparation runs.
/// It neither holds a publication permit nor grants authority after head drift.
pub struct DetachedPreparedWrite {
    candidate: DeltaMemTable,
    seq: CommitSeq,
    manifest_generation: u64,
    mutation_count: usize,
    origin: ExclusiveGate,
    deadline: Option<Deadline>,
    _owner: MemoryReservation,
}

impl fmt::Debug for DetachedPreparedWrite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DetachedPreparedWrite")
            .field("commit_seq", &self.seq)
            .finish_non_exhaustive()
    }
}

impl LocalStorage {
    /// Move an admitted candidate out of exclusive publication admission.
    /// The original Delta allocation remains owned; no candidate is rebuilt.
    pub fn detach_prepared_write(
        &self,
        write: Box<dyn PreparedWrite>,
        deadline: Deadline,
    ) -> Result<DetachedPreparedWrite> {
        self.detach_prepared_write_with_optional_deadline(write, Some(deadline))
    }

    /// Detach without inventing an endpoint for operations which have none.
    /// A supplied deadline remains attached to the original candidate.
    pub fn detach_prepared_write_with_optional_deadline(
        &self,
        write: Box<dyn PreparedWrite>,
        deadline: Option<Deadline>,
    ) -> Result<DetachedPreparedWrite> {
        self.require_writable()?;
        self.ensure_write_healthy()?;
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        let prepared = write
            .into_any()
            .downcast::<Prepared>()
            .map_err(|_| invalid())?;
        if !prepared.permit.belongs_to(&self.prepared_gate) {
            return Err(invalid());
        }
        let owner = self
            .metadata_memory
            .reserve(mem::size_of::<DetachedPreparedWrite>())?;
        let Prepared {
            candidate,
            seq,
            manifest_generation,
            mutation_count,
            permit,
        } = *prepared;
        let detached = DetachedPreparedWrite {
            candidate,
            seq,
            manifest_generation,
            mutation_count,
            origin: self.prepared_gate.clone(),
            deadline,
            _owner: owner,
        };
        drop(permit);
        Ok(detached)
    }

    /// Restore admission only for the original instance, sequence, manifest
    /// and earliest deadline. Busy/stale paths never wait or rebuild a plan.
    pub fn reattach_prepared_write(
        &self,
        detached: DetachedPreparedWrite,
        deadline: Deadline,
    ) -> Result<Box<dyn PreparedWrite>> {
        self.reattach_prepared_write_with_optional_deadline(detached, Some(deadline))
    }

    /// Nonblocking readmission preserving the earliest supplied endpoint.
    /// None adds no deadline and never removes the candidate's original one.
    pub fn reattach_prepared_write_with_optional_deadline(
        &self,
        detached: DetachedPreparedWrite,
        deadline: Option<Deadline>,
    ) -> Result<Box<dyn PreparedWrite>> {
        if !detached.origin.same_gate(&self.prepared_gate) {
            return Err(invalid());
        }
        let deadline = detached.deadline.into_iter().chain(deadline).min();
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        self.require_writable()?;
        self.ensure_write_healthy()?;
        let _maintenance = self.maintenance.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => StableError {
                code: "STORAGE_MAINTENANCE_BUSY".into(),
                message: "storage maintenance is active; retry the original operation".into(),
                retryable: true,
            },
            TryLockError::Poisoned(_) => {
                StableError::new("LOCK_POISONED", "storage maintenance lock poisoned")
            }
        })?;
        self.ensure_write_healthy()?;
        let permit = self
            .prepared_gate
            .try_acquire()
            .ok_or_else(super::pending)?;
        let state = self.read_state()?;
        if state.head.0.checked_add(1) != Some(detached.seq.0)
            || state.file_view.manifest.generation != detached.manifest_generation
        {
            return Err(StableError {
                code: "STORAGE_PREPARED_STALE".into(),
                message: "detached storage candidate no longer matches its original parent".into(),
                retryable: true,
            });
        }
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        let DetachedPreparedWrite {
            candidate,
            seq,
            manifest_generation,
            mutation_count,
            ..
        } = detached;
        Ok(Box::new(Prepared {
            candidate,
            seq,
            manifest_generation,
            mutation_count,
            permit,
        }))
    }
}

fn invalid() -> StableError {
    StableError::new(
        "INVALID_PREPARED_WRITE",
        "prepared write belongs to a different storage owner",
    )
}

#[cfg(test)]
mod tests;
