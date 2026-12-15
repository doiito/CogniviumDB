//! One original business ticket across the external WAL provider boundary.
use super::*;
use crate::engine::encrypted_index_commit::{
    CommitFault, PreparedCommit, PreparedManagedBusinessCommit, PreparedTtlBusinessCommit,
};
use crate::model::MemoryTtlReapResponse;
use std::sync::TryLockError;

impl EncryptedDatabaseRuntime {
    /// Preserve initial writer serialization without retaining Engine during
    /// physical WAL I/O. None preserves an original post-admission clock.
    pub(super) fn lock_business_admission(
        &self,
        deadline: Option<Deadline>,
    ) -> Result<MutexGuard<'_, Inner>> {
        loop {
            let inner = self.lock()?;
            inner.coordinator.require_healthy()?;
            let Some(waiter) = inner.replayed.wal.waiter()? else {
                return Ok(inner);
            };
            drop(inner);
            match deadline {
                Some(deadline) => waiter.wait_until(deadline)?,
                None => waiter.wait()?,
            }
        }
    }

    pub(super) fn commit_managed_business<'a, O>(
        &'a self,
        inner: MutexGuard<'a, Inner>,
        prepared: PreparedManagedBusinessCommit<O>,
        original_memory: SharedMemoryBudget,
        fault: CommitFault,
    ) -> Result<ManagedWriteResponse> {
        let (inner, prepared) = self.resume_owned_plan(inner, prepared, &original_memory)?;
        let (inner, prepared, mut task) =
            self.persist_owned_wal(inner, prepared, &original_memory, |prepared, wal| {
                prepared.persist_original_wal(wal)
            })?;
        self.finish_storage_commit(inner, move |inner| {
            let Inner {
                active,
                coordinator,
                replayed,
                ..
            } = inner;
            let result = task.complete(&replayed.wal, |wal| {
                coordinator.commit_prepared_business(
                    wal,
                    &replayed.storage,
                    &mut replayed.state,
                    active,
                    prepared,
                    fault,
                )
            });
            drop(task);
            result
        })
    }

    pub(super) fn commit_ttl_business<'a>(
        &'a self,
        inner: MutexGuard<'a, Inner>,
        prepared: PreparedTtlBusinessCommit,
        original_memory: SharedMemoryBudget,
        fault: CommitFault,
    ) -> Result<MemoryTtlReapResponse> {
        let (inner, prepared) = self.resume_owned_plan(inner, prepared, &original_memory)?;
        let (inner, prepared, mut task) =
            self.persist_owned_wal(inner, prepared, &original_memory, |prepared, wal| {
                prepared.persist_original_wal(wal)
            })?;
        self.finish_storage_commit(inner, move |inner| {
            let Inner {
                active,
                coordinator,
                replayed,
                ..
            } = inner;
            let result = task.complete(&replayed.wal, |wal| {
                coordinator.commit_prepared_ttl(
                    wal,
                    &replayed.storage,
                    &mut replayed.state,
                    active,
                    prepared,
                    fault,
                )
            });
            drop(task);
            result
        })
    }

    // This only returns the same tagged ticket; each caller must invoke its
    // original typed final contract. No authorization/final tag is erased.
    pub(super) fn resume_owned_plan<'a, C, O>(
        &'a self,
        mut inner: MutexGuard<'a, Inner>,
        mut prepared: PreparedCommit<C, Deadline, O>,
        original_memory: &SharedMemoryBudget,
    ) -> Result<(MutexGuard<'a, Inner>, PreparedCommit<C, Deadline, O>)> {
        let (resumed, ticket, pressure_error) =
            self.continue_storage_pressure(inner, prepared, || self.lock_business_continuation())?;
        inner = resumed;
        prepared = ticket;
        if let Some(error) = pressure_error {
            drop(inner);
            drop(prepared);
            return Err(error);
        }
        let deadline = prepared.original_deadline();
        #[cfg(all(test, feature = "fault-injection"))]
        prepared.test_observe_original_clock();
        let expected_head = prepared.original_head();
        let request = inner
            .replayed
            .wal
            .access()?
            .capture_append_rotation(prepared.payload_bytes())
            .map_err(crate::wal::map_error)?;
        let mut ready = None;
        if let Some(request) = request {
            prepared = prepared.detach_storage(&inner.replayed.storage)?;
            drop(inner);
            ready = Some(
                request
                    .prepare_until(deadline)
                    .and_then(|p| p.authenticate_parent_until(deadline))
                    .map_err(|error| {
                        if matches!(
                            error.code.as_str(),
                            "IO_ADMISSION_TIMEOUT" | "DEADLINE_EXCEEDED"
                        ) && deadline.check().is_err()
                        {
                            Error::DeadlineExceeded
                        } else {
                            crate::wal::map_error(error)
                        }
                    })?,
            );
            inner = self.lock_business_continuation()?;
        }
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let head = common_ready_head_locked(&inner)?;
        require_commit_owners(&inner)?;
        if head != expected_head || !inner.transaction_memory.shares_account(original_memory) {
            return Err(Error::Backpressure {
                code: "ENCRYPTED_BUSINESS_PLAN_STALE".into(),
                message: "encrypted business original commit parent or account changed".into(),
            });
        }
        if let Some(ready) = ready {
            prepared = prepared.reattach_storage(&inner.replayed.storage, ready)?;
        }
        Ok((inner, prepared))
    }

    fn lock_business_continuation(&self) -> Result<MutexGuard<'_, Inner>> {
        self.inner.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => Error::Backpressure {
                code: "ENCRYPTED_BUSINESS_WRITE_BUSY".into(),
                message: "encrypted business transaction is busy".into(),
            },
            TryLockError::Poisoned(_) => Error::RecoveryRequired {
                code: "ENCRYPTED_DATABASE_RUNTIME_POISONED".into(),
                message: "encrypted database runtime requires authenticated reopen".into(),
            },
        })
    }
}
