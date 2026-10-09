//! One commit admission gate shared by mutations, maintenance and background jobs.
use super::*;

impl Database {
    /// Nonqueueing control admission. Do not replace this with a blocking lock
    /// or retry loop: caller deadlines include all work before this boundary.
    pub(super) fn try_lock_commit(&self) -> Result<std::sync::MutexGuard<'_, ()>> {
        self.ensure_writable()?;
        self.ensure_commit_ready()?;
        let guard = self.commit_lock.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => Error::Backpressure {
                code: "RETENTION_WRITE_BUSY".into(),
                message: "database commit gate is busy".into(),
            },
            std::sync::TryLockError::Poisoned(_) => Error::RecoveryRequired {
                code: "DATABASE_RECOVERY_REQUIRED".into(),
                message: "database commit gate is poisoned".into(),
            },
        })?;
        self.ensure_writable()?;
        self.ensure_commit_ready()?;
        Ok(guard)
    }

    pub(super) fn lock_commit(&self) -> Result<std::sync::MutexGuard<'_, ()>> {
        self.ensure_writable()?;
        self.ensure_commit_ready()?;
        let guard = self.commit_lock.lock().map_err(lock_error)?;
        self.ensure_writable()?;
        self.ensure_commit_ready()?;
        Ok(guard)
    }

    pub(super) fn lock_consistent_read(&self) -> Result<std::sync::MutexGuard<'_, ()>> {
        self.ensure_commit_ready()?;
        let guard = self.commit_lock.lock().map_err(lock_error)?;
        self.ensure_commit_ready()?;
        Ok(guard)
    }

    fn ensure_writable(&self) -> Result<()> {
        if self.config.access_mode.writable() {
            Ok(())
        } else {
            Err(Error::CodedConflict {
                code: "READ_ONLY_REPLICA".into(),
                message: "database is opened as a read-only replica".into(),
            })
        }
    }

    fn ensure_commit_ready(&self) -> Result<()> {
        self.wal_health.ensure_healthy().map_err(wal::map_error)?;
        self.storage.ensure_write_healthy().map_err(storage_error)?;
        if !self.metrics.ready.load(Ordering::Acquire) {
            return Err(Error::RecoveryRequired {
                code: "DATABASE_RECOVERY_REQUIRED".into(),
                message: "database requires recovery and reopen before accepting writes".into(),
            });
        }
        Ok(())
    }

    pub(super) fn append_wal_record(&self, record: &DurableRecord) -> Result<()> {
        self.ensure_writable()?;
        self.wal_health.ensure_healthy().map_err(wal::map_error)?;
        let result = self.wal.lock().map_err(lock_error)?.append(record);
        if !self.wal_health.is_healthy()
            || matches!(
                &result,
                Err(Error::Corruption { .. } | Error::Io(_) | Error::RecoveryRequired { .. })
            )
        {
            self.metrics.ready.store(false, Ordering::Release);
        }
        result
    }

    #[cfg(feature = "fault-injection")]
    pub fn wal_faults(&self) -> Result<cognivium_wal::FaultController> {
        Ok(self.wal.lock().map_err(lock_error)?.fault_controller())
    }

    #[cfg(feature = "fault-injection")]
    pub fn publication_faults(&self) -> cognivium_storage_local::FaultController {
        self.storage.fault_controller()
    }
}
