//! One commit admission gate shared by mutations, maintenance and background jobs.
use super::*;

impl Database {
    pub(super) fn lock_commit(&self) -> Result<std::sync::MutexGuard<'_, ()>> {
        self.ensure_commit_ready()?;
        let guard = self.commit_lock.lock().map_err(lock_error)?;
        self.ensure_commit_ready()?;
        Ok(guard)
    }

    fn ensure_commit_ready(&self) -> Result<()> {
        self.storage.ensure_write_healthy().map_err(storage_error)?;
        if !self.metrics.ready.load(Ordering::Acquire) {
            return Err(Error::RecoveryRequired {
                code: "DATABASE_RECOVERY_REQUIRED".into(),
                message: "database requires recovery and reopen before accepting writes".into(),
            });
        }
        Ok(())
    }

    #[cfg(feature = "fault-injection")]
    pub fn publication_faults(&self) -> cognivium_storage_local::FaultController {
        self.storage.fault_controller()
    }
}
