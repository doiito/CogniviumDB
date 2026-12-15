//! One bounded purge window on the existing serial maintenance worker.
use super::*;
use cognivium_index_api::ArtifactSweepProgress;

mod config;
mod coordinator;
pub use config::ArtifactPurgeConfig;
pub(super) use coordinator::{Coordinator, PurgeCredit};
#[cfg(test)]
mod tests;

impl Database {
    fn artifact_purge_guard(&self) -> Result<std::sync::MutexGuard<'_, Coordinator>> {
        match self.artifact_purge.try_lock() {
            Ok(guard) => Ok(guard),
            Err(std::sync::TryLockError::WouldBlock) => {
                Err(index_error(cognivium_common::StableError {
                    code: "ARTIFACT_PURGE_BUSY".into(),
                    message: "background artifact purge is busy".into(),
                    retryable: true,
                }))
            }
            Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                // Only this cursor policy is recovered. Actual deletion facts
                // and parent barriers remain in its retained owner. Never
                // clear commit, WAL or Storage health fences here.
                let guard = poisoned.into_inner();
                self.artifact_purge.clear_poison();
                Ok(guard)
            }
        }
    }

    pub(super) fn run_artifact_purge_window(&self) -> Result<Option<ArtifactSweepProgress>> {
        if !self.config.artifact_purge.enabled {
            return Ok(None);
        }
        drop(self.lock_commit()?);
        let deadline = Deadline::after(Duration::from_millis(
            self.resource_governor.config().io.default_wait_millis,
        ));
        let mut coordinator = self.artifact_purge_guard()?;
        let progress = coordinator.advance(
            &self.artifact_store,
            self.config.artifact_purge,
            &self.metrics,
            deadline,
        )?;
        if let Some(progress) = progress {
            tracing::debug!(
                scanned = progress.report.scanned,
                purged = progress.report.purged,
                purged_bytes = progress.report.purged_bytes,
                deferred_busy = progress.deferred_busy,
                scan_complete = progress.scan_complete,
                complete = progress.complete,
                "background quarantine cycle progress"
            );
        }
        Ok(progress)
    }
}
