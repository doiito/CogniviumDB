//! One commit admission gate shared by mutations, maintenance and background jobs.
use super::*;
mod activity;
pub(super) use activity::Activity;
pub use activity::{CommitActivity, CommitWait};

impl Database {
    pub(super) fn lock_commit_before(
        &self,
        deadline: Deadline,
    ) -> Result<std::sync::MutexGuard<'_, ()>> {
        self.ensure_writable()?;
        self.ensure_commit_ready()?;
        let guard = self
            .commit_activity
            .deadline_writes
            .before(&self.commit_lock, deadline)?;
        self.ensure_writable()?;
        self.ensure_commit_ready()?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        Ok(guard)
    }
    /// Nonqueueing control admission. Do not replace this with a blocking lock
    /// or retry loop: caller deadlines include all work before this boundary.
    pub(super) fn try_lock_commit(&self) -> Result<std::sync::MutexGuard<'_, ()>> {
        self.ensure_writable()?;
        self.ensure_commit_ready()?;
        let guard = self.commit_lock.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => {
                self.commit_activity.commit.rejected();
                Error::Backpressure {
                    code: "RETENTION_WRITE_BUSY".into(),
                    message: "database commit gate is busy".into(),
                }
            }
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
        let guard = self.commit_activity.commit.blocking(&self.commit_lock)?;
        self.ensure_writable()?;
        self.ensure_commit_ready()?;
        Ok(guard)
    }

    pub(super) fn lock_consistent_read(&self) -> Result<std::sync::MutexGuard<'_, ()>> {
        self.ensure_commit_ready()?;
        let guard = self
            .commit_activity
            .consistent_reads
            .blocking(&self.commit_lock)?;
        self.ensure_commit_ready()?;
        Ok(guard)
    }

    pub(super) fn try_lock_consistent_read(&self) -> Result<std::sync::MutexGuard<'_, ()>> {
        self.ensure_commit_ready()?;
        let guard = self.commit_lock.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => {
                self.commit_activity.consistent_reads.rejected();
                Error::Backpressure {
                    code: "QUERY_AUDIT_READ_BUSY".into(),
                    message: "database commit gate is busy".into(),
                }
            }
            std::sync::TryLockError::Poisoned(_) => Error::RecoveryRequired {
                code: "DATABASE_RECOVERY_REQUIRED".into(),
                message: "database commit gate is poisoned".into(),
            },
        })?;
        self.ensure_commit_ready()?;
        Ok(guard)
    }

    pub(super) fn ensure_writable(&self) -> Result<()> {
        if self.config.access_mode.writable() {
            Ok(())
        } else {
            Err(Error::CodedConflict {
                code: "READ_ONLY_REPLICA".into(),
                message: "database is opened as a read-only replica".into(),
            })
        }
    }

    pub(super) fn ensure_commit_ready(&self) -> Result<()> {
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

    #[cfg(feature = "fault-injection")]
    pub(super) fn hit_hook_commit_fault(
        &self,
        target: hook_commit_faults::HookCommitFaultTarget,
        point: HookCommitFaultPoint,
    ) -> Result<()> {
        let controller = match target {
            hook_commit_faults::HookCommitFaultTarget::TrustTransition => {
                self.config.hook_trust_commit_faults.as_ref()
            }
            hook_commit_faults::HookCommitFaultTarget::RulePublication => {
                self.config.hook_rule_commit_faults.as_ref()
            }
            hook_commit_faults::HookCommitFaultTarget::HookedResourceWrite => {
                self.config.hooked_resource_commit_faults.as_ref()
            }
        };
        let Some(controller) = controller else {
            return Ok(());
        };
        controller.hit(point).map_err(|_| {
            if point != HookCommitFaultPoint::BeforeWal {
                self.metrics.ready.store(false, Ordering::Release);
            }
            let (code, message) = match target {
                hook_commit_faults::HookCommitFaultTarget::TrustTransition => (
                    "HOOK_TRUST_COMMIT_FAULT",
                    "Hook trust commit requires recovery after an injected fault",
                ),
                hook_commit_faults::HookCommitFaultTarget::RulePublication => (
                    "HOOK_RULE_COMMIT_FAULT",
                    "Hook rule commit requires recovery after an injected fault",
                ),
                hook_commit_faults::HookCommitFaultTarget::HookedResourceWrite => (
                    "HOOKED_RESOURCE_COMMIT_FAULT",
                    "Hooked Resource commit requires recovery after an injected fault",
                ),
            };
            Error::RecoveryRequired {
                code: code.into(),
                message: message.into(),
            }
        })
    }
}
