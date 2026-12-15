//! Root-format capture and fence handoff use only the live transaction gate.
use super::super::root_upgrade::{CapturedRootUpgrade, DurableRootFence};
use super::*;

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn capture_root_upgrade(
        &self,
        deadline: Deadline,
    ) -> Result<CapturedRootUpgrade> {
        let inner = self.root_upgrade_guard()?;
        inner.coordinator.require_healthy()?;
        inner.replayed.capture_root_upgrade(deadline)
    }

    pub(in crate::engine) fn require_root_upgrade_current(
        &self,
        fence: &DurableRootFence,
    ) -> Result<()> {
        let inner = self.root_upgrade_guard()?;
        inner.coordinator.require_healthy()?;
        fence.require_current(&inner.replayed)
    }

    pub(super) fn root_upgrade_guard(&self) -> Result<MutexGuard<'_, Inner>> {
        self.inner.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => Error::Backpressure {
                code: "ENCRYPTED_DATABASE_RUNTIME_BUSY".into(),
                message: "encrypted transaction gate is busy".into(),
            },
            std::sync::TryLockError::Poisoned(_) => Error::RecoveryRequired {
                code: "ENCRYPTED_DATABASE_RUNTIME_POISONED".into(),
                message: "encrypted runtime requires authenticated reopen".into(),
            },
        })
    }
}
