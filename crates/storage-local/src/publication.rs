use crate::{
    LocalStorage,
    publication_faults::{FaultPoint, PublicationHooks},
    publisher,
};
use cognivium_common::{
    Result, StableError,
    publication::{PublicationAttempt, RecoveryStatus},
};
use std::fs::OpenOptions;
use std::path::Path;

impl LocalStorage {
    pub fn publication_status(&self) -> RecoveryStatus {
        self.publication_fence.status()
    }
    pub fn is_write_healthy(&self) -> bool {
        self.publication_fence.is_healthy()
    }

    pub fn ensure_write_healthy(&self) -> Result<()> {
        if self.is_write_healthy() {
            Ok(())
        } else {
            Err(recovery_required(
                "Manifest publication requires storage repair and reopen",
            ))
        }
    }

    pub(crate) fn publish_manifest(&self, bytes: &[u8]) -> Result<PublicationAttempt<'_>> {
        self.ensure_write_healthy()?;
        publisher::publish_manifest(
            &self.directory,
            bytes,
            &self.publication_fence,
            &self.publication_hooks,
        )
        .map_err(|error| {
            if self.is_write_healthy() {
                error
            } else {
                recovery_required(error.message)
            }
        })
    }

    pub(crate) fn before_install<'a>(
        &self,
        attempt: PublicationAttempt<'a>,
    ) -> Result<PublicationAttempt<'a>> {
        if let Err(error) = self.publication_hooks.hit(FaultPoint::BeforeInstall) {
            drop(attempt);
            return Err(recovery_required(error.message));
        }
        Ok(attempt)
    }

    pub(crate) fn complete_publication(&self, attempt: PublicationAttempt<'_>) -> Result<()> {
        if let Err(error) = self.publication_hooks.hit(FaultPoint::Installed) {
            drop(attempt);
            return Err(recovery_required(error.message));
        }
        attempt.complete();
        Ok(())
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn fault_controller(&self) -> crate::FaultController {
        self.publication_hooks.controller.clone()
    }
}

pub(crate) fn recovery_required(message: impl Into<String>) -> StableError {
    StableError::new("STORAGE_RECOVERY_REQUIRED", message)
}

/// Called only after validating the visible active view, before any orphan GC.
pub(crate) fn seal_recovery(
    directory: &Path,
    has_manifest: bool,
    hooks: &PublicationHooks,
) -> Result<()> {
    if has_manifest {
        hooks.hit(FaultPoint::OpenFileSync)?;
        OpenOptions::new()
            .read(true)
            .open(directory.join("MANIFEST.json"))
            .map_err(crate::manifest::io_error)?
            .sync_all()
            .map_err(crate::manifest::io_error)?;
    }
    hooks.hit(FaultPoint::OpenDirectorySync)?;
    publisher::sync_directory(directory)
}
