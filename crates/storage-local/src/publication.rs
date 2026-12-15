use crate::{
    LocalStorage,
    publication_faults::{FaultPoint, PublicationHooks},
    publisher,
};
use cognivium_common::{
    Result, StableError,
    publication::{PublicationAttempt, RecoveryStatus},
};
use std::path::Path;
use std::sync::atomic::Ordering;

impl LocalStorage {
    /// Constant-work admission for an already authenticated live encrypted
    /// writer. Does not audit files, copy inventory or borrow the format owner.
    pub fn encrypted_write_ready_head(&self) -> Result<cognivium_types::CommitSeq> {
        if !self.encrypted || self.read_only || self.encrypted_runtime.is_none() {
            return Err(StableError::new(
                "STORAGE_ENCRYPTED_WRITER_REQUIRED",
                "an original encrypted writable Storage owner is required",
            ));
        }
        self.require_writable()?;
        self.ensure_write_healthy()?;
        if self.prepared_gate.is_held() {
            return Err(crate::transaction::pending());
        }
        self.head()
    }

    pub fn publication_status(&self) -> RecoveryStatus {
        let local = self.publication_fence.status();
        if local.recovery_required {
            return local;
        }
        // The format owner can be borrowed across provider and filesystem work.
        // Its ledger retains the very same fence plus a sticky lost-owner bit;
        // observing health must not wait for that owner's mutex or allocate.
        if let Some(runtime) = &self.encrypted_runtime
            && (runtime.is_poisoned() || self.encrypted_physical.is_none())
        {
            return RecoveryStatus {
                recovery_required: true,
                first_failed_phase: Some(
                    cognivium_common::publication::PublicationPhase::MemoryInstall,
                ),
            };
        }
        self.encrypted_physical
            .as_ref()
            .map_or(local, |physical| physical.publication_status())
    }
    pub fn is_write_healthy(&self) -> bool {
        self.recovery_ready.load(Ordering::Acquire) && !self.publication_status().recovery_required
    }

    /// Internal publication fence check. Verified startup replay must remain
    /// possible while the externally visible writable state is pending.
    pub fn ensure_write_healthy(&self) -> Result<()> {
        if !self.publication_status().recovery_required {
            Ok(())
        } else {
            Err(recovery_required(
                "Manifest publication requires storage repair and reopen",
            ))
        }
    }

    pub(crate) fn publish_manifest(&self, bytes: &[u8]) -> Result<PublicationAttempt<'_>> {
        self.require_plaintext_maintenance()?;
        self.ensure_write_healthy()?;
        publisher::publish_manifest(
            &self.directory,
            bytes,
            &self.publication_fence,
            &self.publication_hooks,
            &self.device_io,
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
    governor: &cognivium_resource_governor::DeviceIoGovernor,
) -> Result<()> {
    let context = cognivium_resource_governor::IoContext::commit_recovery();
    if has_manifest {
        hooks.hit(FaultPoint::OpenFileSync)?;
        publisher::sync_existing_file_governed(
            &directory.join("MANIFEST.json"),
            governor,
            context,
        )?;
    }
    hooks.hit(FaultPoint::OpenDirectorySync)?;
    publisher::sync_directory_governed(directory, governor, context)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use cognivium_resource_governor::{DeviceIoGovernor, IoClass, IoGovernorConfig};

    use super::*;

    #[test]
    fn recovery_seal_is_governed_as_commit_recovery_before_gc() {
        let directory = tempfile::tempdir().unwrap();
        fs::write(directory.path().join("MANIFEST.json"), b"validated earlier").unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        seal_recovery(
            directory.path(),
            true,
            &PublicationHooks::default(),
            &governor,
        )
        .unwrap();
        let snapshot = governor.snapshot().unwrap();
        let recovery = &snapshot.classes[&IoClass::CommitRecovery];
        assert_eq!(recovery.metadata_admitted_total, 2);
        assert_eq!(recovery.completed_total, 2);
        assert_eq!(recovery.failed_total, 0);
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
    }
}
