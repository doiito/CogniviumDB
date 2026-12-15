//! Test-only access through the real transaction gate; no external Catalog Arc.
use super::*;
use cognivium_common::Digest;
use cognivium_index_catalog::IndexArtifactSnapshot;
use std::sync::TryLockError;

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn enable_retrieve_diagnostics_for_test(&self) {
        self.retrieve_diagnostics
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub(in crate::engine) fn capture_replication_backup_for_test(
        &self,
        deadline: Deadline,
    ) -> Result<Option<crate::engine::encrypted_replication::CapturedEncryptedSourceBackup>> {
        let inner = self.inner.try_lock().map_err(|_| Error::Backpressure {
            code: "ENCRYPTED_DATABASE_RUNTIME_BUSY".into(),
            message: "encrypted capture is busy".into(),
        })?;
        inner.coordinator.require_healthy()?;
        let head = common_ready_head_locked(&inner)?;
        self.encrypted_replication.capture_backup_snapshot(
            head,
            deadline,
            &inner.replayed.backup_catalog_memory,
        )
    }

    pub(in crate::engine) fn source_backup_memory_for_test(
        &self,
    ) -> Result<(SharedMemoryBudget, SharedMemoryBudget)> {
        let inner = self.lock()?;
        Ok((
            inner.replayed.backup_catalog_memory.clone(),
            self.encrypted_replication.backup_memory_for_test(),
        ))
    }

    pub(in crate::engine) fn capture_root_backup_data_for_test(
        &self,
        deadline: Deadline,
    ) -> Result<(
        super::super::captured_backup_data::CapturedRootBackupData,
        Arc<super::super::CapturedIndexArtifactBackup>,
    )> {
        let mut inner = self.inner.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => Error::Backpressure {
                code: "ENCRYPTED_DATABASE_RUNTIME_BUSY".into(),
                message: "encrypted transaction gate is busy".into(),
            },
            TryLockError::Poisoned(_) => Error::RecoveryRequired {
                code: "ENCRYPTED_DATABASE_RUNTIME_POISONED".into(),
                message: "encrypted runtime requires authenticated reopen".into(),
            },
        })?;
        inner.coordinator.require_healthy()?;
        let root = inner.replayed.capture_index_artifact_backup(deadline)?;
        let data = inner.replayed.capture_root_backup_data(root.clone())?;
        Ok((data, root))
    }

    pub(in crate::engine) fn flush_storage_for_backup_test(&self) -> Result<()> {
        let inner = self.lock()?;
        inner.coordinator.require_healthy()?;
        inner
            .replayed
            .storage
            .flush_delta()
            .map(|_| ())
            .map_err(storage_error)
    }

    pub(in crate::engine) fn capture_wal_backup_sources_for_test(
        &self,
        deadline: Deadline,
    ) -> Result<super::super::wal_backup_sources::CapturedWalBackupSources> {
        let mut inner = self.inner.try_lock().map_err(|_| Error::Backpressure {
            code: "ENCRYPTED_DATABASE_RUNTIME_BUSY".into(),
            message: "encrypted transaction gate is busy".into(),
        })?;
        let root = inner.replayed.capture_index_artifact_backup(deadline)?;
        inner.replayed.capture_wal_backup_sources(root)
    }

    pub(in crate::engine) fn capture_index_artifact_backup_for_test(
        &self,
        deadline: Deadline,
    ) -> Result<Arc<super::super::CapturedIndexArtifactBackup>> {
        let mut inner = self.inner.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => Error::Backpressure {
                code: "ENCRYPTED_DATABASE_RUNTIME_BUSY".into(),
                message: "encrypted transaction gate is busy".into(),
            },
            TryLockError::Poisoned(_) => Error::RecoveryRequired {
                code: "ENCRYPTED_DATABASE_RUNTIME_POISONED".into(),
                message: "encrypted runtime requires authenticated reopen".into(),
            },
        })?;
        inner.replayed.capture_index_artifact_backup(deadline)
    }

    pub(in crate::engine) fn capture_index_artifact_snapshot_for_test(
        &self,
        original_catalog_memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<IndexArtifactSnapshot> {
        // A paused provider must not leave a test blocked on Engine indefinitely.
        let inner = self.inner.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => Error::Backpressure {
                code: "ENCRYPTED_DATABASE_RUNTIME_BUSY".into(),
                message: "encrypted transaction gate is busy".into(),
            },
            TryLockError::Poisoned(_) => Error::RecoveryRequired {
                code: "ENCRYPTED_DATABASE_RUNTIME_POISONED".into(),
                message: "encrypted runtime requires authenticated reopen".into(),
            },
        })?;
        let catalog = &inner.replayed.state.catalog.index_catalog;
        let snapshot = catalog
            .capture_artifact_snapshot(original_catalog_memory, deadline)
            .map_err(index_error)?;
        snapshot.require_owner(catalog).map_err(index_error)?;
        Ok(snapshot)
    }

    pub(in crate::engine) fn index_artifact_digests_for_test(
        &self,
        id: &IndexId,
        generation: Generation,
    ) -> Result<(Digest, Digest)> {
        self.lock()?
            .replayed
            .state
            .catalog
            .index_catalog
            .visit_generation(id, generation, |record| {
                let artifact = record.artifact.as_ref().ok_or(Error::NotFound)?;
                Ok((
                    artifact.manifest_digest.clone(),
                    artifact
                        .encrypted_manifest_digest()
                        .ok_or(Error::NotFound)?
                        .clone(),
                ))
            })
            .map_err(index_error)?
            .ok_or(Error::NotFound)?
    }
}
