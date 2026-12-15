//! Bounded Storage reencryption and encrypted-artifact quarantine maintenance.

use std::sync::MutexGuard;

use cognivium_common::Deadline;
use cognivium_index_api::ArtifactSweepProgress;
use cognivium_storage_local::StorageReencryptionProgress;

use super::*;
use crate::engine::artifact_purge::{Coordinator, PurgeCredit};

pub(in crate::engine) struct EncryptedBackgroundMaintenanceProgress {
    pub(in crate::engine) storage: Option<StorageReencryptionProgress>,
    pub(in crate::engine) index:
        Option<super::index_reencryption_scheduler::EncryptedIndexMaintenanceProgress>,
    pub(in crate::engine) artifact: Option<ArtifactSweepProgress>,
}

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn run_background_maintenance(
        &self,
    ) -> Result<Option<EncryptedBackgroundMaintenanceProgress>> {
        let (_maintenance, recovered_maintenance_poison) = self.background_maintenance_guard()?;
        let (storage_enabled, index_config, artifact_config, store, wait_millis) = {
            let inner = self.lock()?;
            inner.coordinator.require_healthy()?;
            require_commit_owners(&inner)?;
            (
                inner.replayed.config.storage_reencryption.enabled,
                inner.replayed.config.index_reencryption,
                inner.replayed.config.artifact_purge,
                inner.replayed.artifact_store.clone(),
                inner.replayed.config.resources.io.default_wait_millis,
            )
        };
        if recovered_maintenance_poison {
            // This mutex owns no physical state. Clear only after commit and
            // physical-owner fences above prove the runtime remains healthy.
            self.background_maintenance.clear_poison();
        }
        let mut progress = EncryptedBackgroundMaintenanceProgress {
            storage: None,
            index: None,
            artifact: None,
        };
        if storage_enabled {
            let storage = self
                .storage_maintenance
                .reencrypt_next_storage_file()
                .map_err(storage_error)?;
            tracing::debug!(
                generation = storage.generation,
                manifest_advanced = storage.manifest_advanced,
                file_reencrypted = storage.file_reencrypted,
                remaining_historical_files = storage.remaining_historical_files,
                storage_retirement_ready = storage.retirement_ready,
                "encrypted background Storage reencryption progress"
            );
            let historical_files_remain = storage.remaining_historical_files > 0;
            progress.storage = Some(storage);
            if historical_files_remain {
                return Ok(Some(progress));
            }
        }
        if index_config.enabled {
            let index = self.run_index_reencryption_window(index_config)?;
            tracing::debug!(
                phase = ?index.phase,
                scanned = index.scanned,
                migrated = index.migrated,
                source_historical_files = index.source_historical_files,
                replacement_files = index.replacement_files,
                replacement_physical_bytes = index.replacement_physical_bytes,
                active_handle_replaced = index.active_handle_replaced,
                remaining_historical_generations = ?index.remaining_historical_generations,
                remaining_historical_files = ?index.remaining_historical_files,
                index_retirement_ready = index.retirement_ready,
                cleanup_pending = index.cleanup_pending,
                cleanup_quarantined = index.cleanup_quarantined,
                deferred_busy = index.deferred_busy,
                deferred_stale = index.deferred_stale,
                deferred_resource = index.deferred_resource,
                "encrypted background Index reencryption progress"
            );
            let index_blocks_purge = !index.retirement_ready || index.cleanup_pending;
            progress.index = Some(index);
            if index_blocks_purge {
                return Ok(Some(progress));
            }
        }
        if !artifact_config.enabled {
            return Ok((progress.storage.is_some() || progress.index.is_some()).then_some(progress));
        }
        let (mut coordinator, recovered_poison) = self.artifact_purge_guard()?;
        if !recovered_poison && coordinator.is_cooling_down() {
            return Ok((progress.storage.is_some() || progress.index.is_some()).then_some(progress));
        }
        if recovered_poison {
            // Only cursor policy is recovered. Commit and physical-owner
            // fences above remain authoritative and must validate first.
            self.artifact_purge.clear_poison();
        }
        let deadline = Deadline::after(Duration::from_millis(wait_millis));
        let artifact = coordinator.advance_with(
            artifact_config,
            deadline,
            |cutoff, batch_limit, budget| {
                store.begin_background_quarantine_sweep(cutoff, batch_limit, budget)
            },
            super::super::encrypted_index_artifact_error,
            |credit| self.record_purge_credit(credit),
        )?;
        if let Some(artifact) = artifact {
            tracing::debug!(
                scanned = artifact.report.scanned,
                purged = artifact.report.purged,
                purged_bytes = artifact.report.purged_bytes,
                deferred_busy = artifact.deferred_busy,
                scan_complete = artifact.scan_complete,
                complete = artifact.complete,
                "encrypted background quarantine cycle progress"
            );
        }
        progress.artifact = artifact;
        Ok(
            (progress.storage.is_some() || progress.index.is_some() || progress.artifact.is_some())
                .then_some(progress),
        )
    }

    pub(super) fn background_maintenance_guard(&self) -> Result<(MaintenanceGuard<'_>, bool)> {
        match self.background_maintenance.try_write() {
            Ok(guard) => Ok((guard, false)),
            Err(std::sync::TryLockError::WouldBlock) => Err(Error::Backpressure {
                code: "ENCRYPTED_MAINTENANCE_BUSY".into(),
                message: "encrypted background maintenance is busy".into(),
            }),
            Err(std::sync::TryLockError::Poisoned(poisoned)) => Ok((poisoned.into_inner(), true)),
        }
    }

    fn artifact_purge_guard(&self) -> Result<(MutexGuard<'_, Coordinator>, bool)> {
        match self.artifact_purge.try_lock() {
            Ok(guard) => Ok((guard, false)),
            Err(std::sync::TryLockError::WouldBlock) => Err(Error::Backpressure {
                code: "ENCRYPTED_MAINTENANCE_BUSY".into(),
                message: "encrypted background maintenance is busy".into(),
            }),
            Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                // The caller validates commit and physical-owner fences before
                // it is allowed to clear this cursor-policy poison.
                Ok((poisoned.into_inner(), true))
            }
        }
    }

    fn record_purge_credit(&self, credit: PurgeCredit) {
        self.reclamation_metrics.record_background_purge(
            credit.purged,
            credit.purged_bytes,
            credit.deferred_busy.saturating_add(credit.physical_pending),
        );
    }
}
