//! Bounded discovery, migration, and old-revision cleanup for one database.

use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget};
use cognivium_index_api::{ArtifactKey, ArtifactReclamationOutcome};
use cognivium_index_artifact_local::{
    EncryptedArtifactPhysicalBinding, EncryptedLocalArtifactStore, MAX_ARTIFACT_FILES,
};
use cognivium_index_catalog::{
    IndexMaintenanceEpoch, IndexMaintenancePhase, IndexMaintenancePosition,
};

use super::index_reencryption::{PendingRevisionCleanup, ReencryptionStep};
use super::*;
use crate::engine::{IndexReencryptionConfig, IndexReencryptionPhase};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Audit,
    Migration,
    Ready,
}

pub(super) struct Coordinator {
    stage: Stage,
    phase: IndexMaintenancePhase,
    after: Option<IndexMaintenancePosition>,
    epoch: Option<IndexMaintenanceEpoch>,
    audit_historical_generations: u64,
    audit_historical_files: u64,
    remaining_historical_generations: Option<u64>,
    remaining_historical_files: Option<u64>,
    pending_cleanup: Option<PendingRevisionCleanup>,
}

impl Default for Coordinator {
    fn default() -> Self {
        Self {
            stage: Stage::Audit,
            phase: IndexMaintenancePhase::Active,
            after: None,
            epoch: None,
            audit_historical_generations: 0,
            audit_historical_files: 0,
            remaining_historical_generations: None,
            remaining_historical_files: None,
            pending_cleanup: None,
        }
    }
}

impl std::fmt::Debug for Coordinator {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IndexReencryptionCoordinator")
            .field("stage", &self.stage)
            .field("phase", &self.phase)
            .field("has_cursor", &self.after.is_some())
            .field("has_epoch", &self.epoch.is_some())
            .field(
                "remaining_historical_generations",
                &self.remaining_historical_generations,
            )
            .field(
                "remaining_historical_files",
                &self.remaining_historical_files,
            )
            .field("pending_cleanup", &self.pending_cleanup.is_some())
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) struct EncryptedIndexMaintenanceProgress {
    pub(in crate::engine) phase: IndexReencryptionPhase,
    pub(in crate::engine) scanned: bool,
    pub(in crate::engine) migrated: bool,
    pub(in crate::engine) source_historical_files: usize,
    pub(in crate::engine) replacement_files: usize,
    pub(in crate::engine) replacement_physical_bytes: u64,
    pub(in crate::engine) active_handle_replaced: bool,
    pub(in crate::engine) remaining_historical_generations: Option<u64>,
    pub(in crate::engine) remaining_historical_files: Option<u64>,
    pub(in crate::engine) retirement_ready: bool,
    pub(in crate::engine) cleanup_pending: bool,
    pub(in crate::engine) cleanup_quarantined: bool,
    pub(in crate::engine) deferred_busy: u32,
    pub(in crate::engine) deferred_stale: u32,
    pub(in crate::engine) deferred_resource: u32,
}

struct SelectedGeneration {
    position: IndexMaintenancePosition,
    key: ArtifactKey,
    physical: EncryptedArtifactPhysicalBinding,
    store: Arc<EncryptedLocalArtifactStore>,
    epoch: IndexMaintenanceEpoch,
}

impl EncryptedDatabaseRuntime {
    pub(super) fn run_index_reencryption_window(
        &self,
        config: IndexReencryptionConfig,
    ) -> Result<EncryptedIndexMaintenanceProgress> {
        let mut coordinator = match self.index_reencryption.try_lock() {
            Ok(coordinator) => coordinator,
            Err(std::sync::TryLockError::WouldBlock) => {
                return Err(Error::Backpressure {
                    code: "ENCRYPTED_MAINTENANCE_BUSY".into(),
                    message: "encrypted background maintenance is busy".into(),
                });
            }
            Err(std::sync::TryLockError::Poisoned(_)) => {
                return Err(Error::RecoveryRequired {
                    code: "ENCRYPTED_INDEX_REENCRYPT_COORDINATOR_POISONED".into(),
                    message: "encrypted index maintenance coordinator requires restart recovery"
                        .into(),
                });
            }
        };
        if coordinator.pending_cleanup.is_some() {
            return self.run_pending_cleanup(config, &mut coordinator);
        }
        if coordinator.stage == Stage::Ready {
            let current_epoch = self.current_maintenance_epoch()?;
            if coordinator.epoch == Some(current_epoch) {
                return Ok(coordinator.progress(IndexReencryptionPhase::Ready));
            }
            coordinator.restart_audit(current_epoch);
        }

        let (selected, reset_for_epoch) = self.select_generation(config, &mut coordinator)?;
        let Some(selected) = selected else {
            let mut progress = coordinator.progress(coordinator.public_phase());
            progress.deferred_stale = u32::from(reset_for_epoch);
            return Ok(progress);
        };
        let mut progress = match coordinator.stage {
            Stage::Audit => self.run_dependency_audit(config, &mut coordinator, selected),
            Stage::Migration => self.run_migration(config, &mut coordinator, selected),
            Stage::Ready => unreachable!("ready returns before selection"),
        }?;
        progress.deferred_stale = progress
            .deferred_stale
            .saturating_add(u32::from(reset_for_epoch));
        Ok(progress)
    }

    fn select_generation(
        &self,
        config: IndexReencryptionConfig,
        coordinator: &mut Coordinator,
    ) -> Result<(Option<SelectedGeneration>, bool)> {
        let inner = self.lock()?;
        inner.coordinator.require_healthy()?;
        require_commit_owners(&inner)?;
        let catalog = &inner.replayed.state.catalog.index_catalog;
        let current_epoch = catalog.maintenance_epoch().map_err(index_error)?;
        let reset_for_epoch = coordinator
            .epoch
            .is_some_and(|epoch| epoch != current_epoch);
        if coordinator.epoch != Some(current_epoch) {
            coordinator.restart_audit(current_epoch);
        }
        let mut allowance = config.catalog_scan_candidates;
        loop {
            let page = catalog
                .next_maintenance_page(coordinator.phase, coordinator.after.as_ref(), allowance)
                .map_err(index_error)?;
            if page.epoch != current_epoch {
                return Err(Error::Backpressure {
                    code: "ENCRYPTED_INDEX_REENCRYPT_STALE".into(),
                    message: "encrypted index maintenance Catalog changed during selection".into(),
                });
            }
            allowance = allowance.saturating_sub(page.examined);
            if page.selected {
                let position = page.position.expect("selected maintenance page position");
                let record = catalog
                    .get(position.index_id(), position.generation())
                    .map_err(index_error)?
                    .ok_or_else(stale_selection)?;
                super::index_reencryption::validate_index_admin_generation(
                    &record,
                    position.index_id(),
                    position.generation(),
                )?;
                let artifact = record.artifact.as_ref().ok_or_else(stale_selection)?;
                let physical = super::super::encrypted_index_artifact_physical_binding(artifact)?;
                return Ok((
                    Some(SelectedGeneration {
                        key: ArtifactKey {
                            index_id: position.index_id().clone(),
                            generation: position.generation(),
                        },
                        position,
                        physical,
                        store: inner.replayed.artifact_store.clone(),
                        epoch: current_epoch,
                    }),
                    reset_for_epoch,
                ));
            }
            if let Some(position) = page.position {
                coordinator.after = Some(position);
            }
            if page.complete && coordinator.advance_phase() {
                coordinator.finish_pass();
                return Ok((None, reset_for_epoch));
            }
            if allowance == 0 {
                return Ok((None, reset_for_epoch));
            }
        }
    }

    fn run_dependency_audit(
        &self,
        config: IndexReencryptionConfig,
        coordinator: &mut Coordinator,
        selected: SelectedGeneration,
    ) -> Result<EncryptedIndexMaintenanceProgress> {
        let mut budget = operation_budget(config, 1);
        let dependency = match selected.store.key_dependency_snapshot_bound_controlled(
            &selected.key,
            &selected.physical,
            &mut budget,
        ) {
            Ok(dependency) => dependency,
            Err(error) => {
                return defer_artifact_error(
                    coordinator.progress(IndexReencryptionPhase::Audit),
                    error,
                );
            }
        };
        if self.current_maintenance_epoch()? != selected.epoch {
            let epoch = self.current_maintenance_epoch()?;
            coordinator.restart_audit(epoch);
            let mut progress = coordinator.progress(IndexReencryptionPhase::Audit);
            progress.deferred_stale = 1;
            return Ok(progress);
        }
        if dependency.historical_files > 0 {
            coordinator.audit_historical_generations = coordinator
                .audit_historical_generations
                .checked_add(1)
                .ok_or_else(count_limit)?;
            coordinator.audit_historical_files = coordinator
                .audit_historical_files
                .checked_add(u64::try_from(dependency.historical_files).map_err(|_| count_limit())?)
                .ok_or_else(count_limit)?;
        }
        coordinator.after = Some(selected.position);
        let mut progress = coordinator.progress(IndexReencryptionPhase::Audit);
        progress.scanned = true;
        progress.source_historical_files = dependency.historical_files;
        Ok(progress)
    }

    fn run_migration(
        &self,
        config: IndexReencryptionConfig,
        coordinator: &mut Coordinator,
        selected: SelectedGeneration,
    ) -> Result<EncryptedIndexMaintenanceProgress> {
        let mut budget = operation_budget(config, MAX_ARTIFACT_FILES);
        let step = match self.reencrypt_index_generation_controlled_under_maintenance(
            &selected.key.index_id,
            selected.key.generation,
            &mut budget,
        ) {
            Ok(step) => step,
            Err(error) => {
                return defer_engine_error(
                    coordinator.progress(IndexReencryptionPhase::Migration),
                    error,
                );
            }
        };
        self.accept_migration(coordinator, selected.position, step)
    }

    fn accept_migration(
        &self,
        coordinator: &mut Coordinator,
        position: IndexMaintenancePosition,
        step: ReencryptionStep,
    ) -> Result<EncryptedIndexMaintenanceProgress> {
        coordinator.epoch = Some(step.epoch);
        coordinator.after = Some(position);
        if step.progress.migrated {
            let Some(cleanup) = step.cleanup else {
                return Err(Error::RecoveryRequired {
                    code: "ENCRYPTED_INDEX_REENCRYPT_ACCOUNTING".into(),
                    message: "encrypted index migration omitted physical cleanup debt".into(),
                });
            };
            // The Catalog rebind is already durable. Retain its cleanup debt
            // before validating in-memory counters so an accounting fault can
            // never permit another migration to strand an extra revision.
            coordinator.pending_cleanup = Some(cleanup);
            let generations = coordinator
                .remaining_historical_generations
                .and_then(|value| value.checked_sub(1));
            let files = coordinator.remaining_historical_files.and_then(|value| {
                value.checked_sub(u64::try_from(step.progress.source_historical_files).ok()?)
            });
            let (Some(generations), Some(files)) = (generations, files) else {
                return Err(Error::RecoveryRequired {
                    code: "ENCRYPTED_INDEX_REENCRYPT_ACCOUNTING".into(),
                    message: "encrypted index maintenance remaining count became inconsistent"
                        .into(),
                });
            };
            coordinator.remaining_historical_generations = Some(generations);
            coordinator.remaining_historical_files = Some(files);
        } else if step.cleanup.is_some() {
            return Err(Error::RecoveryRequired {
                code: "ENCRYPTED_INDEX_REENCRYPT_ACCOUNTING".into(),
                message: "encrypted index no-op produced physical cleanup debt".into(),
            });
        }
        let mut progress = coordinator.progress(IndexReencryptionPhase::Migration);
        progress.scanned = step.progress.scanned;
        progress.migrated = step.progress.migrated;
        progress.source_historical_files = step.progress.source_historical_files;
        progress.replacement_files = step.progress.replacement_files;
        progress.replacement_physical_bytes = step.progress.replacement_physical_bytes;
        progress.active_handle_replaced = step.progress.active_handle_replaced;
        Ok(progress)
    }

    fn run_pending_cleanup(
        &self,
        config: IndexReencryptionConfig,
        coordinator: &mut Coordinator,
    ) -> Result<EncryptedIndexMaintenanceProgress> {
        let pending = coordinator
            .pending_cleanup
            .as_ref()
            .expect("pending cleanup checked");
        let store = {
            let inner = self.lock()?;
            inner.coordinator.require_healthy()?;
            require_commit_owners(&inner)?;
            let record = inner
                .replayed
                .state
                .catalog
                .index_catalog
                .get(&pending.key.index_id, pending.key.generation)
                .map_err(index_error)?
                .ok_or_else(stale_selection)?;
            let artifact = record.artifact.as_ref().ok_or_else(stale_selection)?;
            let current = super::super::encrypted_index_artifact_physical_binding(artifact)?;
            if current == pending.physical {
                return Err(Error::RecoveryRequired {
                    code: "ENCRYPTED_INDEX_REENCRYPT_CLEANUP_SELECTED".into(),
                    message: "encrypted index old revision is still selected by Catalog".into(),
                });
            }
            inner.replayed.artifact_store.clone()
        };
        let mut budget = operation_budget(config, 1);
        let result = (|| {
            let mut session = store.begin_reclamation_recovery(&mut budget)?;
            session.reconcile_bound(
                &pending.key,
                &pending.logical_manifest_digest,
                &pending.physical,
                "durable encrypted index revision replacement",
            )
        })();
        match result {
            Ok(ArtifactReclamationOutcome::Quarantined(_)) => {
                coordinator.pending_cleanup = None;
                let mut progress = coordinator.progress(IndexReencryptionPhase::Cleanup);
                progress.cleanup_quarantined = true;
                Ok(progress)
            }
            Ok(ArtifactReclamationOutcome::AbsentAfterBarrier) => {
                coordinator.pending_cleanup = None;
                Ok(coordinator.progress(IndexReencryptionPhase::Cleanup))
            }
            Err(error) => {
                defer_artifact_error(coordinator.progress(IndexReencryptionPhase::Cleanup), error)
            }
        }
    }

    fn current_maintenance_epoch(&self) -> Result<IndexMaintenanceEpoch> {
        let inner = self.lock()?;
        inner.coordinator.require_healthy()?;
        require_commit_owners(&inner)?;
        inner
            .replayed
            .state
            .catalog
            .index_catalog
            .maintenance_epoch()
            .map_err(index_error)
    }

    #[cfg(test)]
    pub(in crate::engine) fn poison_index_reencryption_coordinator_for_test(&self) {
        let _coordinator = self.index_reencryption.lock().unwrap();
        panic!("injected encrypted index coordinator panic");
    }
}

impl Coordinator {
    fn restart_audit(&mut self, epoch: IndexMaintenanceEpoch) {
        self.stage = Stage::Audit;
        self.phase = IndexMaintenancePhase::Active;
        self.after = None;
        self.epoch = Some(epoch);
        self.audit_historical_generations = 0;
        self.audit_historical_files = 0;
        self.remaining_historical_generations = None;
        self.remaining_historical_files = None;
    }

    /// Returns true after completing Retired and resetting the phase cursor.
    fn advance_phase(&mut self) -> bool {
        self.after = None;
        self.phase = match self.phase {
            IndexMaintenancePhase::Active => IndexMaintenancePhase::Ready,
            IndexMaintenancePhase::Ready => IndexMaintenancePhase::Retired,
            IndexMaintenancePhase::Retired => {
                self.phase = IndexMaintenancePhase::Active;
                return true;
            }
        };
        false
    }

    fn finish_pass(&mut self) {
        match self.stage {
            Stage::Audit => {
                self.remaining_historical_generations = Some(self.audit_historical_generations);
                self.remaining_historical_files = Some(self.audit_historical_files);
                self.stage = if self.audit_historical_files == 0 {
                    Stage::Ready
                } else {
                    Stage::Migration
                };
            }
            Stage::Migration => {
                if self.remaining_historical_generations == Some(0)
                    && self.remaining_historical_files == Some(0)
                {
                    self.stage = Stage::Ready;
                } else if let Some(epoch) = self.epoch {
                    self.restart_audit(epoch);
                }
            }
            Stage::Ready => {}
        }
    }

    fn public_phase(&self) -> IndexReencryptionPhase {
        if self.pending_cleanup.is_some() {
            IndexReencryptionPhase::Cleanup
        } else {
            match self.stage {
                Stage::Audit => IndexReencryptionPhase::Audit,
                Stage::Migration => IndexReencryptionPhase::Migration,
                Stage::Ready => IndexReencryptionPhase::Ready,
            }
        }
    }

    fn progress(&self, phase: IndexReencryptionPhase) -> EncryptedIndexMaintenanceProgress {
        EncryptedIndexMaintenanceProgress {
            phase,
            scanned: false,
            migrated: false,
            source_historical_files: 0,
            replacement_files: 0,
            replacement_physical_bytes: 0,
            active_handle_replaced: false,
            remaining_historical_generations: self.remaining_historical_generations,
            remaining_historical_files: self.remaining_historical_files,
            retirement_ready: self.stage == Stage::Ready,
            cleanup_pending: self.pending_cleanup.is_some(),
            cleanup_quarantined: false,
            deferred_busy: 0,
            deferred_stale: 0,
            deferred_resource: 0,
        }
    }
}

fn operation_budget(config: IndexReencryptionConfig, candidates: usize) -> ResourceBudget {
    ResourceBudget::new(
        candidates,
        config.io_budget_bytes,
        Deadline::after(Duration::from_millis(config.timeout_millis)),
    )
}

fn defer_artifact_error(
    progress: EncryptedIndexMaintenanceProgress,
    error: cognivium_common::StableError,
) -> Result<EncryptedIndexMaintenanceProgress> {
    defer_engine_error(
        progress,
        super::super::encrypted_index_artifact_error(error),
    )
}

fn defer_engine_error(
    mut progress: EncryptedIndexMaintenanceProgress,
    error: Error,
) -> Result<EncryptedIndexMaintenanceProgress> {
    match &error {
        Error::DeadlineExceeded => progress.deferred_resource = 1,
        Error::Backpressure { code, .. }
            if matches!(
                code.as_str(),
                "BUDGET_EXCEEDED"
                    | "MEMORY_BUDGET_EXCEEDED"
                    | "ARTIFACT_MEMORY"
                    | "DEVICE_CAPACITY"
                    | "IO_ADMISSION_TIMEOUT"
            ) =>
        {
            progress.deferred_resource = 1;
        }
        Error::Backpressure { code, .. }
            if matches!(
                code.as_str(),
                "ARTIFACT_GENERATION_BUSY" | "ENCRYPTED_MAINTENANCE_BUSY"
            ) =>
        {
            progress.deferred_busy = 1;
        }
        Error::Backpressure { code, .. } if code == "ENCRYPTED_INDEX_REENCRYPT_STALE" => {
            progress.deferred_stale = 1;
        }
        _ => return Err(error),
    }
    Ok(progress)
}

fn stale_selection() -> Error {
    Error::Backpressure {
        code: "ENCRYPTED_INDEX_REENCRYPT_STALE".into(),
        message: "encrypted index generation changed during maintenance selection".into(),
    }
}

fn count_limit() -> Error {
    Error::Backpressure {
        code: "ENCRYPTED_INDEX_REENCRYPT_COUNT_LIMIT".into(),
        message: "encrypted index maintenance count exceeds its limit".into(),
    }
}
