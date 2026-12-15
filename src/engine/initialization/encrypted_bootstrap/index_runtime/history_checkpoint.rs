//! Short-lock Phase A capture for an online encrypted history checkpoint.

use std::{
    path::Path,
    sync::{
        Arc, MutexGuard, TryLockError,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use cognivium_common::{Deadline, SharedMemoryBudget, StableError};
use cognivium_envelope_crypto::KeyProvider;
use cognivium_page_codec::PageCodecRuntime;
use cognivium_recovery_pack_local::{
    EncryptedPackReadContext, EncryptedPackReadExpectation, EncryptedPackWriteContext,
    ReclaimReport, RecoveryPackCapacityCounters, RecoveryPackNamespaceCounters,
    RecoveryPackResources,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use cognivium_wal::{
    EncryptedReclaimReport, EncryptedWalRetentionPlanMode, EncryptedWalRetirement,
};

use super::super::EncryptedBootstrapRoot;
use super::*;
use crate::engine::EncryptedCheckpointInterruption;
use crate::engine::recovery::{RecoveryConfig, RecoveryProofMemory};
use crate::engine::recovery_pack::encrypted_anchor::{
    checkpoint::{
        EncryptedCheckpointCandidateResources, EncryptedCheckpointPhaseA,
        EncryptedCheckpointProofResources, EncryptedCheckpointStorageSnapshot,
        VerifiedEncryptedCheckpointCandidate, prove_candidate_until,
        publish_verified_candidate_until,
    },
    directory as encrypted_pack_directory,
    history::EncryptedCheckpointHistory,
};

const MAX_PREPARED_PUBLICATION_ATTEMPTS: usize = 3;
const MAX_RETIREMENT_ATTEMPTS: usize = 3;
const MAX_CHECKPOINT_LOCK_BACKOFF_MILLIS: u64 = 32;

#[derive(Clone, Copy)]
struct CheckpointControl<'a> {
    deadline: Deadline,
    cancel: &'a AtomicBool,
}

impl CheckpointControl<'_> {
    fn check(self) -> Result<()> {
        if self.cancel.load(Ordering::Acquire) {
            return Err(checkpoint_cancelled());
        }
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)
    }

    fn interruption(self) -> EncryptedCheckpointInterruption {
        if self.cancel.load(Ordering::Acquire) {
            EncryptedCheckpointInterruption::Cancelled
        } else if self.deadline.check().is_err() {
            EncryptedCheckpointInterruption::DeadlineExceeded
        } else {
            EncryptedCheckpointInterruption::None
        }
    }

    fn wait(self, backoff_millis: u64) -> Result<()> {
        self.check()?;
        let delay = Duration::from_millis(backoff_millis).min(self.deadline.remaining());
        if delay.is_zero() {
            return Err(Error::DeadlineExceeded);
        }
        std::thread::sleep(delay);
        self.check()
    }
}

fn checkpoint_cancelled() -> Error {
    Error::Backpressure {
        code: "ENCRYPTED_CHECKPOINT_CANCELLED".into(),
        message: "encrypted checkpoint was cancelled".into(),
    }
}

pub(in crate::engine) struct EncryptedCheckpointExecutionResources<'a> {
    pub database_dir: &'a Path,
    pub recovery: &'a RecoveryConfig,
    pub device_io: &'a DeviceIoGovernor,
    pub page_codecs: &'a PageCodecRuntime,
    pub proof_memory: &'a RecoveryProofMemory,
    pub envelope_memory: &'a SharedMemoryBudget,
    pub capacity_counters: &'a RecoveryPackCapacityCounters,
    pub namespace_counters: &'a RecoveryPackNamespaceCounters,
    #[cfg(feature = "fault-injection")]
    pub recovery_pack_reclaim_faults: &'a cognivium_recovery_pack_local::ReclaimFaultController,
    pub provider: &'a Arc<dyn KeyProvider>,
    pub root: &'a EncryptedBootstrapRoot,
}

pub(in crate::engine) struct EncryptedCheckpointExecutionResult {
    pub head: u64,
    pub retention_epoch: u64,
    pub mode: EncryptedWalRetentionPlanMode,
    pub candidate_physical_bytes: u64,
    pub interruption: EncryptedCheckpointInterruption,
    pub wal_retirement: EncryptedCheckpointRetirementReport,
    pub pack_retirement: EncryptedCheckpointRetirementReport,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) enum EncryptedCheckpointRetirementState {
    Complete,
    RetryablePending,
    OperatorRequired,
    SkippedPending,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) struct EncryptedCheckpointRetirementReport {
    pub state: EncryptedCheckpointRetirementState,
    pub deleted_files: u64,
    pub deleted_bytes: u64,
    pub pending_files: u64,
    pub directory_sync_pending: bool,
    pub verified_active_key_only: bool,
}

impl EncryptedCheckpointRetirementReport {
    const fn with_state(state: EncryptedCheckpointRetirementState) -> Self {
        Self {
            state,
            deleted_files: 0,
            deleted_bytes: 0,
            pending_files: 0,
            directory_sync_pending: false,
            verified_active_key_only: false,
        }
    }

    fn observe_wal(&mut self, report: EncryptedReclaimReport) {
        self.deleted_files = self
            .deleted_files
            .saturating_add(report.deleted_segments)
            .saturating_add(report.deleted_witnesses)
            .saturating_add(report.deleted_temporaries);
        self.deleted_bytes = self.deleted_bytes.saturating_add(report.deleted_bytes);
        self.pending_files = report.pending_files;
        self.directory_sync_pending = report.directory_sync_pending;
    }

    fn observe_pack(&mut self, report: ReclaimReport) {
        self.deleted_files = self.deleted_files.saturating_add(report.deleted_files);
        self.deleted_bytes = self.deleted_bytes.saturating_add(report.deleted_bytes);
        self.pending_files = report.pending_files;
        self.directory_sync_pending = report.directory_sync_pending;
    }

    const fn has_pending_work(&self) -> bool {
        self.pending_files > 0 || self.directory_sync_pending
    }

    #[cfg(test)]
    pub(in crate::engine) const fn is_complete(&self) -> bool {
        matches!(self.state, EncryptedCheckpointRetirementState::Complete)
    }

    #[cfg(test)]
    pub(in crate::engine) const fn is_operator_required(&self) -> bool {
        matches!(
            self.state,
            EncryptedCheckpointRetirementState::OperatorRequired
        )
    }

    #[cfg(test)]
    pub(in crate::engine) const fn is_skipped_pending(&self) -> bool {
        matches!(
            self.state,
            EncryptedCheckpointRetirementState::SkippedPending
        )
    }
}

pub(in crate::engine) struct EncryptedCheckpointPublication {
    retirement: EncryptedWalRetirement,
    candidate: VerifiedEncryptedCheckpointCandidate,
}

impl std::fmt::Debug for EncryptedCheckpointPublication {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedCheckpointPublication")
            .finish_non_exhaustive()
    }
}

impl EncryptedDatabaseRuntime {
    fn checkpoint_maintenance_guard<'a>(
        &'a self,
        control: CheckpointControl<'_>,
    ) -> Result<(MaintenanceGuard<'a>, bool)> {
        control.check()?;
        self.background_maintenance.reject_checkpoint_reentry()?;
        let mut backoff_millis = 1_u64;
        loop {
            control.check()?;
            match self.background_maintenance.try_write() {
                Ok(guard) => return Ok((guard, false)),
                Err(TryLockError::Poisoned(poisoned)) => {
                    return Ok((poisoned.into_inner(), true));
                }
                Err(TryLockError::WouldBlock) => {
                    control.wait(backoff_millis)?;
                    backoff_millis = backoff_millis
                        .saturating_mul(2)
                        .min(MAX_CHECKPOINT_LOCK_BACKOFF_MILLIS);
                }
            }
        }
    }

    fn checkpoint_lock<'a>(
        &'a self,
        control: CheckpointControl<'_>,
    ) -> Result<MutexGuard<'a, Inner>> {
        let mut backoff_millis = 1_u64;
        loop {
            control.check()?;
            match self.inner.try_lock() {
                Ok(guard) => return Ok(guard),
                Err(TryLockError::Poisoned(_)) => {
                    return Err(Error::RecoveryRequired {
                        code: "ENCRYPTED_DATABASE_RUNTIME_POISONED".into(),
                        message: "encrypted database runtime requires authenticated reopen".into(),
                    });
                }
                Err(TryLockError::WouldBlock) => {
                    control.wait(backoff_millis)?;
                    backoff_millis = backoff_millis
                        .saturating_mul(2)
                        .min(MAX_CHECKPOINT_LOCK_BACKOFF_MILLIS);
                }
            }
        }
    }

    /// Run private Phase A/B/C under the per-database maintenance lease. This
    /// remains internal until deadline, report and retirement are connected.
    pub(in crate::engine) fn execute_encrypted_checkpoint(
        &self,
        mode: EncryptedWalRetentionPlanMode,
        resources: EncryptedCheckpointExecutionResources<'_>,
    ) -> Result<Option<EncryptedCheckpointExecutionResult>> {
        let cancel = AtomicBool::new(false);
        self.execute_encrypted_checkpoint_until(mode, resources, Deadline::unbounded(), &cancel)
    }

    pub(in crate::engine) fn execute_encrypted_checkpoint_until(
        &self,
        mode: EncryptedWalRetentionPlanMode,
        resources: EncryptedCheckpointExecutionResources<'_>,
        deadline: Deadline,
        cancel: &AtomicBool,
    ) -> Result<Option<EncryptedCheckpointExecutionResult>> {
        self.execute_encrypted_checkpoint_using(
            mode,
            resources,
            CheckpointControl { deadline, cancel },
            || {},
            || {},
        )
    }

    #[cfg(test)]
    pub(in crate::engine) fn execute_encrypted_checkpoint_with_retirement_hook(
        &self,
        mode: EncryptedWalRetentionPlanMode,
        resources: EncryptedCheckpointExecutionResources<'_>,
        after_publication: impl FnOnce(),
    ) -> Result<Option<EncryptedCheckpointExecutionResult>> {
        let cancel = AtomicBool::new(false);
        self.execute_encrypted_checkpoint_using(
            mode,
            resources,
            CheckpointControl {
                deadline: Deadline::unbounded(),
                cancel: &cancel,
            },
            after_publication,
            || {},
        )
    }

    #[cfg(test)]
    pub(in crate::engine) fn execute_encrypted_checkpoint_with_control_hook(
        &self,
        mode: EncryptedWalRetentionPlanMode,
        resources: EncryptedCheckpointExecutionResources<'_>,
        deadline: Deadline,
        cancel: &AtomicBool,
        after_publication: impl FnOnce(),
    ) -> Result<Option<EncryptedCheckpointExecutionResult>> {
        self.execute_encrypted_checkpoint_using(
            mode,
            resources,
            CheckpointControl { deadline, cancel },
            after_publication,
            || {},
        )
    }

    #[cfg(test)]
    pub(in crate::engine) fn execute_encrypted_checkpoint_with_phase_d_hooks(
        &self,
        mode: EncryptedWalRetentionPlanMode,
        resources: EncryptedCheckpointExecutionResources<'_>,
        after_publication: impl FnOnce(),
        after_wal_retirement: impl FnOnce(),
    ) -> Result<Option<EncryptedCheckpointExecutionResult>> {
        let cancel = AtomicBool::new(false);
        self.execute_encrypted_checkpoint_using(
            mode,
            resources,
            CheckpointControl {
                deadline: Deadline::unbounded(),
                cancel: &cancel,
            },
            after_publication,
            after_wal_retirement,
        )
    }

    fn execute_encrypted_checkpoint_using(
        &self,
        mode: EncryptedWalRetentionPlanMode,
        resources: EncryptedCheckpointExecutionResources<'_>,
        control: CheckpointControl<'_>,
        after_publication: impl FnOnce(),
        after_wal_retirement: impl FnOnce(),
    ) -> Result<Option<EncryptedCheckpointExecutionResult>> {
        control.check()?;
        let (_maintenance, recovered_maintenance_poison) =
            self.checkpoint_maintenance_guard(control)?;
        {
            let inner = self.checkpoint_lock(control)?;
            let durable_head = require_checkpoint_ready(&inner)?;
            validate_execution_resources(&inner, &resources)?;
            self.encrypted_replication
                .require_checkpoint_ready(durable_head)?;
        }
        if recovered_maintenance_poison {
            self.background_maintenance.clear_poison();
        }
        let Some(phase) = self.capture_encrypted_checkpoint_phase_a_controlled(mode, control)?
        else {
            control.check()?;
            return Ok(None);
        };
        control.check()?;
        let allowed_key_ids = allowed_key_ids(resources.root)?;
        control.check()?;
        let expected = EncryptedPackReadExpectation {
            database_id: resources.root.database_id,
            security_domain: resources.root.security_domain,
            generation: phase.history().retention_epoch(),
            allowed_key_ids: &allowed_key_ids,
        };
        let read = EncryptedPackReadContext {
            provider: resources.provider.as_ref(),
            expected,
            memory: resources.envelope_memory,
        };
        let pack_resources = || {
            RecoveryPackResources::new(
                resources.device_io,
                IoContext::maintenance(),
                resources.page_codecs,
            )
            .with_capacity_counters(resources.capacity_counters)
            .with_namespace_counters(resources.namespace_counters)
            .with_deadline(control.deadline)
        };
        let candidate = publish_verified_candidate_until(
            phase.history(),
            EncryptedCheckpointCandidateResources::new(
                resources.database_dir,
                &resources.recovery.pack,
                pack_resources(),
                pack_resources(),
                read,
                EncryptedPackWriteContext {
                    provider: resources.provider.as_ref(),
                    active_key_id: &resources.root.active_key_id,
                    database_id: resources.root.database_id,
                    security_domain: resources.root.security_domain,
                    generation: phase.history().retention_epoch(),
                    memory: resources.envelope_memory,
                },
            ),
            control.deadline,
            &mut || control.check(),
        )
        .map_err(normalize_checkpoint_deadline)?;
        control.check()?;
        let candidate_physical_bytes = candidate.descriptor.physical_bytes;
        let head = phase.head();
        let retention_epoch = phase.history().retention_epoch();
        let candidate = prove_candidate_until(
            phase.history(),
            candidate,
            resources.database_dir,
            phase.storage(),
            EncryptedCheckpointProofResources {
                recovery: resources.recovery,
                page_codecs: resources.page_codecs.clone(),
                proof_memory: resources.proof_memory.clone(),
                pack: pack_resources(),
                read,
            },
            &mut || control.check(),
        )
        .map_err(normalize_checkpoint_deadline)?;
        control.check()?;
        let publication =
            self.publish_verified_encrypted_checkpoint_controlled(phase, candidate, control)?;
        after_publication();
        let (wal_retirement, pack_retirement, interruption) = self
            .retire_published_encrypted_checkpoint(
                publication,
                &resources,
                read,
                pack_resources(),
                control,
                after_wal_retirement,
            );
        Ok(Some(EncryptedCheckpointExecutionResult {
            head,
            retention_epoch,
            mode,
            candidate_physical_bytes,
            interruption,
            wal_retirement,
            pack_retirement,
        }))
    }

    /// Freeze a non-empty current segment with keys prepared outside the
    /// transaction mutex, then capture the WAL plan and Storage H snapshot
    /// without releasing that mutex between them.
    pub(in crate::engine) fn capture_encrypted_checkpoint_phase_a(
        &self,
        mode: EncryptedWalRetentionPlanMode,
    ) -> Result<Option<EncryptedCheckpointPhaseA>> {
        let cancel = AtomicBool::new(false);
        self.capture_encrypted_checkpoint_phase_a_controlled(
            mode,
            CheckpointControl {
                deadline: Deadline::unbounded(),
                cancel: &cancel,
            },
        )
    }

    fn capture_encrypted_checkpoint_phase_a_controlled(
        &self,
        mode: EncryptedWalRetentionPlanMode,
        control: CheckpointControl<'_>,
    ) -> Result<Option<EncryptedCheckpointPhaseA>> {
        self.capture_encrypted_checkpoint_phase_a_using(mode, control, || {})
    }

    #[cfg(test)]
    pub(in crate::engine) fn capture_encrypted_checkpoint_phase_a_with_hook(
        &self,
        mode: EncryptedWalRetentionPlanMode,
        after_plan: impl FnOnce(),
    ) -> Result<Option<EncryptedCheckpointPhaseA>> {
        let cancel = AtomicBool::new(false);
        self.capture_encrypted_checkpoint_phase_a_using(
            mode,
            CheckpointControl {
                deadline: Deadline::unbounded(),
                cancel: &cancel,
            },
            after_plan,
        )
    }

    fn capture_encrypted_checkpoint_phase_a_using(
        &self,
        mode: EncryptedWalRetentionPlanMode,
        control: CheckpointControl<'_>,
        after_plan: impl FnOnce(),
    ) -> Result<Option<EncryptedCheckpointPhaseA>> {
        let mut after_plan = Some(after_plan);
        let request = {
            let mut inner = self.checkpoint_lock(control)?;
            let durable_head = require_checkpoint_ready(&inner)?;
            self.encrypted_replication
                .require_checkpoint_ready(durable_head)?;
            if inner.replayed.wal.head() == 0 {
                return Ok(None);
            }
            let captured = inner
                .replayed
                .wal
                .access()?
                .capture_prepared_freeze()
                .map_err(crate::wal::map_error)?;
            match captured {
                Some(request) => request,
                None => {
                    control.check()?;
                    return capture_locked(
                        &mut inner,
                        mode,
                        control,
                        after_plan.take().expect("Phase A hook is single-use"),
                    )
                    .map(Some);
                }
            }
        };

        // Root/manifest authentication, namespace admission and all four KMS
        // generate calls and final parent decrypts occur without a live runtime
        // borrow. The guarded publisher rechecks exact original ciphertext.
        control.check()?;
        let prepared = request
            .prepare_until(control.deadline)
            .and_then(|prepared| prepared.authenticate_parent_until(control.deadline))
            .map_err(map_checkpoint_stable_error)?;
        control.check()?;

        let mut inner = self.checkpoint_lock(control)?;
        let durable_head = require_checkpoint_ready(&inner)?;
        self.encrypted_replication
            .require_checkpoint_ready(durable_head)?;
        control.check()?;
        let publication = inner
            .replayed
            .wal
            .access()?
            .publish_authenticated_freeze_until(prepared, control.deadline);
        if let Err(error) = publication {
            if inner.replayed.wal.is_fenced() {
                inner.coordinator.fence_after_maintenance_failure();
            }
            return Err(map_checkpoint_c3_error(
                error,
                inner.replayed.wal.is_fenced(),
            ));
        }
        control.check()?;
        capture_locked(
            &mut inner,
            mode,
            control,
            after_plan.take().expect("Phase A hook is single-use"),
        )
        .map(Some)
    }

    /// Consume one fully proved ciphertext candidate through the bounded
    /// prepared-key Phase C protocol. KMS and namespace work never holds the
    /// transaction mutex; only a successful WAL anchor consumes the proof.
    pub(in crate::engine) fn publish_verified_encrypted_checkpoint(
        &self,
        phase: EncryptedCheckpointPhaseA,
        candidate: VerifiedEncryptedCheckpointCandidate,
    ) -> Result<EncryptedCheckpointPublication> {
        let cancel = AtomicBool::new(false);
        self.publish_verified_encrypted_checkpoint_controlled(
            phase,
            candidate,
            CheckpointControl {
                deadline: Deadline::unbounded(),
                cancel: &cancel,
            },
        )
    }

    fn publish_verified_encrypted_checkpoint_controlled(
        &self,
        mut phase: EncryptedCheckpointPhaseA,
        candidate: VerifiedEncryptedCheckpointCandidate,
        control: CheckpointControl<'_>,
    ) -> Result<EncryptedCheckpointPublication> {
        control.check()?;
        phase.validate_candidate(&candidate)?;
        let admission = phase
            .take_pack_admission()
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: "Root checkpoint lost its prepaid pack owner".into(),
            })?;
        let candidate = candidate.retain(admission)?;
        let plan = phase.history().plan();
        let anchor = candidate.anchor();
        let version = candidate.owner()?;

        for attempt in 0..MAX_PREPARED_PUBLICATION_ATTEMPTS {
            control.check()?;
            let request = {
                let inner = self.checkpoint_lock(control)?;
                require_checkpoint_ready(&inner)?;
                inner
                    .replayed
                    .wal
                    .access()?
                    .capture_retention_publication(plan, anchor)
                    .map_err(crate::wal::map_error)?
            };
            let prepared = match request.prepare_until(control.deadline) {
                Ok(prepared) => prepared,
                Err(error)
                    if error.retryable && attempt + 1 < MAX_PREPARED_PUBLICATION_ATTEMPTS =>
                {
                    control.check()?;
                    continue;
                }
                Err(error) => return Err(map_checkpoint_stable_error(error)),
            };
            control.check()?;

            let mut inner = self.checkpoint_lock(control)?;
            require_checkpoint_ready(&inner)?;
            control.check()?;
            let replayed = &mut inner.replayed;
            let mut pack_owner = replayed.pack_owners.prepare_install(
                version,
                anchor,
                candidate.retention_epoch(),
            )?;
            let published = replayed
                .wal
                .access()?
                .publish_prepared_retention_with_retirement_until(
                    plan,
                    anchor,
                    prepared,
                    control.deadline,
                );
            if published.is_ok() {
                // No allocation or provider call after durable WAL selection.
                *pack_owner = Some(version.clone());
            }
            drop(pack_owner);
            match published {
                Ok(retirement) => {
                    let matches = {
                        let wal = inner.replayed.wal.access()?;
                        wal.retention_anchor() == Some(anchor)
                            && wal.retention_anchor_epoch()
                                == Some(phase.history().retention_epoch())
                    };
                    if !matches {
                        inner.coordinator.fence_after_maintenance_failure();
                        return Err(Error::Corruption {
                            offset: 0,
                            reason: "encrypted checkpoint publication installed a different anchor"
                                .into(),
                        });
                    }
                    return Ok(EncryptedCheckpointPublication {
                        retirement,
                        candidate,
                    });
                }
                Err(error) => {
                    let fenced = inner.replayed.wal.is_fenced();
                    if fenced {
                        inner.coordinator.fence_after_maintenance_failure();
                    }
                    if !fenced && error.retryable && attempt + 1 < MAX_PREPARED_PUBLICATION_ATTEMPTS
                    {
                        control.check()?;
                        continue;
                    }
                    return Err(map_checkpoint_c3_error(error, fenced));
                }
            }
        }
        unreachable!("bounded encrypted checkpoint publication loop returns")
    }

    /// Phase D runs under the outer maintenance lease but never under the
    /// transaction mutex. Once Phase C has installed the durable anchor, all
    /// retirement failures are represented as bounded operational state.
    fn retire_published_encrypted_checkpoint(
        &self,
        publication: EncryptedCheckpointPublication,
        resources: &EncryptedCheckpointExecutionResources<'_>,
        read: EncryptedPackReadContext<'_>,
        pack_resources: RecoveryPackResources<'_>,
        control: CheckpointControl<'_>,
        after_wal_retirement: impl FnOnce(),
    ) -> (
        EncryptedCheckpointRetirementReport,
        EncryptedCheckpointRetirementReport,
        EncryptedCheckpointInterruption,
    ) {
        if let Some(interrupted) = interrupted_retirement(control) {
            return interrupted;
        }
        if let Err(error) =
            self.validate_encrypted_retirement_binding(&publication.candidate, control)
        {
            if let Some(interrupted) = interrupted_retirement(control) {
                return interrupted;
            }
            return (
                EncryptedCheckpointRetirementReport::with_state(engine_error_state(&error)),
                skipped_retirement_report(),
                control.interruption(),
            );
        }

        let (wal, wal_authenticated) = retire_wal(&publication.retirement, control);
        after_wal_retirement();
        let pack = if wal_authenticated
            && control.interruption() == EncryptedCheckpointInterruption::None
        {
            retire_recovery_packs(
                &publication.candidate,
                resources,
                read,
                pack_resources,
                control,
            )
        } else {
            skipped_retirement_report()
        };
        (wal, pack, control.interruption())
    }

    fn validate_encrypted_retirement_binding(
        &self,
        candidate: &VerifiedEncryptedCheckpointCandidate,
        control: CheckpointControl<'_>,
    ) -> Result<()> {
        let inner = self.checkpoint_lock(control)?;
        let current_head = require_checkpoint_ready(&inner)?;
        let matches = {
            let wal = inner.replayed.wal.access()?;
            current_head >= candidate.head()
                && wal.retention_anchor() == Some(candidate.anchor())
                && wal.retention_anchor_epoch() == Some(candidate.retention_epoch())
        };
        if !matches {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted checkpoint retirement binding changed after publication".into(),
            });
        }
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::engine) fn encrypted_checkpoint_anchor_for_test(
        &self,
    ) -> Result<(Option<cognivium_wal::WalRetentionAnchor>, Option<u64>)> {
        let inner = self.lock()?;
        let wal = inner.replayed.wal.access()?;
        Ok((
            wal.retention_anchor().cloned(),
            wal.retention_anchor_epoch(),
        ))
    }

    #[cfg(all(test, feature = "fault-injection"))]
    pub(in crate::engine) fn encrypted_checkpoint_fault_controller_for_test(
        &self,
    ) -> Result<cognivium_wal::FaultController> {
        let inner = self.lock()?;
        Ok(inner.replayed.wal.access()?.fault_controller())
    }
}

fn skipped_retirement_report() -> EncryptedCheckpointRetirementReport {
    EncryptedCheckpointRetirementReport::with_state(
        EncryptedCheckpointRetirementState::SkippedPending,
    )
}

fn interrupted_retirement(
    control: CheckpointControl<'_>,
) -> Option<(
    EncryptedCheckpointRetirementReport,
    EncryptedCheckpointRetirementReport,
    EncryptedCheckpointInterruption,
)> {
    let interruption = control.interruption();
    (interruption != EncryptedCheckpointInterruption::None).then(|| {
        (
            skipped_retirement_report(),
            skipped_retirement_report(),
            interruption,
        )
    })
}

fn retire_wal(
    retirement: &EncryptedWalRetirement,
    control: CheckpointControl<'_>,
) -> (EncryptedCheckpointRetirementReport, bool) {
    let mut aggregate = EncryptedCheckpointRetirementReport::with_state(
        EncryptedCheckpointRetirementState::SkippedPending,
    );
    let mut authenticated = false;
    for _ in 0..MAX_RETIREMENT_ATTEMPTS {
        if control.interruption() != EncryptedCheckpointInterruption::None {
            break;
        }
        aggregate.state = EncryptedCheckpointRetirementState::RetryablePending;
        match retirement.reclaim_until(control.deadline) {
            Ok(report) => {
                authenticated = true;
                aggregate.verified_active_key_only = true;
                aggregate.observe_wal(report);
                if !aggregate.has_pending_work() {
                    aggregate.state = EncryptedCheckpointRetirementState::Complete;
                    break;
                }
                aggregate.state = EncryptedCheckpointRetirementState::RetryablePending;
            }
            Err(error) => {
                // A later authentication/binding failure supersedes an older
                // successful scan. Pack cleanup is allowed only when the most
                // recent WAL attempt returned authenticated owner state.
                authenticated = false;
                aggregate.verified_active_key_only = false;
                aggregate.state = stable_error_state(&error);
                if aggregate.state != EncryptedCheckpointRetirementState::RetryablePending {
                    break;
                }
            }
        }
        if control.interruption() != EncryptedCheckpointInterruption::None {
            break;
        }
    }
    (aggregate, authenticated)
}

fn retire_recovery_packs(
    candidate: &VerifiedEncryptedCheckpointCandidate,
    resources: &EncryptedCheckpointExecutionResources<'_>,
    read: EncryptedPackReadContext<'_>,
    pack_resources: RecoveryPackResources<'_>,
    control: CheckpointControl<'_>,
) -> EncryptedCheckpointRetirementReport {
    let mut aggregate = EncryptedCheckpointRetirementReport::with_state(
        EncryptedCheckpointRetirementState::SkippedPending,
    );
    let directory = encrypted_pack_directory(resources.database_dir);
    for _ in 0..MAX_RETIREMENT_ATTEMPTS {
        if control.interruption() != EncryptedCheckpointInterruption::None {
            break;
        }
        aggregate.state = EncryptedCheckpointRetirementState::RetryablePending;
        let inspection = match cognivium_recovery_pack_local::verify_encrypted_with_resources(
            &directory,
            candidate.descriptor(),
            &resources.recovery.pack,
            pack_resources,
            read,
        ) {
            Ok(inspection) if inspection.descriptor == candidate.descriptor().logical => {
                aggregate.verified_active_key_only = true;
                inspection
            }
            Ok(_) => {
                aggregate.verified_active_key_only = false;
                aggregate.state = EncryptedCheckpointRetirementState::OperatorRequired;
                break;
            }
            Err(error) => {
                aggregate.verified_active_key_only = false;
                aggregate.state = stable_error_state(&error);
                if aggregate.state != EncryptedCheckpointRetirementState::RetryablePending {
                    break;
                }
                continue;
            }
        };
        debug_assert_eq!(inspection.descriptor, candidate.descriptor().logical);

        #[cfg(feature = "fault-injection")]
        let reconciliation =
            cognivium_recovery_pack_local::reconcile_encrypted_with_faults_and_counters_until(
                &directory,
                Some(candidate.descriptor().file_name.as_str()),
                &resources.recovery.pack,
                resources.device_io,
                IoContext::maintenance(),
                resources.namespace_counters,
                cognivium_recovery_pack_local::EncryptedReclaimFaultControl::new(
                    control.deadline,
                    resources.recovery_pack_reclaim_faults.clone(),
                ),
            );
        #[cfg(not(feature = "fault-injection"))]
        let reconciliation =
            cognivium_recovery_pack_local::reconcile_encrypted_with_governor_and_counters_until(
                &directory,
                Some(candidate.descriptor().file_name.as_str()),
                &resources.recovery.pack,
                resources.device_io,
                IoContext::maintenance(),
                resources.namespace_counters,
                control.deadline,
            );

        match reconciliation {
            Ok(report) => {
                aggregate.observe_pack(report);
                if !aggregate.has_pending_work() {
                    aggregate.state = EncryptedCheckpointRetirementState::Complete;
                    break;
                }
                aggregate.state = EncryptedCheckpointRetirementState::RetryablePending;
            }
            Err(error) => {
                aggregate.state = stable_error_state(&error);
                if aggregate.state != EncryptedCheckpointRetirementState::RetryablePending {
                    break;
                }
            }
        }
        if control.interruption() != EncryptedCheckpointInterruption::None {
            break;
        }
    }
    aggregate
}

fn stable_error_state(error: &StableError) -> EncryptedCheckpointRetirementState {
    if error.retryable || error.code == "DEVICE_CAPACITY" {
        EncryptedCheckpointRetirementState::RetryablePending
    } else {
        EncryptedCheckpointRetirementState::OperatorRequired
    }
}

fn engine_error_state(error: &Error) -> EncryptedCheckpointRetirementState {
    if matches!(
        error,
        Error::Io(_) | Error::Backpressure { .. } | Error::DeadlineExceeded
    ) {
        EncryptedCheckpointRetirementState::RetryablePending
    } else {
        EncryptedCheckpointRetirementState::OperatorRequired
    }
}

fn stable_deadline(error: &StableError) -> bool {
    matches!(
        error.code.as_str(),
        "IO_ADMISSION_TIMEOUT" | "DEADLINE_EXCEEDED"
    )
}

fn map_checkpoint_stable_error(error: StableError) -> Error {
    if stable_deadline(&error) {
        Error::DeadlineExceeded
    } else {
        crate::wal::map_error(error)
    }
}

fn map_checkpoint_c3_error(error: StableError, fenced: bool) -> Error {
    if fenced && stable_deadline(&error) {
        Error::RecoveryRequired {
            code: "RECOVERY_REQUIRED".into(),
            message: "encrypted WAL checkpoint publication requires authenticated reopen".into(),
        }
    } else {
        map_checkpoint_stable_error(error)
    }
}

fn normalize_checkpoint_deadline(error: Error) -> Error {
    match error {
        Error::Backpressure { ref code, .. }
            if matches!(code.as_str(), "IO_ADMISSION_TIMEOUT" | "DEADLINE_EXCEEDED") =>
        {
            Error::DeadlineExceeded
        }
        error => error,
    }
}

fn validate_execution_resources(
    inner: &Inner,
    resources: &EncryptedCheckpointExecutionResources<'_>,
) -> Result<()> {
    let replayed = &inner.replayed;
    let expected_root = &replayed.backup_root;
    let recovery_matches = resources.recovery.proof_budget_bytes
        == replayed.config.recovery.proof_budget_bytes
        && resources.recovery.pack == replayed.config.recovery.pack;
    if resources.database_dir != replayed.database_dir
        || !recovery_matches
        || !resources.device_io.shares_domain(&replayed.backup_governor)
        || !Arc::ptr_eq(resources.provider, &replayed.backup_provider)
        || resources.root.database_id != expected_root.database_id
        || resources.root.security_domain != expected_root.security_domain
        || resources.root.active_key_id != expected_root.active_key_id
        || resources.root.historical_key_ids != expected_root.historical_key_ids
    {
        return Err(Error::InvalidInput(
            "encrypted checkpoint execution resources differ from live owner".into(),
        ));
    }
    Ok(())
}

fn allowed_key_ids(root: &EncryptedBootstrapRoot) -> Result<Vec<&str>> {
    let count = root
        .historical_key_ids
        .len()
        .checked_add(1)
        .ok_or_else(checkpoint_allocation_failed)?;
    let mut keys = Vec::new();
    keys.try_reserve_exact(count)
        .map_err(|_| checkpoint_allocation_failed())?;
    keys.push(root.active_key_id.as_str());
    keys.extend(root.historical_key_ids.iter().map(String::as_str));
    Ok(keys)
}

fn checkpoint_allocation_failed() -> Error {
    Error::Backpressure {
        code: "MEMORY_ALLOCATION_FAILED".into(),
        message: "encrypted checkpoint bounded allocation failed".into(),
    }
}

fn require_checkpoint_ready(inner: &Inner) -> Result<u64> {
    require_commit_owners(inner)?;
    common_ready_head_locked(inner)
}

fn capture_locked(
    inner: &mut Inner,
    mode: EncryptedWalRetentionPlanMode,
    control: CheckpointControl<'_>,
    after_plan: impl FnOnce(),
) -> Result<EncryptedCheckpointPhaseA> {
    control.check()?;
    let head = require_checkpoint_ready(inner)?;
    if head == 0 {
        return Err(Error::Corruption {
            offset: 0,
            reason: "empty encrypted checkpoint entered Phase A capture".into(),
        });
    }
    let predecessor_anchor = inner.replayed.wal.access()?.retention_anchor().cloned();
    let predecessor_epoch = inner.replayed.wal.access()?.retention_anchor_epoch();
    let predecessor_owner = inner
        .replayed
        .pack_owners
        .current(predecessor_anchor.as_ref(), predecessor_epoch)?;
    let pack_admission = inner.replayed.pack_owners.admit()?;
    let plan = inner
        .replayed
        .wal
        .access()?
        .prepare_retention_plan_at_sealed_head(mode)
        .map_err(crate::wal::map_error)?;
    if plan.frozen_head() != head {
        return Err(Error::Corruption {
            offset: 0,
            reason: "encrypted checkpoint plan differs from transaction head".into(),
        });
    }
    after_plan();
    control.check()?;
    let storage = EncryptedCheckpointStorageSnapshot::capture(&inner.replayed.storage, head)?;
    let history = EncryptedCheckpointHistory::new(plan, predecessor_anchor, predecessor_epoch)?
        .with_owner(predecessor_owner)?;
    let phase =
        EncryptedCheckpointPhaseA::new(history, storage)?.with_pack_admission(pack_admission);
    control.check()?;
    Ok(phase)
}

#[cfg(test)]
mod control_tests {
    use super::*;

    #[test]
    fn expired_post_publication_control_skips_both_retirement_owners() {
        let cancel = AtomicBool::new(false);
        let (wal, pack, interruption) = interrupted_retirement(CheckpointControl {
            deadline: Deadline::after(Duration::ZERO),
            cancel: &cancel,
        })
        .unwrap();
        assert!(wal.is_skipped_pending());
        assert!(pack.is_skipped_pending());
        assert_eq!(
            interruption,
            EncryptedCheckpointInterruption::DeadlineExceeded
        );
    }
}
