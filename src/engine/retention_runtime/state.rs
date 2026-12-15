use std::sync::{Arc, RwLock};

use cognivium_common::{Deadline, MemoryReservation};
use cognivium_index_api::ArtifactStore;
use cognivium_retention_api::delta::{PreparedRetentionDeltaBatch, RetentionMutableProvider};
use cognivium_retention_catalog::{RetentionCatalog, RetentionGenerationRecord};
use cognivium_retention_control_api::RetentionReadRuntimePhase;
use cognivium_retention_runtime::RetentionFactoryRegistry;
use cognivium_types::{CommitSeq, Generation};
use serde::Serialize;

use crate::engine::authority::AuthorityRepository;
use crate::engine::retention_projection::delta::projection_scratch_bytes;
use crate::model::{DurableRecord, IntegrationOperation};
use crate::{Error, Result};

use super::config::RetentionRuntimeConfig;
use super::open::{OpenedRetentionCandidate, open_active_candidate, runtime_error};
use super::{RetentionOperationPermit, admission::RetentionOperationAdmission};

mod commit;
mod encrypted;
mod refresh;
pub(in crate::engine) use commit::RetentionCommitAdmission;
pub(in crate::engine) use commit::{
    CertifiedRetentionCommit, DurableRetentionCommit, DurableRetentionSwitch,
    OwnedRetentionCommitAdmission, OwnedRetentionSwitchAdmission, RetentionSwitchTicket,
    RetiredRetentionSwitch,
};

const ABORTED_OPEN_CODE: &str = "RETENTION_RUNTIME_OPEN_ABORTED";

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RetentionRuntimePhase {
    Unavailable,
    Opening,
    Active,
    Fenced,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RetentionRuntimeSnapshot {
    pub phase: RetentionRuntimePhase,
    pub generation: Option<u64>,
    pub durable_head: Option<u64>,
    pub opening_attempt: Option<u64>,
    pub last_error_code: Option<String>,
    pub verified_pages: u64,
    pub verified_bytes: u64,
    pub catch_up_examined_commits: u64,
    pub catch_up_applied_commits: u64,
    pub catch_up_applied_mutations: u64,
}

#[derive(Debug)]
struct InstalledRetention {
    catalog_record: RetentionGenerationRecord,
    durable_head: CommitSeq,
    provider: Arc<dyn RetentionMutableProvider>,
    verified_pages: u64,
    verified_bytes: u64,
    examined_commits: u64,
    applied_commits: u64,
    applied_mutations: u64,
    _catalog_memory: MemoryReservation,
}

impl InstalledRetention {
    fn from_candidate(candidate: OpenedRetentionCandidate) -> Self {
        Self {
            catalog_record: candidate.catalog_record,
            durable_head: candidate.durable_head,
            provider: candidate.provider,
            verified_pages: candidate.verification.checked_pages,
            verified_bytes: candidate.verification.checked_bytes,
            examined_commits: candidate.catch_up.examined_commits,
            applied_commits: candidate.catch_up.applied_commits,
            applied_mutations: candidate.catch_up.applied_mutations,
            _catalog_memory: candidate.catalog_memory,
        }
    }
}

/// Destruction belongs to the caller outside the database commit guard.
#[must_use = "retain the replaced runtime until the database commit guard is released"]
pub(in crate::engine) struct RetiredRetentionHandle {
    _installed: Option<InstalledRetention>,
}

#[derive(Debug)]
struct OpeningRetention {
    attempt: u64,
    generation: Generation,
}

#[derive(Debug, Default)]
struct RuntimeState {
    next_attempt: u64,
    next_commit: u64,
    commit: Option<commit::CommitSlot>,
    installed: Option<InstalledRetention>,
    opening: Option<OpeningRetention>,
    fenced_code: Option<String>,
    last_error_code: Option<String>,
    abandoned_open: bool,
}

/// No heap strings/config copies and no implicit verification or catch-up.
#[derive(Debug, Clone, Copy)]
pub(in crate::engine) struct RetentionRuntimeReadStatus {
    pub(in crate::engine) phase: RetentionReadRuntimePhase,
    pub(in crate::engine) generation: Option<u64>,
    pub(in crate::engine) durable_head: Option<u64>,
    pub(in crate::engine) has_error: bool,
}

/// Process-local Retention runtime with generation-safe, out-of-lock opening.
/// An in-flight replacement never removes the previous verified handle.
#[derive(Debug)]
pub(in crate::engine) struct ActiveRetentionRuntime {
    config: RetentionRuntimeConfig,
    registry: RetentionFactoryRegistry,
    operation_admission: RetentionOperationAdmission,
    state: RwLock<RuntimeState>,
    // The optional Arc allocation ends before its original-parent sponsor.
    _shared_memory: Option<MemoryReservation>,
}

/// Drop precedes the expensive-operation permit release. No heap allocation
/// or panic while cleaning an unwound attempt; old installed handles survive.
struct OpeningAttempt<'a> {
    runtime: &'a ActiveRetentionRuntime,
    attempt: u64,
}

impl Drop for OpeningAttempt<'_> {
    fn drop(&mut self) {
        let mut state = self
            .runtime
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.opening.as_ref().map(|value| value.attempt) == Some(self.attempt) {
            state.opening = None;
            state.abandoned_open = true;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) enum RetentionCommitSync {
    Inactive,
    Applied,
    ReopenRequired,
}

impl ActiveRetentionRuntime {
    /// All future online build/open/scrub orchestrators share this admission.
    /// Algorithm kernels stay independent of database lifecycle scheduling.
    pub(in crate::engine) fn try_admit_operation(&self) -> Result<RetentionOperationPermit<'_>> {
        self.operation_admission.try_acquire()
    }

    pub(in crate::engine) fn factory_registry(&self) -> &RetentionFactoryRegistry {
        &self.registry
    }

    pub(in crate::engine) fn new(
        config: RetentionRuntimeConfig,
        registry: RetentionFactoryRegistry,
    ) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            registry,
            operation_admission: RetentionOperationAdmission::default(),
            state: RwLock::new(RuntimeState::default()),
            _shared_memory: None,
        })
    }

    pub(in crate::engine) fn into_shared(mut self) -> Result<Arc<Self>> {
        self._shared_memory = Some(
            self.registry
                .memory()
                .reserve(size_of::<Self>() + 128)
                .map_err(runtime_error)?,
        );
        Ok(Arc::new(self))
    }

    /// Borrowed local metadata only; source identity is certified by Root.
    pub(in crate::engine) fn require_installed_current(
        &self,
        catalog: &RetentionCatalog,
        head: CommitSeq,
    ) -> Result<()> {
        let state = self.read()?;
        let installed = state
            .installed
            .as_ref()
            .ok_or_else(|| Error::RecoveryRequired {
                code: "RETENTION_RUNTIME_UNAVAILABLE".into(),
                message: "no original Active Retention owner is installed".into(),
            })?;
        if state.fenced_code.is_some()
            || state.opening.is_some()
            || installed.durable_head != head
            || installed.provider.watermark().delta_seq != head
            || !catalog
                .matches_active(&installed.catalog_record)
                .map_err(runtime_error)?
        {
            return Err(Error::RecoveryRequired {
                code: "RETENTION_RUNTIME_SEQUENCE".into(),
                message: "original Active Retention owner differs from Catalog or authority head"
                    .into(),
            });
        }
        Ok(())
    }

    pub(in crate::engine) fn restore_active(
        &self,
        catalog: &RetentionCatalog,
        durable_head: CommitSeq,
        artifact_store: &dyn ArtifactStore,
        repository: &dyn AuthorityRepository,
    ) -> Result<Option<Arc<dyn RetentionMutableProvider>>> {
        let record = catalog.active().map_err(runtime_error)?;
        self.restore_active_snapshot(record, durable_head, artifact_store, repository, || {
            Ok((catalog.active().map_err(runtime_error)?, durable_head))
        })
    }

    pub(in crate::engine) fn restore_active_snapshot<F>(
        &self,
        record: Option<RetentionGenerationRecord>,
        durable_head: CommitSeq,
        artifact_store: &dyn ArtifactStore,
        repository: &dyn AuthorityRepository,
        revalidate: F,
    ) -> Result<Option<Arc<dyn RetentionMutableProvider>>>
    where
        F: FnOnce() -> Result<(Option<RetentionGenerationRecord>, CommitSeq)>,
    {
        self.restore_active_with(
            record.as_ref(),
            durable_head,
            |record, head| {
                open_active_candidate(
                    record,
                    head,
                    artifact_store,
                    repository,
                    &self.registry,
                    self.config,
                )
            },
            |candidate| {
                let (current, current_head) = revalidate()?;
                Ok(current.as_ref() == Some(&candidate.catalog_record)
                    && current_head == candidate.durable_head)
            },
        )
    }

    fn restore_active_with<O, F>(
        &self,
        record: Option<&RetentionGenerationRecord>,
        durable_head: CommitSeq,
        open: O,
        revalidate: F,
    ) -> Result<Option<Arc<dyn RetentionMutableProvider>>>
    where
        O: FnOnce(
            &RetentionGenerationRecord,
            CommitSeq,
        ) -> Result<super::open::OpenedRetentionCandidate>,
        F: FnOnce(&super::open::OpenedRetentionCandidate) -> Result<bool>,
    {
        let Some(record) = record else {
            let mut state = self.write()?;
            if state.commit.is_some() {
                return Err(commit::commit_busy());
            }
            state.installed = None;
            state.opening = None;
            state.last_error_code = None;
            state.abandoned_open = false;
            return Ok(None);
        };
        if let Some(provider) = self.current_if_exact(record, durable_head)? {
            return Ok(Some(provider));
        }
        let _permit = self.try_admit_operation()?;
        // Another opener may have installed after the first cheap observation.
        if let Some(provider) = self.current_if_exact(record, durable_head)? {
            return Ok(Some(provider));
        }
        let attempt = self.begin_open(record.descriptor.generation)?;
        let _opening = OpeningAttempt {
            runtime: self,
            attempt,
        };
        let result = (|| {
            let candidate = open(record, durable_head)?;
            if !revalidate(&candidate)? {
                return Err(Error::Conflict(
                    "retention catalog changed while the runtime generation was opening".into(),
                ));
            }
            self.install(attempt, candidate).map(Some)
        })();
        if let Err(error) = &result {
            self.finish_failure(attempt, error)?;
        }
        result
    }

    pub(in crate::engine) fn synchronize_commit(
        &self,
        record: &DurableRecord,
        active: Option<&RetentionGenerationRecord>,
        repository: &dyn AuthorityRepository,
    ) -> Result<RetentionCommitSync> {
        let commit_seq = CommitSeq(record.commit_seq());
        {
            let state = self.read()?;
            if let Some(code) = &state.fenced_code {
                return Err(Error::RecoveryRequired {
                    code: code.clone(),
                    message: "retention runtime is fenced after a durable synchronization failure"
                        .into(),
                });
            }
            let Some(active) = active else {
                return Ok(RetentionCommitSync::Inactive);
            };
            let Some(installed) = state.installed.as_ref() else {
                return Ok(if is_generation_switch(record) {
                    RetentionCommitSync::ReopenRequired
                } else {
                    RetentionCommitSync::Inactive
                });
            };
            if installed.catalog_record != *active {
                return Ok(RetentionCommitSync::ReopenRequired);
            }
            let expected_previous = commit_seq
                .0
                .checked_sub(1)
                .ok_or_else(|| Error::Conflict("retention commit sequence underflow".into()))?;
            if installed.durable_head != CommitSeq(expected_previous)
                || installed.provider.watermark().delta_seq != CommitSeq(expected_previous)
            {
                return Err(Error::RecoveryRequired {
                    code: "RETENTION_RUNTIME_SEQUENCE".into(),
                    message: "retention runtime is not at the previous durable commit".into(),
                });
            }
        }
        self.finish_prepared_commit(
            record,
            active.expect("checked active retention"),
            repository,
        )
    }

    pub(in crate::engine) fn fence(&self, error: &Error) -> Result<()> {
        let mut state = self.write()?;
        let pending = state.commit.take();
        state.opening = None;
        state.fenced_code = Some(error_code(error));
        state.last_error_code = None;
        drop(state);
        drop(pending);
        Ok(())
    }

    /// Caller owns the database commit guard and has certified the exact
    /// published switch record. No recursive open/admission or base I/O.
    pub(in crate::engine) fn install_switched(
        &self,
        certified: super::candidate::CertifiedRetentionSwitch,
        previous: Option<Generation>,
    ) -> Result<RetiredRetentionHandle> {
        let candidate = certified.candidate;
        candidate
            .catalog_record
            .validate_for_open(
                cognivium_retention_catalog::RetentionOpenState::Active,
                candidate.durable_head,
            )
            .map_err(runtime_error)?;
        let mut state = self.write()?;
        let actual_previous = state
            .installed
            .as_ref()
            .map(|old| old.catalog_record.descriptor.generation);
        if state.commit.is_some()
            || state.fenced_code.is_some()
            || state.opening.is_some()
            || previous != actual_previous
            || candidate.provider.watermark().delta_seq != candidate.durable_head
            || state.installed.as_ref().is_some_and(|old| {
                old.durable_head.0.checked_add(1) != Some(candidate.durable_head.0)
                    || old.provider.watermark().delta_seq != old.durable_head
            })
        {
            return Err(Error::RecoveryRequired {
                code: "RETENTION_SWITCH_INSTALL".into(),
                message: "retention switch cannot replace the expected verified runtime".into(),
            });
        }
        let old = state
            .installed
            .replace(InstalledRetention::from_candidate(candidate));
        state.last_error_code = None;
        state.abandoned_open = false;
        drop(state);
        Ok(RetiredRetentionHandle { _installed: old })
    }

    #[cfg(test)]
    pub(in crate::engine) fn active_provider(
        &self,
    ) -> Result<Option<Arc<dyn RetentionMutableProvider>>> {
        let state = self.read()?;
        if state.fenced_code.is_some() || state.opening.is_some() {
            return Ok(None);
        }
        Ok(state
            .installed
            .as_ref()
            .map(|installed| installed.provider.clone()))
    }

    /// Returns the verified provider only when its installed authority head and
    /// delta watermark exactly equal the caller's fixed durable head.
    pub(in crate::engine) fn active_provider_at(
        &self,
        durable_head: CommitSeq,
    ) -> Result<Arc<dyn RetentionMutableProvider>> {
        let state = self.read()?;
        if let Some(code) = &state.fenced_code {
            return Err(Error::RecoveryRequired {
                code: code.clone(),
                message: "retention runtime is fenced after a synchronization failure".into(),
            });
        }
        if state.opening.is_some() {
            return Err(Error::Backpressure {
                code: "RETENTION_RUNTIME_OPENING".into(),
                message: "retention runtime generation is opening".into(),
            });
        }
        let installed = state
            .installed
            .as_ref()
            .ok_or_else(|| Error::RecoveryRequired {
                code: "RETENTION_RUNTIME_UNAVAILABLE".into(),
                message: "no verified active retention generation is installed".into(),
            })?;
        if installed.durable_head != durable_head
            || installed.provider.watermark().delta_seq != durable_head
        {
            return Err(Error::RecoveryRequired {
                code: "RETENTION_RUNTIME_SEQUENCE".into(),
                message: "retention runtime is not synchronized to durable authority".into(),
            });
        }
        Ok(installed.provider.clone())
    }

    pub(in crate::engine) fn snapshot(&self) -> Result<RetentionRuntimeSnapshot> {
        let state = self.read()?;
        let installed = state.installed.as_ref();
        let phase = if state.fenced_code.is_some() {
            RetentionRuntimePhase::Fenced
        } else if state.opening.is_some() {
            RetentionRuntimePhase::Opening
        } else if installed.is_some() {
            RetentionRuntimePhase::Active
        } else {
            RetentionRuntimePhase::Unavailable
        };
        Ok(RetentionRuntimeSnapshot {
            phase,
            generation: installed
                .map(|value| value.catalog_record.descriptor.generation.0)
                .or_else(|| state.opening.as_ref().map(|value| value.generation.0)),
            durable_head: installed.map(|value| value.durable_head.0),
            opening_attempt: state.opening.as_ref().map(|value| value.attempt),
            last_error_code: state
                .fenced_code
                .clone()
                .or_else(|| state.last_error_code.clone())
                .or_else(|| state.abandoned_open.then(|| ABORTED_OPEN_CODE.into())),
            verified_pages: installed.map_or(0, |value| value.verified_pages),
            verified_bytes: installed.map_or(0, |value| value.verified_bytes),
            catch_up_examined_commits: installed.map_or(0, |value| value.examined_commits),
            catch_up_applied_commits: installed.map_or(0, |value| value.applied_commits),
            catch_up_applied_mutations: installed.map_or(0, |value| value.applied_mutations),
        })
    }

    pub(in crate::engine) fn read_status(&self) -> Result<RetentionRuntimeReadStatus> {
        let state = self.state.try_read().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => Error::Backpressure {
                code: "RETENTION_RUNTIME_BUSY".into(),
                message: "retention runtime is busy".into(),
            },
            std::sync::TryLockError::Poisoned(_) => Error::RecoveryRequired {
                code: "RETENTION_RUNTIME_POISONED".into(),
                message: "retention runtime is poisoned".into(),
            },
        })?;
        let phase = if state.fenced_code.is_some() {
            RetentionReadRuntimePhase::Fenced
        } else if state.opening.is_some() {
            RetentionReadRuntimePhase::Opening
        } else if state.installed.is_some() {
            RetentionReadRuntimePhase::Active
        } else {
            RetentionReadRuntimePhase::Unavailable
        };
        Ok(RetentionRuntimeReadStatus {
            phase,
            // Unlike the legacy diagnostic snapshot, this identifies the
            // installed handle; an opening attempt is not an installed one.
            generation: state
                .installed
                .as_ref()
                .map(|i| i.catalog_record.descriptor.generation.0),
            durable_head: state.installed.as_ref().map(|i| i.durable_head.0),
            has_error: state.fenced_code.is_some()
                || state.last_error_code.is_some()
                || state.abandoned_open,
        })
    }

    fn current_if_exact(
        &self,
        record: &RetentionGenerationRecord,
        durable_head: CommitSeq,
    ) -> Result<Option<Arc<dyn RetentionMutableProvider>>> {
        let state = self.read()?;
        if let Some(code) = &state.fenced_code {
            return Err(Error::RecoveryRequired {
                code: code.clone(),
                message: "retention runtime is fenced after a durable synchronization failure"
                    .into(),
            });
        }
        Ok(state.installed.as_ref().and_then(|installed| {
            (installed.catalog_record == *record && installed.durable_head == durable_head)
                .then(|| installed.provider.clone())
        }))
    }

    fn begin_open(&self, generation: Generation) -> Result<u64> {
        let mut state = self.write()?;
        if state.commit.is_some() {
            return Err(commit::commit_busy());
        }
        if let Some(code) = &state.fenced_code {
            return Err(Error::RecoveryRequired {
                code: code.clone(),
                message: "retention runtime is fenced and must be reopened".into(),
            });
        }
        let attempt = state
            .next_attempt
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("retention runtime attempt overflow".into()))?;
        state.next_attempt = attempt;
        state.opening = Some(OpeningRetention {
            attempt,
            generation,
        });
        state.last_error_code = None;
        state.abandoned_open = false;
        Ok(attempt)
    }

    fn finish_failure(&self, attempt: u64, error: &Error) -> Result<()> {
        let mut state = self.write()?;
        if state.opening.as_ref().map(|value| value.attempt) == Some(attempt) {
            state.opening = None;
            state.last_error_code = Some(error_code(error));
            state.abandoned_open = false;
        }
        Ok(())
    }

    fn install(
        &self,
        attempt: u64,
        candidate: OpenedRetentionCandidate,
    ) -> Result<Arc<dyn RetentionMutableProvider>> {
        if let Err(error) = candidate.catalog_record.validate_for_open(
            cognivium_retention_catalog::RetentionOpenState::Active,
            candidate.durable_head,
        ) {
            let error = runtime_error(error);
            self.finish_failure(attempt, &error)?;
            return Err(error);
        }
        let mut state = self.write()?;
        if state.commit.is_some()
            || state.opening.as_ref().map(|value| value.attempt) != Some(attempt)
        {
            return Err(Error::Conflict(
                "a newer retention runtime open superseded this candidate".into(),
            ));
        }
        let provider = candidate.provider.clone();
        state.installed = Some(InstalledRetention::from_candidate(candidate));
        state.opening = None;
        state.last_error_code = None;
        state.abandoned_open = false;
        Ok(provider)
    }

    fn read(&self) -> Result<std::sync::RwLockReadGuard<'_, RuntimeState>> {
        self.state
            .read()
            .map_err(|_| Error::Conflict("retention runtime lock poisoned".into()))
    }

    fn write(&self) -> Result<std::sync::RwLockWriteGuard<'_, RuntimeState>> {
        self.state
            .write()
            .map_err(|_| Error::Conflict("retention runtime lock poisoned".into()))
    }
}

fn is_generation_switch(record: &DurableRecord) -> bool {
    matches!(
        record,
        DurableRecord::Integration(record)
            if matches!(
                record.operation,
                IntegrationOperation::ActivateRetentionGeneration { .. }
                    | IntegrationOperation::RollbackRetentionGeneration { .. }
            )
    )
}

fn error_code(error: &Error) -> String {
    match error {
        Error::Backpressure { code, .. }
        | Error::RecoveryRequired { code, .. }
        | Error::CodedConflict { code, .. } => code.clone(),
        Error::DeadlineExceeded => "DEADLINE_EXCEEDED".into(),
        Error::Corruption { .. } => "RETENTION_RUNTIME_CORRUPTION".into(),
        Error::Conflict(_) => "RETENTION_RUNTIME_CONFLICT".into(),
        _ => "RETENTION_RUNTIME_OPEN".into(),
    }
}

#[cfg(test)]
mod read_status_tests {
    use super::*;
    use cognivium_common::SharedMemoryBudget;
    use cognivium_retention_runtime::RetentionFactoryRegistryBuilder;

    fn runtime() -> ActiveRetentionRuntime {
        let memory = SharedMemoryBudget::new(64 * 1024);
        ActiveRetentionRuntime::new(
            RetentionRuntimeConfig::default(),
            RetentionFactoryRegistryBuilder::new(&memory)
                .unwrap()
                .freeze(),
        )
        .unwrap()
    }

    #[test]
    fn opening_without_install_is_not_reported_as_installed_generation() {
        let runtime = runtime();
        assert_eq!(
            runtime.read_status().unwrap().phase,
            RetentionReadRuntimePhase::Unavailable
        );
        let attempt = runtime.begin_open(Generation(7)).unwrap();
        let status = runtime.read_status().unwrap();
        assert_eq!(status.phase, RetentionReadRuntimePhase::Opening);
        assert_eq!(status.generation, None);
        assert_eq!(status.durable_head, None);
        runtime
            .finish_failure(attempt, &Error::Conflict("private detail".into()))
            .unwrap();
        assert!(runtime.read_status().unwrap().has_error);
        let mut state = runtime.state.write().unwrap();
        state.fenced_code = Some("PRIVATE_FENCE".into());
        drop(state);
        assert_eq!(
            runtime.read_status().unwrap().phase,
            RetentionReadRuntimePhase::Fenced
        );
    }

    #[test]
    fn compact_runtime_read_is_nonblocking_and_poison_is_not_healthy() {
        let runtime = runtime();
        let guard = runtime.state.write().unwrap();
        assert!(
            matches!(runtime.read_status(), Err(Error::Backpressure { ref code, .. }) if code == "RETENTION_RUNTIME_BUSY")
        );
        drop(guard);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = runtime.state.write().unwrap();
            panic!("injected runtime poison");
        }));
        assert!(
            matches!(runtime.read_status(), Err(Error::RecoveryRequired { ref code, .. }) if code == "RETENTION_RUNTIME_POISONED")
        );
    }

    #[test]
    fn abandoned_attempt_never_clears_a_different_attempt() {
        let runtime = runtime();
        let first = runtime.begin_open(Generation(7)).unwrap();
        let guard = OpeningAttempt {
            runtime: &runtime,
            attempt: first,
        };
        // Deliberate private-state injection, not a second admitted operation.
        let second = runtime.begin_open(Generation(8)).unwrap();
        drop(guard);
        let state = runtime.read().unwrap();
        assert_eq!(state.opening.as_ref().unwrap().attempt, second);
        assert!(!state.abandoned_open);
        drop(state);
        runtime.finish_failure(second, &Error::NotFound).unwrap();
    }

    #[test]
    fn abandoned_attempt_preserves_fence_and_prior_error() {
        let runtime = runtime();
        let attempt = runtime.begin_open(Generation(7)).unwrap();
        let guard = OpeningAttempt {
            runtime: &runtime,
            attempt,
        };
        {
            let mut state = runtime.write().unwrap();
            state.fenced_code = Some("TEST_FENCE".into());
            state.last_error_code = Some("TEST_PRIOR_ERROR".into());
        }
        drop(guard);
        let state = runtime.read().unwrap();
        assert!(state.opening.is_none());
        assert!(state.abandoned_open);
        assert_eq!(state.fenced_code.as_deref(), Some("TEST_FENCE"));
        assert_eq!(state.last_error_code.as_deref(), Some("TEST_PRIOR_ERROR"));
        drop(state);
        let snapshot = runtime.snapshot().unwrap();
        assert_eq!(snapshot.phase, RetentionRuntimePhase::Fenced);
        assert_eq!(snapshot.last_error_code.as_deref(), Some("TEST_FENCE"));
    }

    #[test]
    fn poisoned_attempt_cleanup_does_not_double_panic_or_unpoison_state() {
        let runtime = runtime();
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _permit = runtime.try_admit_operation().unwrap();
                let attempt = runtime.begin_open(Generation(7)).unwrap();
                let _opening = OpeningAttempt {
                    runtime: &runtime,
                    attempt,
                };
                let _state = runtime.state.write().unwrap();
                panic!("injected state lock poison with live attempt");
            }))
            .is_err()
        );
        assert!(runtime.state.is_poisoned());
        let poisoned = runtime.state.read().unwrap_err().into_inner();
        assert!(poisoned.opening.is_none());
        assert!(poisoned.abandoned_open);
        drop(poisoned);
        assert!(
            matches!(runtime.read_status(), Err(Error::RecoveryRequired { ref code, .. }) if code == "RETENTION_RUNTIME_POISONED")
        );
        drop(runtime.try_admit_operation().unwrap());
    }
}
