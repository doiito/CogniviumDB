//! Shared bounded, non-mutating preparation for explicit physical inspection.
use std::sync::TryLockError;

use cognivium_common::{Deadline, MemoryReservation, ResourceBudget};
use cognivium_resource_governor::{DeviceIoOperationLimits, DeviceIoScopedOperation};
use cognivium_retention_catalog::{RetentionGenerationRecord, RetentionOpenState};
use cognivium_retention_control_api::{RetentionInspectionLimits, RetentionLifecycleState};
use cognivium_retention_runtime::{
    OpenedRetentionProvider, RetentionArtifactOpenBinding, RetentionOpenRequest,
};
use cognivium_types::{CommitSeq, Generation};

use super::{Database, ensure_system, write};
use crate::engine::retention_runtime::{RetentionOperationPermit, runtime_error};
use crate::{Error, Result};

pub(super) struct InspectionSession<'a> {
    pub(super) db: &'a Database,
    pub(super) head: CommitSeq,
    pub(super) expected: RetentionOpenState,
    pub(super) record: RetentionGenerationRecord,
    pub(super) revision: u64,
    pub(super) limits: RetentionInspectionLimits,
    pub(super) work: ResourceBudget,
    pub(super) io: DeviceIoScopedOperation,
    pub(super) response_memory: Option<MemoryReservation>,
    pub(super) _metadata: MemoryReservation,
    pub(super) _permit: RetentionOperationPermit<'a>,
    purpose: InspectionPurpose,
}

#[derive(Clone, Copy)]
pub(super) enum InspectionPurpose {
    Scrub,
    CatchUp,
}

impl InspectionPurpose {
    fn conflict(self) -> Error {
        match self {
            Self::Scrub => lifecycle_conflict(),
            Self::CatchUp => Error::CodedConflict {
                code: "RETENTION_CATCH_UP_LIFECYCLE".into(),
                message: "retention catch-up target lifecycle or identity changed".into(),
            },
        }
    }
}

pub(super) fn configured_candidates(
    db: &Database,
    limits: RetentionInspectionLimits,
) -> Option<usize> {
    let config = db.config.retention_runtime;
    let candidates = usize::try_from(limits.maximum_candidates).ok()?;
    (limits.deadline_ms <= config.open_timeout_millis
        && candidates <= config.open_candidate_budget
        && limits.maximum_logical_io_bytes <= config.open_io_budget_bytes
        && limits.maximum_device_io_bytes <= config.open_io_budget_bytes
        && limits.maximum_metadata_operations <= config.open_candidate_budget as u64)
        .then_some(candidates)
}

pub(super) fn observe_io(
    db: &Database,
    limits: RetentionInspectionLimits,
    deadline: Deadline,
    readonly: bool,
) -> Result<DeviceIoScopedOperation> {
    let governor = db.resource_governor.device_io();
    let memory = db.retention_runtime.factory_registry().memory();
    let limits = DeviceIoOperationLimits {
        maximum_admitted_data_bytes: limits.maximum_device_io_bytes,
        maximum_metadata_operations: limits.maximum_metadata_operations,
    };
    if readonly {
        governor.observe_scoped_read_operation(memory, limits, deadline)
    } else {
        governor.observe_scoped_operation(memory, limits, deadline)
    }
    .map_err(runtime_error)
}

impl<'a> InspectionSession<'a> {
    pub(super) fn begin(
        db: &'a Database,
        tenant: &str,
        generation: u64,
        limits: RetentionInspectionLimits,
        caller: Deadline,
    ) -> Result<Self> {
        Self::begin_for(
            db,
            tenant,
            generation,
            limits,
            caller,
            InspectionPurpose::Scrub,
        )
    }

    pub(super) fn begin_for(
        db: &'a Database,
        tenant: &str,
        generation: u64,
        limits: RetentionInspectionLimits,
        caller: Deadline,
        purpose: InspectionPurpose,
    ) -> Result<Self> {
        ensure_system(tenant)?;
        limits.validate().map_err(write::invalid)?;
        if generation == 0 {
            return Err(Error::InvalidInput("generation must be nonzero".into()));
        }
        let candidates = configured_candidates(db, limits).ok_or_else(invalid_limits)?;
        let deadline = write::deadline(caller, limits.deadline_ms)?;
        let metadata = db.reserve_retention_input(3 * 64 * 1024 + 16 * 1024)?;
        let response_memory = db.reserve_retention_input(match purpose {
            InspectionPurpose::Scrub => 2048,
            InspectionPurpose::CatchUp => {
                cognivium_retention_control_api::MAX_RETENTION_CATCH_UP_RESPONSE_BYTES
            }
        })?;
        let state = db.state.try_read().map_err(state_error)?;
        let catalog = &state.catalog.retention_catalog;
        let record = catalog
            .get(Generation(generation))
            .map_err(runtime_error)?
            .ok_or(Error::NotFound)?;
        let expected = match record.state {
            RetentionLifecycleState::Ready => RetentionOpenState::Ready,
            RetentionLifecycleState::Active => RetentionOpenState::Active,
            RetentionLifecycleState::Retired => RetentionOpenState::Retired,
            _ => return Err(purpose.conflict()),
        };
        let head = CommitSeq(state.commit_seq);
        record
            .validate_for_open(expected, head)
            .map_err(runtime_error)?;
        let revision = catalog.summary().map_err(runtime_error)?.revision;
        let permit = db.retention_runtime.try_admit_operation()?;
        drop(state);
        let mut work = ResourceBudget::new(candidates, limits.maximum_logical_io_bytes, deadline);
        work.consume_candidates(1).map_err(runtime_error)?;
        let binding = record.artifact.as_ref().ok_or_else(|| purpose.conflict())?;
        // FullArtifact necessarily reads all declared bytes, not a cached prefix.
        work.ensure_io(binding.total_bytes).map_err(runtime_error)?;
        if limits.maximum_device_io_bytes < binding.total_bytes {
            return Err(Error::Backpressure {
                code: match purpose {
                    InspectionPurpose::Scrub => "RETENTION_SCRUB_LIMIT",
                    InspectionPurpose::CatchUp => "RETENTION_CATCH_UP_LIMIT",
                }
                .into(),
                message: "device byte budget cannot cover the declared artifact".into(),
            });
        }
        let io = observe_io(
            db,
            limits,
            deadline,
            matches!(purpose, InspectionPurpose::Scrub),
        )?;
        Ok(Self {
            db,
            head,
            expected,
            record,
            revision,
            limits,
            work,
            io,
            response_memory: Some(response_memory),
            _metadata: metadata,
            _permit: permit,
            purpose,
        })
    }

    pub(super) fn open(&mut self) -> Result<OpenedRetentionProvider> {
        self.work.check_deadline().map_err(runtime_error)?;
        let registry = self.db.retention_runtime.factory_registry();
        let prepared = registry
            .prepare_open(RetentionOpenRequest {
                descriptor: &self.record.descriptor,
                provider_config: &self.record.provider_config,
                base_seq: self.record.watermark.base_seq,
                delta: self.db.config.retention_runtime.delta(),
                deadline: self.work.deadline(),
            })
            .map_err(runtime_error)?;
        let binding = self
            .record
            .artifact
            .as_ref()
            .ok_or_else(lifecycle_conflict)?;
        prepared
            .open(
                &self.db.artifact_store,
                RetentionArtifactOpenBinding {
                    manifest_digest: &binding.manifest_digest,
                    total_bytes: binding.total_bytes,
                    authority: &binding.authority,
                    verification: &binding.verification,
                },
                &mut self.work,
            )
            .map_err(runtime_error)
    }

    pub(super) fn revalidate(&self) -> Result<()> {
        self.snapshot_current().map(|_| ())
    }

    pub(super) fn snapshot_current(&self) -> Result<(CommitSeq, u64)> {
        self.work.check_deadline().map_err(runtime_error)?;
        let state = self.db.state.try_read().map_err(state_error)?;
        let current = state
            .catalog
            .retention_catalog
            .get(self.record.descriptor.generation)
            .map_err(runtime_error)?;
        if current.as_ref() != Some(&self.record) {
            return Err(self.purpose.conflict());
        }
        self.work.check_deadline().map_err(runtime_error)?;
        Ok((
            CommitSeq(state.commit_seq),
            state
                .catalog
                .retention_catalog
                .summary()
                .map_err(runtime_error)?
                .revision,
        ))
    }
}

pub(super) fn state_error<T>(error: TryLockError<T>) -> Error {
    match error {
        TryLockError::WouldBlock => Error::Backpressure {
            code: "RETENTION_INSPECTION_BUSY".into(),
            message: "database state is busy".into(),
        },
        TryLockError::Poisoned(_) => Error::RecoveryRequired {
            code: "RETENTION_INSPECTION_POISONED".into(),
            message: "database state is poisoned".into(),
        },
    }
}

fn invalid_limits() -> Error {
    Error::InvalidInput("retention inspection exceeds configured limits".into())
}

fn lifecycle_conflict() -> Error {
    Error::CodedConflict {
        code: "RETENTION_SCRUB_LIFECYCLE".into(),
        message: "retention scrub target lifecycle or identity changed".into(),
    }
}
