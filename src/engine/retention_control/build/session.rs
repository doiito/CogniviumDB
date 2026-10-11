use std::sync::Arc;

use cognivium_common::{Deadline, MemoryReservation, SharedResourceBudget};
use cognivium_index_api::{ArtifactManifestSeed, ArtifactQuarantineReceipt};
use cognivium_resource_governor::DeviceIoScopedOperation;
use cognivium_retention_api::source::RetentionGenerationSource;
use cognivium_retention_catalog::RetentionGenerationRecord;
use cognivium_retention_control_api::RetentionBuildRequest;
use cognivium_retention_runtime::{
    PreparedRetentionPublication, RetentionBuildRequest as RuntimeBuildRequest,
    VerifiedRetentionBuild,
};

use super::super::{Database, RetentionManageScope};
use super::{RetentionBuildFailure, RetentionBuildProgress, RetentionBuildReceipt};
use crate::engine::retention_projection::capture::capture_authority_retention_source;
use crate::engine::retention_runtime::{RetentionOperationPermit, runtime_error};
use crate::{Error, Result};

// This value crosses one stack frame. Boxing Replay would add an unaccounted
// heap allocation to the prepaid response path merely to reduce this transient
// enum's stack size; Pending already owns its long-lived state through a Box.
#[allow(clippy::large_enum_variant)]
pub(super) enum BuildStart<'a> {
    Replay(RetentionBuildReceipt),
    Pending(Box<BuildSession<'a>>),
}

pub(super) struct BuildSession<'a> {
    pub(super) db: &'a Database,
    pub(super) key: &'a str,
    pub(super) scope: &'a RetentionManageScope,
    pub(super) request: RetentionBuildRequest,
    pub(super) digest: String,
    pub(super) deadline: Deadline,
    pub(super) building: RetentionGenerationRecord,
    pub(super) seed: ArtifactManifestSeed,
    pub(super) source: Option<Arc<dyn RetentionGenerationSource>>,
    pub(super) prepared: Option<PreparedRetentionPublication<'a>>,
    pub(super) verified: Option<VerifiedRetentionBuild>,
    pub(super) work: SharedResourceBudget,
    pub(super) io: DeviceIoScopedOperation,
    pub(super) recovery: Option<ArtifactQuarantineReceipt>,
    pub(super) response_memory: Option<MemoryReservation>,
    pub(super) _metadata: MemoryReservation,
    pub(super) _permit: RetentionOperationPermit<'a>,
}

/// Preserve the original Engine error even if the observer's exit deadline
/// check fails too. A post-success expiry remains an uncertain client result.
pub(in crate::engine::retention_control) fn run_engine<T>(
    io: &DeviceIoScopedOperation,
    operation: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let mut result = None;
    let observed = io.run(|| {
        result = Some(operation());
        Ok(())
    });
    match result {
        Some(Err(error)) => Err(error),
        Some(Ok(value)) => {
            observed.map_err(runtime_error)?;
            Ok(value)
        }
        None => {
            observed.map_err(runtime_error)?;
            Err(Error::Conflict(
                "retention I/O scope did not execute".into(),
            ))
        }
    }
}

impl<'a> BuildSession<'a> {
    pub(super) fn prepare(&mut self) -> Result<()> {
        if self.source.is_some() || self.prepared.is_some() || self.verified.is_some() {
            return Err(super::publication::phase_error());
        }
        let io = self.io.clone();
        let db: &'a Database = self.db;
        run_engine(&io, || {
            let registry = self.db.retention_runtime.factory_registry();
            let source = capture_authority_retention_source(
                &self.db.storage,
                self.building.target_seq.0,
                registry.memory(),
                self.deadline,
                self.work.clone(),
            )
            .map_err(runtime_error)?;
            // Retain snapshot/pins even after Prepared is consumed by publication.
            self.source = Some(source.clone());
            self.prepared = Some(
                registry
                    .prepare_build(
                        RuntimeBuildRequest {
                            descriptor: &self.building.descriptor,
                            provider_config: &self.building.provider_config,
                            seed: &self.seed,
                            source,
                            delta: self.db.config.retention_runtime.delta(),
                            limits: super::admission::limits(self.request),
                            deadline: self.deadline,
                        },
                        self.work.clone(),
                    )
                    .and_then(|prepared| {
                        prepared.bind_publication(
                            &db.artifact_store,
                            db.config.retention_runtime.publication_policy(),
                        )
                    })
                    .map_err(runtime_error)?,
            );
            Ok(())
        })
    }

    pub(super) fn progress(&self) -> RetentionBuildProgress {
        let work = self.work.snapshot().ok();
        RetentionBuildProgress {
            recovered_publication_bytes: self.recovery.map_or(0, |receipt| receipt.moved_bytes),
            io: self.io.receipt().ok(),
            remaining_candidates: work.map(|value| value.remaining_candidates as u64),
            remaining_logical_io_bytes: work.map(|value| value.remaining_io_bytes),
            physical_observation: self
                .verified
                .as_ref()
                .and_then(|verified| verified.proof().physical_observation),
        }
    }

    pub(super) fn failure(&mut self, error: Error) -> RetentionBuildFailure {
        RetentionBuildFailure::new(error, self.progress(), self.response_memory.take())
    }
}
