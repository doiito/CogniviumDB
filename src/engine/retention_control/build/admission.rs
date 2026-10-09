use cognivium_common::{Deadline, ResourceBudget, SharedResourceBudget};
use cognivium_index_api::{ArtifactKey, ArtifactManifestSeed, FormatVersion, IndexWatermark};
use cognivium_resource_governor::DeviceIoOperationLimits;
use cognivium_retention_control_api::{RetentionBuildRequest, RetentionLifecycleState};
use cognivium_retention_runtime::RetentionBuildLimits;
use cognivium_types::{Generation, IndexId};

use super::super::{Database, RetentionManageScope, write};
use super::session::{BuildSession, BuildStart};
use super::{RetentionBuildProgress, RetentionBuildReceipt};
use crate::engine::{lock_error, retention_runtime::runtime_error};
use crate::{Error, Result};

pub(super) fn limits(request: RetentionBuildRequest) -> RetentionBuildLimits {
    RetentionBuildLimits {
        maximum_workspace_bytes: request.maximum_workspace_bytes,
        maximum_external_scratch_bytes: request.maximum_external_scratch_bytes,
        maximum_combined_device_bytes: request.maximum_combined_device_bytes,
        maximum_operation_memory_bytes: request.maximum_operation_memory_bytes,
    }
}

fn validate_server(db: &Database, request: RetentionBuildRequest) -> Result<usize> {
    request.validate().map_err(write::invalid)?;
    let config = db.config.retention_runtime;
    let candidates = usize::try_from(request.maximum_candidates).map_err(|_| invalid())?;
    let memory = usize::try_from(request.maximum_operation_memory_bytes).map_err(|_| invalid())?;
    if request.deadline_ms > config.open_timeout_millis
        || candidates > config.open_candidate_budget
        || memory > db.resource_governor.retained_memory().usage().limit
        || request.maximum_metadata_operations > config.open_candidate_budget as u64
        || [
            request.maximum_workspace_bytes,
            request.maximum_external_scratch_bytes,
            request.maximum_combined_device_bytes,
            request.maximum_logical_io_bytes,
            request.maximum_device_io_bytes,
        ]
        .into_iter()
        .any(|value| value > config.open_io_budget_bytes)
    {
        return Err(invalid());
    }
    Ok(candidates)
}

fn invalid() -> Error {
    Error::InvalidInput("retention build exceeds configured resource limits".into())
}

impl Database {
    pub(super) fn begin_retention_build<'a>(
        &'a self,
        tenant: &str,
        generation: u64,
        key: &'a str,
        request: RetentionBuildRequest,
        scope: &'a RetentionManageScope,
        caller_deadline: Deadline,
    ) -> Result<BuildStart<'a>> {
        write::validate_identity(tenant, key)?;
        let candidates = validate_server(self, request)?;
        if generation == 0 {
            return Err(Error::InvalidInput("generation must be nonzero".into()));
        }
        let deadline = write::deadline(caller_deadline, request.deadline_ms)?;
        let metadata = self.reserve_retention_input(2 * 64 * 1024 + 16 * 1024)?;
        let response_memory = self.reserve_retention_input(1024)?;
        // Fixed-width canonical fields; no JSON/large integer array expansion.
        let numbers = [
            generation,
            request.maximum_workspace_bytes,
            request.maximum_external_scratch_bytes,
            request.maximum_combined_device_bytes,
            request.maximum_operation_memory_bytes,
            request.maximum_candidates,
            request.maximum_logical_io_bytes,
            request.maximum_device_io_bytes,
            request.maximum_metadata_operations,
        ];
        let encoded = numbers.map(u64::to_be_bytes);
        let fields = encoded.each_ref().map(|value| value.as_slice());
        let digest = write::digest(scope, b"build", &fields, request.deadline_ms);
        let guard = self.try_lock_commit()?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if let Some(transaction) = self.integration_replay_for_request(tenant, key, &digest)? {
            return Ok(BuildStart::Replay(RetentionBuildReceipt::new(
                write::receipt(transaction, RetentionLifecycleState::Ready, response_memory)?,
                RetentionBuildProgress::default(),
            )));
        }
        let permit = self.retention_runtime.try_admit_operation()?;
        let state = self.state.read().map_err(lock_error)?;
        let building = state
            .catalog
            .retention_catalog
            .get(Generation(generation))
            .map_err(runtime_error)?
            .ok_or(Error::NotFound)?;
        if building.state != RetentionLifecycleState::Building || building.artifact.is_some() {
            return Err(super::publication::lifecycle_error());
        }
        drop(state);
        drop(guard);
        let seed = ArtifactManifestSeed {
            format: FormatVersion {
                major: building.descriptor.format.major,
                minor: building.descriptor.format.minor,
            },
            key: ArtifactKey {
                index_id: IndexId::parse("retention").map_err(write::invalid)?,
                generation: Generation(generation),
            },
            provider: building.descriptor.provider.clone(),
            descriptor_digest: building.descriptor.canonical_digest(),
            config_digest: building.descriptor.config_digest.clone(),
            watermark: IndexWatermark {
                base_seq: building.target_seq,
                delta_seq: building.target_seq,
                schema_generation: Generation(1),
                policy_generation: Generation(1),
            },
        };
        let memory = self.retention_runtime.factory_registry().memory();
        let work = SharedResourceBudget::new(
            ResourceBudget::new(candidates, request.maximum_logical_io_bytes, deadline),
            memory,
        )
        .map_err(runtime_error)?;
        let io = self
            .resource_governor
            .device_io()
            .observe_scoped_operation(
                memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: request.maximum_device_io_bytes,
                    maximum_metadata_operations: request.maximum_metadata_operations,
                },
                deadline,
            )
            .map_err(runtime_error)?;
        Ok(BuildStart::Pending(Box::new(BuildSession {
            db: self,
            key,
            scope,
            request,
            digest,
            deadline,
            building,
            seed,
            source: None,
            prepared: None,
            verified: None,
            work,
            io,
            recovery: None,
            response_memory: Some(response_memory),
            _metadata: metadata,
            _permit: permit,
        })))
    }
}
