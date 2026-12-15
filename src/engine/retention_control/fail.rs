use cognivium_common::Deadline;
use cognivium_retention_control_api::{RetentionFailRequest, RetentionLifecycleState};
use cognivium_types::Generation;

use super::{Database, RetentionManageScope, RetentionWriteReceipt, write};
use crate::engine::lock_error;
use crate::model::IntegrationOperation;
use crate::{Error, Result};

impl Database {
    pub fn fail_retention_generation(
        &self,
        tenant: &str,
        generation: u64,
        key: &str,
        request: &RetentionFailRequest,
        scope: &RetentionManageScope,
        caller_deadline: Deadline,
    ) -> Result<RetentionWriteReceipt> {
        write::validate_identity(tenant, key)?;
        request.validate().map_err(write::invalid)?;
        let deadline = write::deadline(caller_deadline, request.deadline_ms)?;
        if generation == 0 {
            return Err(Error::InvalidInput("generation must be nonzero".into()));
        }
        let _request_memory = self.reserve_retention_input(16 * 1024)?;
        let response_memory = self.reserve_retention_input(1024)?;
        let digest = write::digest(
            scope,
            b"fail",
            &[&generation.to_be_bytes(), request.failure_code.as_bytes()],
            request.deadline_ms,
        );
        let _guard = self.try_lock_commit()?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if let Some(transaction) = self.integration_replay_for_request(tenant, key, &digest)? {
            return write::receipt(
                transaction,
                RetentionLifecycleState::Failed,
                response_memory,
            );
        }
        let state = self.state.read().map_err(lock_error)?;
        let metadata = state
            .catalog
            .retention_catalog
            .metadata(Generation(generation))
            .map_err(write::invalid)?
            .ok_or(Error::NotFound)?;
        if !matches!(
            metadata.state,
            RetentionLifecycleState::Building | RetentionLifecycleState::Ready
        ) {
            return Err(Error::CodedConflict {
                code: "RETENTION_LIFECYCLE_CONFLICT".into(),
                message: "only Building or Ready retention generations can fail".into(),
            });
        }
        drop(state);
        let transaction = self.commit_retention_command(
            key,
            scope,
            digest,
            IntegrationOperation::FailRetentionGeneration {
                generation,
                failure_code: request.failure_code.clone(),
            },
            "retention.generation.fail",
            "retention.generation.failed",
            generation,
            deadline,
        )?;
        write::receipt(
            transaction,
            RetentionLifecycleState::Failed,
            response_memory,
        )
    }
}
