use cognivium_common::Deadline;
use cognivium_retention_api::RetentionWatermark;
use cognivium_retention_catalog::RetentionGenerationRecord;
use cognivium_retention_control_api::{RetentionLifecycleState, RetentionRegisterRequest};
use cognivium_retention_runtime::RetentionBindRequest;
use cognivium_types::{CommitSeq, ProviderId};

use super::{Database, RetentionManageScope, RetentionWriteReceipt, write};
use crate::engine::lock_error;
use crate::model::IntegrationOperation;
use crate::{Error, Result};

impl Database {
    pub fn register_retention_generation(
        &self,
        tenant: &str,
        key: &str,
        request: &RetentionRegisterRequest,
        scope: &RetentionManageScope,
        caller_deadline: Deadline,
    ) -> Result<RetentionWriteReceipt> {
        write::validate_identity(tenant, key)?;
        request.validate().map_err(write::invalid)?;
        let deadline = write::deadline(caller_deadline, request.deadline_ms)?;
        let _request_memory = self.reserve_retention_input(16 * 1024)?;
        let response_memory = self.reserve_retention_input(1024)?;
        let provider = ProviderId::parse(&request.provider).map_err(write::invalid)?;
        let registry = self.retention_runtime.factory_registry();
        let options = registry
            .canonicalize_options(&provider, request.options.get().as_bytes(), deadline)
            .map_err(write::invalid)?;
        let digest = write::digest(
            scope,
            b"register",
            &[request.provider.as_bytes(), options.as_bytes()],
            request.deadline_ms,
        );
        let _guard = self.try_lock_commit()?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if let Some(transaction) = self.integration_replay_for_request(tenant, key, &digest)? {
            return write::receipt(
                transaction,
                RetentionLifecycleState::Building,
                response_memory,
            );
        }
        let state = self.state.read().map_err(lock_error)?;
        let head = state.commit_seq;
        if head == 0 {
            return Err(Error::CodedConflict {
                code: "RETENTION_SOURCE_NOT_READY".into(),
                message: "retention registration requires a nonzero durable authority head".into(),
            });
        }
        let generation = state
            .catalog
            .retention_catalog
            .next_generation()
            .map_err(write::invalid)?;
        drop(state);
        let bound = registry
            .bind_configuration(RetentionBindRequest {
                provider: &provider,
                generation,
                base_seq: CommitSeq(head),
                options: options.as_bytes(),
                delta: self.config.retention_runtime.delta(),
                deadline,
            })
            .map_err(write::invalid)?;
        let record = RetentionGenerationRecord {
            descriptor: bound.descriptor().clone(),
            provider_config: bound.provider_config().to_vec(),
            state: RetentionLifecycleState::Building,
            target_seq: CommitSeq(head),
            watermark: RetentionWatermark {
                base_seq: CommitSeq(0),
                delta_seq: CommitSeq(0),
            },
            artifact: None,
            activated_at: None,
            retired_at: None,
            reclaimed_at: None,
            failure_code: None,
        };
        let transaction = self.commit_retention_command(
            key,
            scope,
            digest,
            IntegrationOperation::RegisterRetentionGeneration { generation: record },
            "retention.generation.register",
            "retention.generation.registered",
            generation.0,
            deadline,
        )?;
        write::receipt(
            transaction,
            RetentionLifecycleState::Building,
            response_memory,
        )
    }
}
