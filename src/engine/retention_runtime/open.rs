use std::sync::Arc;

use cognivium_common::{Deadline, ResourceBudget, StableError};
use cognivium_index_api::ArtifactStore;
use cognivium_retention_api::RetentionVerificationReport;
use cognivium_retention_api::delta::RetentionMutableProvider;
use cognivium_retention_catalog::{RetentionGenerationRecord, RetentionOpenState};
use cognivium_retention_runtime::{
    RetentionArtifactOpenBinding, RetentionFactoryRegistry, RetentionOpenRequest,
};
use cognivium_types::CommitSeq;

use crate::engine::authority::AuthorityRepository;
use crate::engine::retention_projection::catch_up::{
    RetentionCatchUpReport, VerifiedRetentionPrefix,
};
use crate::{Error, Result};

use super::config::RetentionRuntimeConfig;

pub(in crate::engine) use cognivium_retention_runtime::RETENTION_ARTIFACT_INDEX_ID;

#[derive(Debug)]
pub(in crate::engine) struct OpenedRetentionCandidate {
    pub catalog_record: RetentionGenerationRecord,
    pub durable_head: CommitSeq,
    pub provider: Arc<dyn RetentionMutableProvider>,
    pub verification: RetentionVerificationReport,
    pub catch_up: RetentionCatchUpReport,
    pub(super) prefix: Option<VerifiedRetentionPrefix>,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn open_active_candidate(
    record: &RetentionGenerationRecord,
    durable_head: CommitSeq,
    artifact_store: &dyn ArtifactStore,
    repository: &dyn AuthorityRepository,
    registry: &RetentionFactoryRegistry,
    config: RetentionRuntimeConfig,
) -> Result<OpenedRetentionCandidate> {
    config.validate()?;
    let deadline = Deadline::after(config.timeout());
    let mut budget = ResourceBudget::new(
        config.open_candidate_budget,
        config.open_io_budget_bytes,
        deadline,
    );
    open_candidate(
        RetentionCandidateRequest {
            record,
            expected: RetentionOpenState::Active,
            durable_head,
            config,
        },
        artifact_store,
        repository,
        registry,
        &mut budget,
    )
}

pub(in crate::engine) struct RetentionCandidateRequest<'a> {
    pub record: &'a RetentionGenerationRecord,
    pub expected: RetentionOpenState,
    pub durable_head: CommitSeq,
    pub config: RetentionRuntimeConfig,
}

/// Opens an isolated candidate; never installs it or changes durable lifecycle.
/// All phases debit the caller's original ledger and absolute deadline.
pub(in crate::engine) fn open_candidate(
    request: RetentionCandidateRequest<'_>,
    artifact_store: &dyn ArtifactStore,
    repository: &dyn AuthorityRepository,
    registry: &RetentionFactoryRegistry,
    budget: &mut ResourceBudget,
) -> Result<OpenedRetentionCandidate> {
    let RetentionCandidateRequest {
        record,
        expected,
        durable_head,
        config,
    } = request;
    config.validate()?;
    record
        .validate_for_open(expected, durable_head)
        .map_err(runtime_error)?;
    budget.check_deadline().map_err(runtime_error)?;
    let deadline = budget.deadline();
    if budget.remaining_candidates() > config.open_candidate_budget
        || budget.remaining_io_bytes() > config.open_io_budget_bytes
        || deadline > Deadline::after(config.timeout())
    {
        return Err(Error::InvalidInput(
            "retention candidate budget exceeds its configured limits".into(),
        ));
    }
    let prepared = registry
        .prepare_open(RetentionOpenRequest {
            descriptor: &record.descriptor,
            provider_config: &record.provider_config,
            base_seq: record.watermark.base_seq,
            delta: config.delta(),
            deadline,
        })
        .map_err(runtime_error)?;
    let artifact_binding = record
        .artifact
        .as_ref()
        .ok_or_else(|| corrupt("retention candidate has no artifact binding"))?;
    let opened = prepared
        .open(
            artifact_store,
            RetentionArtifactOpenBinding {
                manifest_digest: &artifact_binding.manifest_digest,
                total_bytes: artifact_binding.total_bytes,
                authority: &artifact_binding.authority,
                verification: &artifact_binding.verification,
            },
            budget,
        )
        .map_err(runtime_error)?;
    let provider = opened.provider;
    let (catch_up, prefix) = VerifiedRetentionPrefix::verify(
        repository,
        &provider,
        registry.memory(),
        super::candidate::immutable_identity(record)?,
        &artifact_binding.authority,
        durable_head,
        config.catch_up(),
        budget,
    )?;
    if provider.watermark().delta_seq != durable_head {
        return Err(corrupt(
            "opened retention provider did not reach the fixed durable head",
        ));
    }
    Ok(OpenedRetentionCandidate {
        catalog_record: record.clone(),
        durable_head,
        provider,
        verification: opened.verification,
        catch_up,
        prefix: Some(prefix),
    })
}

pub(in crate::engine) fn runtime_error(error: StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else if error.retryable
        || matches!(
            error.code.as_str(),
            "BUDGET_EXCEEDED"
                | "ARTIFACT_MEMORY"
                | "DEVICE_IO_BACKPRESSURE"
                | "RETENTION_DELTA_LIMIT"
                | "RETENTION_CATCH_UP_LIMIT"
        )
    {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else {
        corrupt(format!("{}: {}", error.code, error.message))
    }
}

fn corrupt(reason: impl Into<String>) -> Error {
    Error::Corruption {
        offset: 0,
        reason: reason.into(),
    }
}
