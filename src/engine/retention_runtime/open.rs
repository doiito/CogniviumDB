use std::sync::Arc;

use cognivium_common::{Deadline, MemoryReservation, ResourceBudget, StableError};
use cognivium_index_api::ArtifactStore;
use cognivium_index_artifact_local::EncryptedLocalArtifactStore;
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
    // Free the owned record/provider before refunding its original sponsor.
    pub(super) catalog_memory: MemoryReservation,
}

#[derive(Clone, Copy)]
enum ArtifactSource<'a> {
    Plain(&'a dyn ArtifactStore),
    Encrypted(&'a EncryptedLocalArtifactStore),
}

pub(super) fn open_encrypted_active_candidate(
    record: &RetentionGenerationRecord,
    durable_head: CommitSeq,
    store: &EncryptedLocalArtifactStore,
    repository: &dyn AuthorityRepository,
    registry: &RetentionFactoryRegistry,
    config: RetentionRuntimeConfig,
    deadline: Deadline,
) -> Result<OpenedRetentionCandidate> {
    let mut budget = ResourceBudget::new(
        config.open_candidate_budget,
        config.open_io_budget_bytes,
        deadline,
    );
    open_candidate_from_source(
        RetentionCandidateRequest {
            record,
            expected: RetentionOpenState::Active,
            durable_head,
            config,
        },
        ArtifactSource::Encrypted(store),
        repository,
        registry,
        &mut budget,
    )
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
    open_candidate_from_source(
        request,
        ArtifactSource::Plain(artifact_store),
        repository,
        registry,
        budget,
    )
}

pub(in crate::engine) fn open_encrypted_candidate(
    request: RetentionCandidateRequest<'_>,
    artifact_store: &EncryptedLocalArtifactStore,
    repository: &dyn AuthorityRepository,
    registry: &RetentionFactoryRegistry,
    budget: &mut ResourceBudget,
) -> Result<OpenedRetentionCandidate> {
    open_candidate_from_source(
        request,
        ArtifactSource::Encrypted(artifact_store),
        repository,
        registry,
        budget,
    )
}

fn open_candidate_from_source(
    request: RetentionCandidateRequest<'_>,
    source: ArtifactSource<'_>,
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
    let artifact_binding = record
        .artifact
        .as_ref()
        .ok_or_else(|| corrupt("retention candidate has no artifact binding"))?;
    match source {
        ArtifactSource::Plain(_) => artifact_binding
            .require_plaintext()
            .map_err(runtime_error)?,
        ArtifactSource::Encrypted(_) => artifact_binding
            .encryption
            .as_ref()
            .ok_or_else(|| corrupt("encrypted retention has no authenticated physical binding"))?
            .validate()
            .map_err(runtime_error)?,
    }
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
    let catalog_memory = registry
        .memory()
        .reserve(record.clone_admission_bytes().map_err(runtime_error)?)
        .map_err(runtime_error)?;
    let prepared = registry
        .prepare_open(RetentionOpenRequest {
            descriptor: &record.descriptor,
            provider_config: &record.provider_config,
            base_seq: record.watermark.base_seq,
            delta: config.delta(),
            deadline,
        })
        .map_err(runtime_error)?;
    let binding = RetentionArtifactOpenBinding {
        manifest_digest: &artifact_binding.manifest_digest,
        total_bytes: artifact_binding.total_bytes,
        authority: &artifact_binding.authority,
        verification: &artifact_binding.verification,
    };
    let opened = match source {
        ArtifactSource::Plain(store) => prepared.open(store, binding, budget),
        ArtifactSource::Encrypted(store) => {
            let physical = super::encrypted_artifact_binding(artifact_binding, registry.memory())?;
            prepared.open_with_range_loader(binding, budget, |key, _, work| {
                store.open_range_bound_until(key, &physical, work.deadline())
            })
        }
    }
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
        catalog_memory,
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
