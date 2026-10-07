use std::sync::Arc;

use cognivium_common::{Deadline, ResourceBudget, StableError};
use cognivium_index_api::{ArtifactKey, ArtifactStore};
use cognivium_retention_api::delta::RetentionMutableProvider;
use cognivium_retention_api::{RetentionProvider, RetentionVerificationReport};
use cognivium_retention_catalog::{RetentionGenerationRecord, RetentionLifecycleState};
use cognivium_retention_paged::delta::RetentionDeltaStore;
use cognivium_retention_paged::provider::{
    PagedRetentionOverlayProvider, PagedRetentionProvider, PagedRetentionResources,
    plan_paged_retention_open,
};
use cognivium_types::{CommitSeq, IndexId};

use crate::engine::authority::AuthorityRepository;
use crate::engine::retention_projection::catch_up::{
    RetentionCatchUpReport, catch_up_retention_delta,
};
use crate::{Error, Result};

use super::config::RetentionRuntimeConfig;

pub(in crate::engine) const RETENTION_ARTIFACT_INDEX_ID: &str = "retention";

#[derive(Debug)]
pub(super) struct OpenedRetentionCandidate {
    pub catalog_record: RetentionGenerationRecord,
    pub durable_head: CommitSeq,
    pub provider: Arc<PagedRetentionOverlayProvider>,
    pub verification: RetentionVerificationReport,
    pub catch_up: RetentionCatchUpReport,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn open_active_candidate(
    record: &RetentionGenerationRecord,
    durable_head: CommitSeq,
    artifact_store: &dyn ArtifactStore,
    repository: &dyn AuthorityRepository,
    resources: &PagedRetentionResources,
    config: RetentionRuntimeConfig,
) -> Result<OpenedRetentionCandidate> {
    config.validate()?;
    validate_active_record(record, durable_head)?;

    // This phase is deliberately before ArtifactStore::open_range. It binds
    // the durable bytes and proves every configured codec/memory bound without
    // causing manifest or payload I/O.
    let plan = plan_paged_retention_open(
        &record.descriptor,
        &record.provider_config,
        resources.codecs(),
    )
    .map_err(runtime_error)?;
    admit_memory(plan.memory.open_peak_bytes, resources)?;
    admit_memory(plan.memory.operation_peak_bytes, resources)?;

    let artifact_binding = record
        .artifact
        .as_ref()
        .ok_or_else(|| corrupt("active retention generation has no artifact binding"))?;
    let key = ArtifactKey {
        index_id: IndexId::parse(RETENTION_ARTIFACT_INDEX_ID).map_err(runtime_error)?,
        generation: record.descriptor.generation,
    };
    let artifact = artifact_store
        .open_range(&key, &artifact_binding.manifest_digest)
        .map_err(runtime_error)?;
    if artifact.manifest.manifest_digest != artifact_binding.manifest_digest
        || artifact.manifest.body.total_bytes != artifact_binding.total_bytes
        || artifact.manifest.body.seed.key != key
    {
        return Err(corrupt(
            "retention artifact manifest disagrees with its durable catalog binding",
        ));
    }

    let deadline = Deadline::after(config.timeout());
    let mut budget = ResourceBudget::new(
        config.open_candidate_budget,
        config.open_io_budget_bytes,
        deadline,
    );
    let base = Arc::new(
        PagedRetentionProvider::open(
            record.descriptor.clone(),
            artifact,
            plan.config,
            resources.clone(),
            &mut budget,
        )
        .map_err(runtime_error)?,
    );
    let delta = Arc::new(
        RetentionDeltaStore::new(
            record.watermark.base_seq,
            config.delta(),
            resources.memory(),
        )
        .map_err(runtime_error)?,
    );
    let opened = PagedRetentionOverlayProvider::open_with_report(base, delta, &mut budget)
        .map_err(runtime_error)?;
    if !verification_dominates(&opened.base_verification, &artifact_binding.verification) {
        return Err(corrupt(
            "runtime retention scrub does not reproduce the catalog verification proof",
        ));
    }
    let provider = Arc::new(opened.provider);
    let catch_up = catch_up_retention_delta(
        repository,
        provider.delta_target(),
        resources.memory(),
        &artifact_binding.authority,
        durable_head,
        config.catch_up(),
        deadline,
        &mut budget,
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
        verification: opened.base_verification,
        catch_up,
    })
}

fn validate_active_record(
    record: &RetentionGenerationRecord,
    durable_head: CommitSeq,
) -> Result<()> {
    if record.state != RetentionLifecycleState::Active
        || record.activated_at.is_none()
        || record.activated_at != Some(record.watermark.delta_seq)
        || record.watermark.base_seq != record.target_seq
        || record.watermark.delta_seq > durable_head
    {
        return Err(corrupt(
            "retention runtime requires one fully activated catalog generation not ahead of durable head",
        ));
    }
    Ok(())
}

fn verification_dominates(
    actual: &RetentionVerificationReport,
    published: &RetentionVerificationReport,
) -> bool {
    actual.full_artifact
        && published.full_artifact
        && actual.checked_artifacts >= published.checked_artifacts
        && actual.checked_dependencies >= published.checked_dependencies
        && actual.checked_pages >= published.checked_pages
        && actual.checked_bytes >= published.checked_bytes
}

fn admit_memory(bytes: u64, resources: &PagedRetentionResources) -> Result<()> {
    let limit = u64::try_from(resources.memory().usage().limit).unwrap_or(u64::MAX);
    if bytes == 0 || bytes > limit {
        return Err(Error::Backpressure {
            code: "RETENTION_RUNTIME_MEMORY".into(),
            message: format!(
                "retention runtime requires {bytes} bytes but its shared hard limit is {limit}"
            ),
        });
    }
    Ok(())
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
