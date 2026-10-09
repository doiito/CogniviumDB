//! Durable Retention Catalog event validation and replay.
//!
//! Runtime handles and volatile delta state deliberately do not live here.

use cognivium_retention_catalog::{
    RetentionActivation, RetentionCatalog, RetentionFailedDiscard, RetentionGenerationRecord,
    RetentionLifecycleState, RetentionReclamation,
};
use cognivium_types::{CommitSeq, Generation};

use super::{Result, integration_corruption};

pub(super) fn register(
    catalog: &RetentionCatalog,
    generation: &RetentionGenerationRecord,
    commit_seq: u64,
) -> Result<(String, u64)> {
    validate_build_prefix(generation, commit_seq)?;
    catalog
        .register(generation.clone())
        .map_err(integration_corruption)?;
    Ok(identity(generation.descriptor.generation))
}

pub(super) fn publish_ready(
    catalog: &RetentionCatalog,
    generation: &RetentionGenerationRecord,
    commit_seq: u64,
) -> Result<(String, u64)> {
    validate_ready_prefix(generation, commit_seq)?;
    let id = generation.descriptor.generation;
    match catalog.get(id).map_err(integration_corruption)? {
        None => catalog
            .publish_ready(generation.clone())
            .map_err(integration_corruption)?,
        Some(building) => {
            if building.state != RetentionLifecycleState::Building
                || building.descriptor != generation.descriptor
                || building.provider_config != generation.provider_config
                || building.target_seq != generation.target_seq
            {
                return Err(corruption(
                    "ready retention generation changed its frozen build identity",
                ));
            }
            let artifact = generation.artifact.clone().ok_or_else(|| {
                corruption("ready retention generation does not carry an artifact")
            })?;
            catalog
                .mark_ready(id, generation.watermark, artifact)
                .map_err(integration_corruption)?;
            if catalog.get(id).map_err(integration_corruption)?.as_ref() != Some(generation) {
                return Err(corruption(
                    "ready retention event disagrees with the catalog transition",
                ));
            }
        }
    }
    Ok(identity(id))
}

pub(super) fn fail(
    catalog: &RetentionCatalog,
    generation: u64,
    failure_code: &str,
) -> Result<(String, u64)> {
    let generation = Generation(generation);
    catalog
        .mark_failed(generation, failure_code)
        .map_err(integration_corruption)?;
    let failed = catalog
        .get(generation)
        .map_err(integration_corruption)?
        .ok_or_else(|| corruption("failed retention generation disappeared"))?;
    if failed.state != RetentionLifecycleState::Failed
        || failed.failure_code.as_deref() != Some(failure_code)
    {
        return Err(corruption(
            "failed retention event disagrees with the catalog transition",
        ));
    }
    Ok(identity(generation))
}

pub(super) fn activate(
    catalog: &RetentionCatalog,
    activation: &RetentionActivation,
    commit_seq: u64,
) -> Result<(String, u64)> {
    validate_activation_commit(activation, commit_seq)?;
    let actual = catalog
        .activate(
            activation.current,
            activation.previous,
            CommitSeq(commit_seq),
            activation.verified_through,
        )
        .map_err(integration_corruption)?;
    if actual != *activation {
        return Err(corruption(
            "retention activation payload disagrees with the catalog transition",
        ));
    }
    Ok(identity(activation.current))
}

pub(super) fn rollback(
    catalog: &RetentionCatalog,
    activation: &RetentionActivation,
    commit_seq: u64,
) -> Result<(String, u64)> {
    validate_activation_commit(activation, commit_seq)?;
    let previous = activation.previous.ok_or_else(|| {
        corruption("retention rollback must declare the previous active generation")
    })?;
    let actual = catalog
        .rollback(
            activation.current,
            previous,
            CommitSeq(commit_seq),
            activation.verified_through,
        )
        .map_err(integration_corruption)?;
    if actual != *activation {
        return Err(corruption(
            "retention rollback payload disagrees with the catalog transition",
        ));
    }
    Ok(identity(activation.current))
}

pub(super) fn reclaim(
    catalog: &RetentionCatalog,
    reclamation: &RetentionReclamation,
    commit_seq: u64,
) -> Result<(String, u64)> {
    reclamation.validate().map_err(integration_corruption)?;
    if reclamation.commit_seq != CommitSeq(commit_seq) {
        return Err(corruption(
            "retention reclamation commit disagrees with the durable record",
        ));
    }
    let actual = catalog
        .reclaim(&reclamation.generations, reclamation.commit_seq)
        .map_err(integration_corruption)?;
    if actual != *reclamation {
        return Err(corruption(
            "retention reclamation payload disagrees with the catalog transition",
        ));
    }
    Ok((
        "retention-reclamation".into(),
        u64::try_from(reclamation.generations.len()).unwrap_or(u64::MAX),
    ))
}

/// Caller holds the database commit gate; no storage preparation or WAL append
/// may precede this borrowed terminal-transition preflight.
pub(super) fn preflight_terminal_transition(
    catalog: &RetentionCatalog,
    operation: &crate::model::IntegrationOperation,
    commit_seq: u64,
) -> Result<()> {
    use crate::model::IntegrationOperation;
    match operation {
        IntegrationOperation::ReclaimRetentionGenerations { reclamation } => {
            if reclamation.commit_seq != CommitSeq(commit_seq) {
                return Err(corruption(
                    "retention reclamation commit differs from next durable sequence",
                ));
            }
            catalog
                .validate_reclamation(reclamation)
                .map_err(integration_corruption)
        }
        IntegrationOperation::DiscardFailedRetentionGenerations { discard } => {
            if discard.commit_seq != CommitSeq(commit_seq) {
                return Err(corruption(
                    "failed retention discard commit differs from next durable sequence",
                ));
            }
            catalog
                .validate_failed_discard(discard)
                .map_err(integration_corruption)
        }
        _ => Ok(()),
    }
}

pub(super) fn discard_failed(
    catalog: &RetentionCatalog,
    discard: &RetentionFailedDiscard,
    commit_seq: u64,
) -> Result<(String, u64)> {
    discard.validate().map_err(integration_corruption)?;
    if discard.commit_seq != CommitSeq(commit_seq) {
        return Err(corruption(
            "failed retention discard commit differs from durable record",
        ));
    }
    let actual = catalog
        .discard_failed(&discard.generations, discard.commit_seq)
        .map_err(integration_corruption)?;
    if actual != *discard {
        return Err(corruption(
            "failed retention discard payload differs from transition",
        ));
    }
    Ok((
        "retention-failed-discard".into(),
        u64::try_from(discard.generations.len()).unwrap_or(u64::MAX),
    ))
}

fn validate_build_prefix(generation: &RetentionGenerationRecord, commit_seq: u64) -> Result<()> {
    if generation.state != RetentionLifecycleState::Building
        || commit_seq == 0
        || generation.target_seq.0 >= commit_seq
    {
        return Err(corruption(
            "building retention target is not an older durable prefix",
        ));
    }
    Ok(())
}

fn validate_ready_prefix(generation: &RetentionGenerationRecord, commit_seq: u64) -> Result<()> {
    if generation.state != RetentionLifecycleState::Ready
        || commit_seq == 0
        || generation.target_seq.0 >= commit_seq
        || generation.watermark.delta_seq.0 >= commit_seq
    {
        return Err(corruption(
            "ready retention coverage is not an older durable prefix",
        ));
    }
    Ok(())
}

fn validate_activation_commit(activation: &RetentionActivation, commit_seq: u64) -> Result<()> {
    if activation.commit_seq != CommitSeq(commit_seq)
        || activation.verified_through != CommitSeq(commit_seq)
    {
        return Err(corruption(
            "retention activation certification disagrees with the durable record",
        ));
    }
    Ok(())
}

fn identity(generation: Generation) -> (String, u64) {
    (
        format!("retention-generation:{}", generation.0),
        generation.0,
    )
}

fn corruption(message: impl Into<String>) -> super::Error {
    super::corrupt_message(message)
}

pub(super) fn catalog_error(error: cognivium_common::StableError) -> super::Error {
    if error.retryable {
        super::Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else {
        integration_corruption(error)
    }
}
