use cognivium_common::{ResourceBudget, Result};
use cognivium_index_api::ArtifactByteSource;
use cognivium_index_api::partitioning::{VectorPartitionModel, VectorPartitionerRegistry};

use crate::partition_model::{
    PartitionModelFilePlan, PartitionModelFileSummary, inspect_partition_model_file,
    verify_partition_model_source,
};

use super::{corrupt, limit};

pub(super) struct OpenedScrubModel {
    pub model: Box<dyn VectorPartitionModel>,
    pub summary: PartitionModelFileSummary,
    pub checked_bytes: u64,
}

pub(super) fn verify_and_open_model_self_describing(
    source: &dyn ArtifactByteSource,
    registry: &VectorPartitionerRegistry,
    maximum_file_bytes: u64,
    maximum_resident_bytes: u64,
    budget: &mut ResourceBudget,
) -> Result<OpenedScrubModel> {
    let file_bytes = source.len();
    if file_bytes == 0 || file_bytes > maximum_file_bytes {
        return Err(limit("partition model file exceeds the scrub limit"));
    }
    let length = usize::try_from(file_bytes)
        .map_err(|_| limit("partition model file exceeds address space"))?;
    budget.ensure_io(file_bytes)?;
    budget.consume_io(file_bytes)?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| limit("partition model file allocation failed"))?;
    bytes.resize(length, 0);
    source
        .read_exact_at(0, &mut bytes)
        .map_err(|error| super::source_io("partition model file", error))?;
    let view = inspect_partition_model_file(&bytes)?;
    let partitioner = registry.partitioner(&view.identity.provider_id)?;
    let capabilities = partitioner.capabilities().validate()?;
    if partitioner.identity() != &view.identity
        || !capabilities.supports(view.spec.metric)
        || capabilities.locality_key_bytes as usize
            != cognivium_index_api::partitioning::LocalityKey::BYTES
    {
        return Err(corrupt(
            "partition model registry identity or capabilities disagree with the file",
        ));
    }
    partitioner.validate(&view.spec)?;
    if partitioner.inspect_model(&view.spec, view.artifact)? != view.shape {
        return Err(corrupt(
            "partition model provider inspection disagrees with the file shape",
        ));
    }
    let declared = partitioner
        .open_model_memory(&view.spec, view.artifact)?
        .validate()?;
    if declared.peak_bytes > maximum_resident_bytes
        || declared.retained_bytes > maximum_resident_bytes
    {
        return Err(limit(
            "partition model declared open memory exceeds the scrub limit",
        ));
    }
    let model = partitioner.open_model(&view.spec, view.artifact)?;
    model.verify()?;
    if model.identity() != &view.identity
        || model.spec() != &view.spec
        || model.shape() != &view.shape
        || model.resident_memory_bytes()? > maximum_resident_bytes
    {
        return Err(corrupt(
            "opened partition model disagrees with its self-described file",
        ));
    }
    Ok(OpenedScrubModel {
        model,
        summary: view.summary.clone(),
        checked_bytes: file_bytes,
    })
}

pub(super) fn verify_and_open_model(
    source: &dyn ArtifactByteSource,
    plan: &PartitionModelFilePlan,
    registry: &VectorPartitionerRegistry,
    maximum_resident_bytes: u64,
    budget: &mut ResourceBudget,
) -> Result<OpenedScrubModel> {
    budget.ensure_io(
        plan.summary
            .file_bytes
            .checked_add(plan.summary.artifact_bytes)
            .ok_or_else(|| limit("partition model scrub I/O bytes overflow"))?,
    )?;
    budget.consume_io(plan.summary.file_bytes)?;
    verify_partition_model_source(
        source,
        &plan.identity,
        &plan.spec,
        &plan.shape,
        &plan.summary,
    )?;

    let artifact_bytes = usize::try_from(plan.summary.artifact_bytes)
        .map_err(|_| limit("partition model artifact exceeds address space"))?;
    let mut artifact = Vec::new();
    artifact
        .try_reserve_exact(artifact_bytes)
        .map_err(|_| limit("partition model scrub artifact allocation failed"))?;
    artifact.resize(artifact_bytes, 0);
    budget.consume_io(plan.summary.artifact_bytes)?;
    source
        .read_exact_at(plan.summary.artifact_offset, &mut artifact)
        .map_err(|error| super::source_io("partition model artifact", error))?;

    let partitioner = registry.partitioner(&plan.identity.provider_id)?;
    let capabilities = partitioner.capabilities().validate()?;
    if partitioner.identity() != &plan.identity
        || !capabilities.supports(plan.spec.metric)
        || capabilities.locality_key_bytes as usize
            != cognivium_index_api::partitioning::LocalityKey::BYTES
    {
        return Err(corrupt(
            "partition model registry identity or capabilities disagree with the file",
        ));
    }
    partitioner.validate(&plan.spec)?;
    if partitioner.inspect_model(&plan.spec, &artifact)? != plan.shape {
        return Err(corrupt(
            "partition model provider inspection disagrees with the file shape",
        ));
    }
    let declared_memory = partitioner
        .open_model_memory(&plan.spec, &artifact)?
        .validate()?;
    if declared_memory.peak_bytes > maximum_resident_bytes
        || declared_memory.retained_bytes > maximum_resident_bytes
    {
        return Err(limit(
            "partition model declared open memory exceeds the scrub plan",
        ));
    }
    let model = partitioner.open_model(&plan.spec, &artifact)?;
    model.verify()?;
    if model.identity() != &plan.identity
        || model.spec() != &plan.spec
        || model.shape() != &plan.shape
        || model.resident_memory_bytes()? > maximum_resident_bytes
    {
        return Err(corrupt(
            "opened partition model disagrees with its registry or scrub plan",
        ));
    }
    Ok(OpenedScrubModel {
        model,
        summary: plan.summary.clone(),
        checked_bytes: plan.summary.file_bytes + plan.summary.artifact_bytes,
    })
}
