use cognivium_common::{ResourceBudget, Result};
use cognivium_index_api::ArtifactByteSource;
use cognivium_index_api::quantization::VectorQuantizationSpec;
use cognivium_index_api::segmented_quantization::{
    SegmentedVectorQuantizationModel, SegmentedVectorQuantizerRegistry,
};
use cognivium_types::ProviderId;

use crate::partition_quantization_model::PartitionQuantizationModelFilePlan;

use super::{corrupt, limit};

pub(super) struct OpenedScrubQuantizationModel {
    pub model: Box<dyn SegmentedVectorQuantizationModel>,
    pub checked_bytes: u64,
}

pub(super) fn verify_and_open_quantization_model_self_describing(
    source: &dyn ArtifactByteSource,
    provider: &ProviderId,
    spec: VectorQuantizationSpec,
    registry: &SegmentedVectorQuantizerRegistry,
    maximum_file_bytes: u64,
    maximum_resident_bytes: u64,
    budget: &mut ResourceBudget,
) -> Result<OpenedScrubQuantizationModel> {
    let file_bytes = source.len();
    if file_bytes == 0 || file_bytes > maximum_file_bytes {
        return Err(limit(
            "partition quantization model file exceeds the scrub limit",
        ));
    }
    let length = usize::try_from(file_bytes)
        .map_err(|_| limit("partition quantization model exceeds address space"))?;
    budget.ensure_io(file_bytes)?;
    budget.consume_io(file_bytes)?;
    let mut artifact = Vec::new();
    artifact
        .try_reserve_exact(length)
        .map_err(|_| limit("partition quantization model allocation failed"))?;
    artifact.resize(length, 0);
    source
        .read_exact_at(0, &mut artifact)
        .map_err(|error| super::source_io("partition quantization model artifact", error))?;
    let quantizer = registry.quantizer(provider)?;
    let capabilities = quantizer.capabilities().validate()?;
    if &quantizer.identity().provider_id != provider
        || !capabilities.portable_artifact
        || !capabilities.supports(spec.metric)
    {
        return Err(corrupt(
            "quantization registry identity or capabilities disagree with config",
        ));
    }
    quantizer.validate(spec)?;
    let shape = quantizer.inspect_model(spec, &artifact)?;
    let declared = quantizer.open_model_memory(spec, &artifact)?.validate()?;
    if declared.peak_bytes > maximum_resident_bytes
        || declared.retained_bytes > maximum_resident_bytes
    {
        return Err(limit(
            "quantization model declared memory exceeds the scrub limit",
        ));
    }
    let model = quantizer.open_model(spec, &artifact)?;
    model.verify()?;
    let codes = model
        .fixed_width_codes()
        .ok_or_else(|| corrupt("opened quantization model has no fixed-width code port"))?;
    if model.identity() != quantizer.identity()
        || model.spec() != spec
        || model.shape() != &shape
        || codes.code_shape()?.model_digest != shape.model_digest
        || model.resident_memory_bytes()? > maximum_resident_bytes
    {
        return Err(corrupt(
            "opened quantization model disagrees with its config or artifact",
        ));
    }
    Ok(OpenedScrubQuantizationModel {
        model,
        checked_bytes: file_bytes,
    })
}

pub(super) fn verify_and_open_quantization_model(
    source: &dyn ArtifactByteSource,
    plan: &PartitionQuantizationModelFilePlan,
    registry: &SegmentedVectorQuantizerRegistry,
    budget: &mut ResourceBudget,
) -> Result<OpenedScrubQuantizationModel> {
    plan.validate()?;
    if source.len() != plan.file.bytes {
        return Err(corrupt(
            "partition quantization model source length changed",
        ));
    }
    budget.ensure_io(plan.file.bytes)?;
    let length = usize::try_from(plan.file.bytes)
        .map_err(|_| limit("partition quantization model exceeds address space"))?;
    let mut artifact = Vec::new();
    artifact
        .try_reserve_exact(length)
        .map_err(|_| limit("partition quantization model allocation failed"))?;
    artifact.resize(length, 0);
    budget.consume_io(plan.file.bytes)?;
    source
        .read_exact_at(0, &mut artifact)
        .map_err(|error| super::source_io("partition quantization model artifact", error))?;
    if cognivium_common::Digest::blake3(&artifact) != plan.file.digest {
        return Err(corrupt(
            "partition quantization model artifact digest changed",
        ));
    }

    let quantizer = registry.quantizer(&plan.identity.provider_id)?;
    let capabilities = quantizer.capabilities().validate()?;
    if quantizer.identity() != &plan.identity
        || !capabilities.portable_artifact
        || !capabilities.supports(plan.spec.metric)
    {
        return Err(corrupt(
            "quantization registry identity or capabilities disagree with the plan",
        ));
    }
    quantizer.validate(plan.spec)?;
    if quantizer.inspect_model(plan.spec, &artifact)? != plan.shape {
        return Err(corrupt(
            "quantization provider inspection disagrees with the plan",
        ));
    }
    let declared = quantizer
        .open_model_memory(plan.spec, &artifact)?
        .validate()?;
    if declared.peak_bytes > plan.maximum_model_resident_bytes
        || declared.retained_bytes > plan.maximum_model_resident_bytes
    {
        return Err(limit(
            "quantization model declared memory exceeds the scrub plan",
        ));
    }
    let model = quantizer.open_model(plan.spec, &artifact)?;
    model.verify()?;
    let codes = model
        .fixed_width_codes()
        .ok_or_else(|| corrupt("opened quantization model has no fixed-width code port"))?;
    if model.identity() != &plan.identity
        || model.spec() != plan.spec
        || model.shape() != &plan.shape
        || codes.code_shape()? != plan.code_shape
        || model.resident_memory_bytes()? > plan.maximum_model_resident_bytes
    {
        return Err(corrupt(
            "opened quantization model disagrees with its registry or scrub plan",
        ));
    }
    Ok(OpenedScrubQuantizationModel {
        model,
        checked_bytes: plan.file.bytes,
    })
}
