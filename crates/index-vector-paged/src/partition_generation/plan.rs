use cognivium_common::Result;
use cognivium_index_api::ArtifactWorkspacePlan;
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add};
use cognivium_page_codec::PageCodecRuntime;

use crate::partition_data::{
    Fp32RoutePipelinePlan, PARTITION_DATA_FILE_HEADER_BYTES, PartitionDataBuildPlan,
    PartitionDataRepresentation,
};
use crate::partition_directory::{
    PartitionDirectoryBuildPlan, PartitionDirectoryBuildShape, PartitionDirectoryFileIdentity,
    plan_partition_directory_build,
};
use crate::partition_model::PartitionModelFilePlan;
use crate::partition_quantization_model::PartitionQuantizationModelFilePlan;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionedGenerationPlan {
    pub model: PartitionModelFilePlan,
    pub quantization_model: PartitionQuantizationModelFilePlan,
    pub fp32_route: Fp32RoutePipelinePlan,
    pub quantized: PartitionDataBuildPlan,
    pub directory_identity: PartitionDirectoryFileIdentity,
    pub directory: PartitionDirectoryBuildPlan,
    pub workspace: ArtifactWorkspacePlan,
    pub memory: IndexMemoryEstimate,
}

impl PartitionedGenerationPlan {
    pub fn validate_with_runtime(&self, codecs: &PageCodecRuntime) -> Result<()> {
        let rebuilt = plan_partitioned_generation(
            self.model.clone(),
            self.quantization_model.clone(),
            self.fp32_route.clone(),
            self.quantized.clone(),
            self.directory.maximum_node_bytes as usize,
            codecs,
        )?;
        if *self != rebuilt {
            return Err(super::contract(
                "partitioned generation plan is not canonical",
            ));
        }
        Ok(())
    }
}

pub fn plan_partitioned_generation(
    model: PartitionModelFilePlan,
    quantization_model: PartitionQuantizationModelFilePlan,
    fp32_route: Fp32RoutePipelinePlan,
    quantized: PartitionDataBuildPlan,
    maximum_directory_node_bytes: usize,
    codecs: &PageCodecRuntime,
) -> Result<PartitionedGenerationPlan> {
    model.validate()?;
    quantization_model.validate()?;
    fp32_route.validate()?;
    fp32_route.composite.fp32.validate_with_runtime(codecs)?;
    quantized.validate_with_runtime(codecs)?;
    let fp32 = &fp32_route.composite.fp32;
    if fp32.config.page.representation != PartitionDataRepresentation::Fp32Authority
        || quantized.config.page.representation != PartitionDataRepresentation::QuantizedCandidate
        || fp32.config.page.dimension != quantized.config.page.dimension
        || fp32.config.page.partition_count != quantized.config.page.partition_count
        || fp32.config.page.dimension != model.spec.dimension
        || fp32.config.page.partition_count != model.spec.partition_count
        || model.shape.dimension != model.spec.dimension
        || model.shape.partition_count != model.spec.partition_count
        || fp32.config.partition_model_digest != model.summary.file_digest
        || fp32.config.partition_model_digest != quantized.config.partition_model_digest
        || quantization_model.spec.dimension != quantized.config.page.dimension
        || quantization_model.shape.dimension != quantized.config.page.dimension
        || quantization_model.code_shape.code_bytes_per_vector
            != quantized.config.page.representation_bytes
        || quantization_model.file.digest
            != cognivium_common::Digest::from_blake3_bytes(
                quantized.config.representation_model_digest,
            )
        || fp32.identity.locality_layout_digest != quantized.identity.locality_layout_digest
        || fp32.shape.record_count != quantized.shape.record_count
        || fp32.shape.tenant_count != quantized.shape.tenant_count
        || fp32.shape.nonempty_partition_count != quantized.shape.nonempty_partition_count
        || fp32.shape.maximum_tenant_bytes != quantized.shape.maximum_tenant_bytes
        || fp32.shape.maximum_resource_id_bytes != quantized.shape.maximum_resource_id_bytes
    {
        return Err(super::contract(
            "FP32 and quantized generation plans do not describe the same locality stream",
        ));
    }
    let directory_identity = PartitionDirectoryFileIdentity {
        partition_count: fp32.config.page.partition_count,
        fp32_data_header_bytes: PARTITION_DATA_FILE_HEADER_BYTES as u32,
        quant_data_header_bytes: PARTITION_DATA_FILE_HEADER_BYTES as u32,
        fp32_data_file_bytes: fp32.final_bytes,
        quant_data_file_bytes: quantized.final_bytes,
        partition_model_digest: fp32.config.partition_model_digest,
        quantization_model_digest: quantized.config.representation_model_digest,
        locality_layout_digest: fp32.identity.locality_layout_digest,
    };
    let directory_shape = PartitionDirectoryBuildShape {
        entry_count: fp32.shape.nonempty_partition_count,
        tenant_count: fp32.shape.tenant_count,
        total_record_count: fp32.shape.record_count,
        maximum_tenant_bytes: fp32.shape.maximum_tenant_bytes,
    };
    let directory = plan_partition_directory_build(directory_shape, maximum_directory_node_bytes)?;

    let point_route_final = fp32_route.point_route.tree.final_bytes_upper_bound;
    let maximum_final_bytes = checked_add(
        checked_add(
            checked_add(
                checked_add(model.summary.file_bytes, fp32.final_bytes)?,
                point_route_final,
            )?,
            checked_add(quantization_model.file.bytes, quantized.final_bytes)?,
        )?,
        directory.final_bytes_upper_bound,
    )?;
    let maximum_scratch_bytes = fp32_route
        .workspace
        .maximum_scratch_bytes
        .max(directory.final_bytes_upper_bound);
    let maximum_scratch_entries = fp32_route.workspace.maximum_scratch_entries.max(1);
    let directory_copy_stage = checked_add(maximum_final_bytes, directory.final_bytes_upper_bound)?;
    let fp32_route_stage = checked_add(
        checked_add(model.summary.file_bytes, quantization_model.file.bytes)?,
        fp32_route.workspace.maximum_workspace_bytes,
    )?;
    let maximum_workspace_bytes = fp32_route
        .workspace
        .maximum_workspace_bytes
        .max(fp32_route_stage)
        .max(directory_copy_stage);
    let workspace = ArtifactWorkspacePlan {
        maximum_scratch_bytes,
        maximum_workspace_bytes,
        maximum_scratch_entries,
        maximum_final_bytes,
        final_file_count: 6,
    }
    .validate()?;
    let directory_stage_memory = checked_add(
        checked_add(fp32.memory.peak_bytes, quantized.memory.peak_bytes)?,
        directory.memory.peak_bytes,
    )?;
    let retained = checked_add(
        model.memory.retained_bytes,
        quantization_model.memory.retained_bytes,
    )?;
    let quantization_model_transient = quantization_model
        .memory
        .peak_bytes
        .checked_sub(quantization_model.memory.retained_bytes)
        .ok_or_else(|| super::limit("quantization model transient memory underflows"))?;
    let generation_stage_peak = fp32_route
        .memory
        .peak_bytes
        .max(quantized.memory.peak_bytes)
        .max(directory_stage_memory)
        .max(quantization_model_transient);
    let memory = IndexMemoryEstimate::new(
        model
            .memory
            .peak_bytes
            .max(checked_add(retained, generation_stage_peak)?),
        retained,
    )?;
    Ok(PartitionedGenerationPlan {
        model,
        quantization_model,
        fp32_route,
        quantized,
        directory_identity,
        directory,
        workspace,
        memory,
    })
}
