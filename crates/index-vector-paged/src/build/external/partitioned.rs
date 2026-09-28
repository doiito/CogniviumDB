//! Format 1.3 producer adapter from the deduplicated authority run to the
//! canonical six-file partitioned generation pipeline.

use std::sync::Arc;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result, StableError};
use cognivium_external_sort::SortPlan;
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add, checked_mul};
use cognivium_index_api::partitioning::VectorPartitionModel;
use cognivium_index_api::quantization::VectorQuantizationInput;
use cognivium_index_api::segmented_quantization::ReplayableVectorSource;
use cognivium_index_api::{ArtifactBuildWorkspace, ArtifactByteSource, ExternalBuildPlan};
use cognivium_page_codec::PageCodecKey;
use cognivium_types::{ResourceId, TenantId};

use super::merge::MergeResult;
use super::plan::{partition_locality_sort_policy, point_route_sort_policy};
use super::run::{RunReader, RunSpec};
use super::workspace::TrackedWorkspace;
use crate::partition_data::{
    PARTITION_FP32_DATA_FILE_NAME, PARTITION_POINT_ROUTE_FILE_NAME,
    PARTITION_QUANTIZED_DATA_FILE_NAME, PartitionDataBuildConfig, PartitionDataPageIdentity,
    PartitionDataRepresentation, PartitionLocalityFp32DataFactory,
    PartitionLocalityQuantizedDataFactory, plan_fp32_route_composite, plan_fp32_route_pipeline,
    plan_partition_data_build,
};
use crate::partition_generation::{
    PARTITION_DIRECTORY_FILE_NAME, PartitionedGenerationBudgets, PartitionedGenerationFinalNames,
    PartitionedGenerationInputs, PartitionedGenerationPlan, build_partitioned_generation_finals,
    plan_partitioned_generation,
};
use crate::partition_locality::{
    PartitionLocalityAuthorityFactory, PartitionLocalityAuthorityRecord,
    PartitionLocalityAuthoritySource, PartitionLocalityIdentity, PartitionLocalityShape,
    assign_and_sort_partition_locality, plan_partition_model_training,
    profile_partition_locality_factory, train_partition_model_from_authority,
};
use crate::partition_model::{PARTITION_MODEL_FILE_NAME, PartitionModelFileEmitter};
use crate::partition_quantization_model::{
    PARTITION_QUANTIZATION_MODEL_FILE_NAME, PartitionQuantizationModelFileEmitter,
};
use crate::point_route::{
    PointRouteFileIdentity, PointRoutePipelineShape, plan_point_route_pipeline,
};
use crate::{PagedVectorConfig, PagedVectorResources};

#[derive(Debug)]
pub(crate) struct PartitionedBuildOutcome {
    pub(crate) records: u64,
}

pub(crate) fn emit_partitioned(
    config: &PagedVectorConfig,
    resources: &PagedVectorResources,
    workspace: &mut TrackedWorkspace<'_>,
    spec: RunSpec,
    merged: Option<MergeResult>,
    admitted: ExternalBuildPlan,
) -> Result<PartitionedBuildOutcome> {
    let partitioning = config
        .partitioning
        .as_ref()
        .ok_or_else(|| contract("format 1.3 partitioning configuration is missing"))?;
    let candidate = config
        .candidate_quantization
        .as_ref()
        .ok_or_else(|| contract("format 1.3 quantization configuration is missing"))?;
    let records = merged
        .as_ref()
        .map_or(0, |value| value.data_plan.record_count);
    let authority_scratch = merged.as_ref().map(|value| value.run.artifact.id);
    let authority_bytes = merged.as_ref().map_or(0, |value| value.run.artifact.bytes);
    let authority = FinalRunAuthorityFactory {
        source: merged
            .as_ref()
            .map(|value| value.run.artifact.source.clone()),
        spec,
    };
    let identity = PartitionLocalityIdentity {
        dimension: config.dimension,
        partition_count: partitioning.partition_count,
    };
    let authority_shape = profile_partition_locality_factory(&authority, identity)?;
    if authority_shape.record_count != records {
        return Err(corrupt(
            "deduplicated authority count changed before partition training",
        ));
    }

    let partitioner = resources
        .partitioners
        .partitioner(&partitioning.provider()?)?;
    let partition_spec = partitioning.spec(config);
    let partition_training =
        plan_partition_model_training(partitioner.as_ref(), partition_spec.clone(), records)?;
    ensure_memory("partition training", partition_training.memory, admitted)?;
    let trained_partition = train_partition_model_from_authority(
        &authority,
        partitioner.as_ref(),
        &partition_training,
    )?;
    if trained_partition.artifact.len() as u64 > partitioning.maximum_model_file_bytes {
        return Err(limit("partition model exceeds its configured file limit"));
    }
    let partition_artifact = Arc::new(trained_partition.artifact);
    let mut partition_emitter = PartitionModelFileEmitter::new(
        partitioner.identity().clone(),
        partition_spec.clone(),
        trained_partition.shape,
        partition_artifact.clone(),
    )?;
    let partition_model_plan = partition_emitter.plan()?;
    let partition_open = partitioner
        .open_model_memory(&partition_spec, partition_artifact.as_slice())?
        .validate()?;
    if partition_open.peak_bytes > partitioning.maximum_model_resident_bytes {
        return Err(limit(
            "partition model open memory exceeds its configured resident limit",
        ));
    }
    let partition_model = partitioner.open_model(&partition_spec, partition_artifact.as_slice())?;
    partition_model.verify()?;
    if partition_model.resident_memory_bytes()? > partitioning.maximum_model_resident_bytes {
        return Err(limit(
            "partition model resident memory exceeds its configured limit",
        ));
    }

    let quantizer = resources
        .segmented_quantizers
        .quantizer(&candidate.provider()?)?;
    let quantization_spec = candidate.spec(config);
    let quantization_input = VectorQuantizationInput {
        vector_count: records,
        vector_elements: checked_mul(records, u64::from(config.dimension))?,
    };
    let quantization_training = quantizer
        .train_memory(quantization_spec, quantization_input)?
        .validate()?;
    ensure_memory("quantization training", quantization_training, admitted)?;
    let mut quantization_source = AuthorityReplayVectorSource {
        factory: &authority,
        shape: quantization_input,
    };
    let quantization_artifact =
        Arc::new(quantizer.train_model(quantization_spec, &mut quantization_source)?);
    let quantization_shape =
        quantizer.inspect_model(quantization_spec, quantization_artifact.as_slice())?;
    if quantization_shape.training_vector_count != records
        || quantization_artifact.len() as u64 > candidate.maximum_model_file_bytes
    {
        return Err(limit(
            "quantization model shape or file size exceeds its frozen contract",
        ));
    }
    let mut quantization_emitter = PartitionQuantizationModelFileEmitter::new(
        quantizer.as_ref(),
        quantization_spec,
        quantization_artifact.clone(),
        candidate.maximum_model_resident_bytes,
    )?;
    let quantization_model_plan = quantization_emitter.plan();
    let quantization_model =
        quantizer.open_model(quantization_spec, quantization_artifact.as_slice())?;
    quantization_model.verify()?;
    let codes = quantization_model
        .fixed_width_codes()
        .ok_or_else(|| contract("format 1.3 quantizer has no fixed-width code port"))?;
    let code_shape = codes.code_shape()?.validate(quantization_spec)?;
    if code_shape.code_bytes_per_vector
        > quantizer.fixed_width_code_bytes_bound(quantization_spec)?
    {
        return Err(corrupt(
            "trained quantization code width exceeds its pre-build bound",
        ));
    }

    let exact_locality_sort = SortPlan::build(
        authority_shape.sort_source_shape()?,
        partition_locality_sort_policy(),
    )?;
    ensure_locality_admission(
        authority_bytes,
        &exact_locality_sort,
        partition_model.as_ref(),
        admitted,
    )?;
    let assignment_work = partitioner.assignment_candidate_work(&partition_spec)?;
    let assignment_candidates = usize::try_from(records)
        .ok()
        .and_then(|count| count.checked_mul(assignment_work))
        .ok_or_else(|| limit("partition assignment candidate budget exceeds address space"))?;
    let mut assignment_budget =
        ResourceBudget::new(assignment_candidates, 0, Deadline::unbounded());
    let locality = assign_and_sort_partition_locality(
        &authority,
        partition_model.as_ref(),
        &mut assignment_budget,
        workspace,
        partition_locality_sort_policy(),
    )?;
    if locality.shape != authority_shape
        || locality.sort.receipt.source_records != records
        || locality.sort.receipt.final_run_bytes
            != locality
                .sort
                .run
                .as_ref()
                .map_or(0, |run| run.artifact().bytes)
    {
        return Err(corrupt(
            "partition locality output disagrees with the authority stream",
        ));
    }
    if let Some(id) = authority_scratch {
        workspace.remove_scratch(id)?;
    }

    let (maximum_decoded_payload_bytes, maximum_page_bytes) = page_limits(config)?;
    let requested_codec = config.compression.codec().unwrap_or_else(PageCodecKey::raw);
    let fp32_page = PartitionDataPageIdentity {
        representation: PartitionDataRepresentation::Fp32Authority,
        dimension: config.dimension,
        representation_bytes: config
            .dimension
            .checked_mul(4)
            .ok_or_else(|| limit("FP32 representation width overflows"))?,
        partition_count: partitioning.partition_count,
        maximum_decoded_payload_bytes,
        maximum_page_bytes,
        maximum_expansion_ratio: config.max_page_expansion_ratio as u32,
    }
    .validate()?;
    let quantized_page = PartitionDataPageIdentity {
        representation: PartitionDataRepresentation::QuantizedCandidate,
        representation_bytes: code_shape.code_bytes_per_vector,
        ..fp32_page
    }
    .validate()?;
    let fp32_factory =
        PartitionLocalityFp32DataFactory::new(locality.sort.run.as_ref(), fp32_page)?;
    let quantized_factory = PartitionLocalityQuantizedDataFactory::new(
        locality.sort.run.as_ref(),
        codes,
        quantized_page,
    )?;
    let fp32_plan = plan_partition_data_build(
        &fp32_factory,
        PartitionDataBuildConfig {
            page: fp32_page,
            target_decoded_payload_bytes: maximum_decoded_payload_bytes,
            requested_codec,
            partition_model_digest: partition_model_plan.summary.file_digest,
            representation_model_digest: [0; 32],
        },
        &resources.page_codecs,
    )?;
    let quantized_plan = plan_partition_data_build(
        &quantized_factory,
        PartitionDataBuildConfig {
            page: quantized_page,
            target_decoded_payload_bytes: maximum_decoded_payload_bytes,
            requested_codec,
            partition_model_digest: partition_model_plan.summary.file_digest,
            representation_model_digest: digest_bytes(&quantization_model_plan.file.digest)?,
        },
        &resources.page_codecs,
    )?;
    let route_shape = route_shape(authority_shape, &fp32_plan)?;
    let route_identity = PointRouteFileIdentity {
        fp32_data_file_bytes: fp32_plan.final_bytes,
        partition_model_digest: fp32_plan.config.partition_model_digest,
        locality_layout_digest: fp32_plan.identity.locality_layout_digest,
    };
    let composite = plan_fp32_route_composite(fp32_plan, route_shape, route_identity)?;
    let route = plan_point_route_pipeline(
        route_shape,
        point_route_sort_policy(),
        partitioning.point_route_node_bytes,
    )?;
    let fp32_route = plan_fp32_route_pipeline(composite, route)?;
    let generation_plan = plan_partitioned_generation(
        partition_model_plan,
        quantization_model_plan,
        fp32_route,
        quantized_plan,
        partitioning.partition_directory_node_bytes,
        &resources.page_codecs,
    )?;
    let locality_bytes = locality
        .sort
        .run
        .as_ref()
        .map_or(0, |run| run.artifact().bytes);
    ensure_generation_admission(locality_bytes, &generation_plan, admitted)?;

    let deadline = Deadline::unbounded();
    let point_route_scrub_bytes = generation_plan
        .fp32_route
        .point_route
        .tree
        .final_bytes_upper_bound;
    let directory_scrub_bytes = generation_plan.directory.final_bytes_upper_bound;
    let mut point_route_scratch = ResourceBudget::new(0, point_route_scrub_bytes, deadline);
    let mut point_route_final = ResourceBudget::new(0, point_route_scrub_bytes, deadline);
    let mut directory_scratch = ResourceBudget::new(0, directory_scrub_bytes, deadline);
    let mut directory_final = ResourceBudget::new(0, directory_scrub_bytes, deadline);
    let receipt = build_partitioned_generation_finals(
        PartitionedGenerationInputs {
            model: &mut partition_emitter,
            quantization_model: &mut quantization_emitter,
            fp32: &fp32_factory,
            quantized: &quantized_factory,
        },
        workspace,
        generation_plan,
        resources.page_codecs.clone(),
        PartitionedGenerationFinalNames {
            model: PARTITION_MODEL_FILE_NAME,
            quantization_model: PARTITION_QUANTIZATION_MODEL_FILE_NAME,
            fp32: PARTITION_FP32_DATA_FILE_NAME,
            quantized: PARTITION_QUANTIZED_DATA_FILE_NAME,
            point_route: PARTITION_POINT_ROUTE_FILE_NAME,
            directory: PARTITION_DIRECTORY_FILE_NAME,
        },
        PartitionedGenerationBudgets {
            point_route_scratch: &mut point_route_scratch,
            point_route_final: &mut point_route_final,
            directory_scratch: &mut directory_scratch,
            directory_final: &mut directory_final,
        },
    )?;
    if let Some(run) = locality.sort.run {
        workspace.remove_scratch(run.scratch_id())?;
    }
    if receipt.range_verification.record_count != records
        || receipt.directory_final_scrub.total_record_count != records
    {
        return Err(corrupt(
            "six-file verification count disagrees with the authority stream",
        ));
    }
    Ok(PartitionedBuildOutcome { records })
}

#[derive(Debug, Clone)]
struct FinalRunAuthorityFactory {
    source: Option<Arc<dyn ArtifactByteSource>>,
    spec: RunSpec,
}

impl PartitionLocalityAuthorityFactory for FinalRunAuthorityFactory {
    fn open(&self) -> Result<Box<dyn PartitionLocalityAuthoritySource + '_>> {
        Ok(Box::new(FinalRunAuthoritySource {
            reader: self
                .source
                .as_ref()
                .map(|source| RunReader::open(source.clone(), self.spec))
                .transpose()?,
            ended: false,
        }))
    }
}

#[derive(Debug)]
struct FinalRunAuthoritySource {
    reader: Option<RunReader>,
    ended: bool,
}

impl PartitionLocalityAuthoritySource for FinalRunAuthoritySource {
    fn next_authority(&mut self) -> Result<Option<PartitionLocalityAuthorityRecord>> {
        if self.ended {
            return Ok(None);
        }
        let Some(reader) = self.reader.as_mut() else {
            self.ended = true;
            return Ok(None);
        };
        let Some(record) = reader.next_record()? else {
            self.ended = true;
            return Ok(None);
        };
        let vector = record
            .vector
            .ok_or_else(|| corrupt("final authority run contains a tombstone"))?;
        Ok(Some(PartitionLocalityAuthorityRecord {
            tenant: TenantId::parse(record.key.tenant)
                .map_err(|_| corrupt("authority run tenant is invalid"))?,
            resource_id: ResourceId::parse(record.key.id)
                .map_err(|_| corrupt("authority run resource ID is invalid"))?,
            source_commit: record.commit,
            vector,
        }))
    }
}

#[derive(Debug)]
struct AuthorityReplayVectorSource<'a> {
    factory: &'a dyn PartitionLocalityAuthorityFactory,
    shape: VectorQuantizationInput,
}

impl ReplayableVectorSource for AuthorityReplayVectorSource<'_> {
    fn shape(&self) -> VectorQuantizationInput {
        self.shape
    }

    fn visit(&mut self, visitor: &mut dyn FnMut(u64, &[f32]) -> Result<()>) -> Result<()> {
        let mut source = self.factory.open()?;
        let mut ordinal = 0_u64;
        while let Some(record) = source.next_authority()? {
            if ordinal >= self.shape.vector_count {
                return Err(corrupt("quantization replay exceeds its frozen count"));
            }
            visitor(ordinal, &record.vector)?;
            ordinal = ordinal
                .checked_add(1)
                .ok_or_else(|| limit("quantization replay ordinal overflows"))?;
        }
        if ordinal != self.shape.vector_count {
            return Err(corrupt(
                "quantization replay count changed during model training",
            ));
        }
        Ok(())
    }
}

fn route_shape(
    locality: PartitionLocalityShape,
    fp32: &crate::partition_data::PartitionDataBuildPlan,
) -> Result<PointRoutePipelineShape> {
    PointRoutePipelineShape {
        record_count: locality.record_count,
        tenant_bytes: locality.tenant_bytes,
        resource_id_bytes: locality.resource_id_bytes,
        maximum_tenant_bytes: fp32.shape.maximum_tenant_bytes,
        maximum_resource_id_bytes: fp32.shape.maximum_resource_id_bytes,
        maximum_tuple_bytes: locality.maximum_tuple_bytes,
    }
    .validate()
}

fn page_limits(config: &PagedVectorConfig) -> Result<(u32, u32)> {
    let maximum_page = config
        .data_page_bytes
        .checked_mul(2)
        .unwrap_or(4 * 1024 * 1024)
        .min(4 * 1024 * 1024);
    let maximum_decoded = config.data_page_bytes.min(maximum_page / 2).max(16 * 1024);
    Ok((
        u32::try_from(maximum_decoded)
            .map_err(|_| limit("partition decoded page limit exceeds u32"))?,
        u32::try_from(maximum_page)
            .map_err(|_| limit("partition encoded page limit exceeds u32"))?,
    ))
}

fn ensure_memory(
    phase: &str,
    exact: IndexMemoryEstimate,
    admitted: ExternalBuildPlan,
) -> Result<()> {
    exact.validate()?;
    if exact.peak_bytes > admitted.memory.peak_bytes {
        return Err(limit(format!(
            "{phase} memory exceeds the pre-build admission plan"
        )));
    }
    Ok(())
}

fn ensure_locality_admission(
    authority_bytes: u64,
    sort: &SortPlan,
    model: &dyn VectorPartitionModel,
    admitted: ExternalBuildPlan,
) -> Result<()> {
    let scratch = checked_add(authority_bytes, sort.maximum_scratch_bytes)?;
    let entries = sort
        .maximum_live_files
        .checked_add(u32::from(authority_bytes != 0))
        .ok_or_else(|| limit("locality scratch entries overflow"))?;
    let memory = checked_add(
        model.resident_memory_bytes()?,
        sort.maximum_operation_memory_bytes,
    )?;
    if scratch > admitted.maximum_scratch_bytes
        || entries > admitted.maximum_scratch_entries
        || memory > admitted.memory.peak_bytes
    {
        return Err(limit(
            "exact locality sort exceeds the pre-build admission plan",
        ));
    }
    Ok(())
}

fn ensure_generation_admission(
    locality_bytes: u64,
    exact: &PartitionedGenerationPlan,
    admitted: ExternalBuildPlan,
) -> Result<()> {
    let scratch = checked_add(locality_bytes, exact.workspace.maximum_scratch_bytes)?;
    let workspace = checked_add(locality_bytes, exact.workspace.maximum_workspace_bytes)?;
    let entries = exact
        .workspace
        .maximum_scratch_entries
        .checked_add(u32::from(locality_bytes != 0))
        .ok_or_else(|| limit("generation scratch entries overflow"))?;
    if exact.workspace.final_file_count != 6
        || exact.workspace.maximum_final_bytes > admitted.maximum_final_bytes
        || scratch > admitted.maximum_scratch_bytes
        || workspace > admitted.maximum_workspace_bytes
        || entries > admitted.maximum_scratch_entries
        || exact.memory.peak_bytes > admitted.memory.peak_bytes
    {
        return Err(limit(
            "exact six-file plan exceeds the pre-build admission plan",
        ));
    }
    Ok(())
}

fn digest_bytes(digest: &Digest) -> Result<[u8; 32]> {
    if digest.algorithm != "blake3" {
        return Err(corrupt("model digest algorithm is not BLAKE3"));
    }
    blake3::Hash::from_hex(&digest.value)
        .map(|value| *value.as_bytes())
        .map_err(|_| corrupt("model digest is not canonical BLAKE3"))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITIONED_BUILD_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITIONED_BUILD_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_LIMIT", message)
}
