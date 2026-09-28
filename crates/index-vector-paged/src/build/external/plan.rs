use cognivium_common::{Result, StableError};
use cognivium_external_sort::{DuplicatePolicy, RunCompression, SortPlan, SortPolicy};
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::memory::{checked_add, checked_mul};
use cognivium_index_api::quantization::VectorQuantizationInput;
use cognivium_index_api::{ExternalBuildPlan, ExternalBuildProjection, ExternalBuildSourceShape};

use crate::build::external::run::{
    RunSpec, maximum_profiled_run_bytes, maximum_record_bytes, maximum_run_bytes,
};
use crate::config::{MAX_METADATA_BYTES, MAX_ROOT_BYTES, MAX_STRING_BYTES};
use crate::format::{MAX_ROUTE_HEIGHT, maximum_directory_shape};
use crate::partition_directory::{PartitionDirectoryBuildShape, plan_partition_directory_build};
use crate::partition_locality::PartitionLocalityShape;
use crate::point_route::{PointRoutePipelineShape, plan_point_route_pipeline};
use crate::{PagedVectorConfig, PagedVectorResources};

const FILE_ENVELOPE_BYTES: u64 = 96 + 128;
const FINAL_DATA_HEADER_BYTES: u64 = 96;
const FINAL_PAGE_HEADER_BYTES: u64 = 160 + (MAX_STRING_BYTES as u64 * 2);
const FINAL_RECORD_PREFIX_BYTES: u64 = 2 + 8;
const RUN_RECORD_ACCOUNTING_BYTES: u64 = 168;
const DEFAULT_RUN_MEMORY_BYTES: u64 = 16 * 1024 * 1024;
const DEFAULT_FAN_IN: u16 = 16;
const DEFAULT_MAX_RUNS: u32 = 4_096;
const DEFAULT_MAX_MERGE_PASSES: u16 = 16;
const DEFAULT_MAX_SCRATCH_BYTES: u64 = 2 * 1024 * 1024 * 1024 * 1024;
const DEFAULT_MAX_FINAL_BYTES: u64 = 2 * 1024 * 1024 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ExternalPlanPolicy {
    pub(crate) run_memory_bytes: u64,
    pub(crate) fan_in: u16,
    pub(crate) maximum_runs: u32,
    pub(crate) maximum_merge_passes: u16,
    pub(crate) maximum_scratch_bytes: u64,
    pub(crate) maximum_final_bytes: u64,
}

impl Default for ExternalPlanPolicy {
    fn default() -> Self {
        Self {
            run_memory_bytes: DEFAULT_RUN_MEMORY_BYTES,
            fan_in: DEFAULT_FAN_IN,
            maximum_runs: DEFAULT_MAX_RUNS,
            maximum_merge_passes: DEFAULT_MAX_MERGE_PASSES,
            maximum_scratch_bytes: DEFAULT_MAX_SCRATCH_BYTES,
            maximum_final_bytes: DEFAULT_MAX_FINAL_BYTES,
        }
    }
}

#[cfg(test)]
pub(crate) fn build_plan(
    config: &PagedVectorConfig,
    source: ExternalBuildSourceShape,
    spec: RunSpec,
    policy: ExternalPlanPolicy,
) -> Result<ExternalBuildPlan> {
    build_plan_versioned(config, source, spec, policy, false)
}

#[derive(Debug, Clone, Copy)]
struct SourceRunBounds {
    records: u64,
    payload_bytes: u64,
    maximum_record_bytes: u64,
    tenant_bytes: u64,
    resource_id_bytes: u64,
    maximum_tenant_bytes: u32,
    maximum_resource_id_bytes: u32,
    maximum_batch_memory_bytes: u64,
    profiled: bool,
}

impl SourceRunBounds {
    fn conservative(source: ExternalBuildSourceShape, spec: RunSpec) -> Result<Self> {
        Ok(Self {
            records: source.maximum_records,
            payload_bytes: 0,
            maximum_record_bytes: maximum_record_bytes(spec.dimension)? as u64,
            tenant_bytes: checked_mul(source.maximum_records, MAX_STRING_BYTES as u64)?,
            resource_id_bytes: checked_mul(source.maximum_records, MAX_STRING_BYTES as u64)?,
            maximum_tenant_bytes: nonempty_max(source.maximum_records),
            maximum_resource_id_bytes: nonempty_max(source.maximum_records),
            maximum_batch_memory_bytes: 0,
            profiled: false,
        })
    }

    fn profiled(
        source: ExternalBuildSourceShape,
        projection: &ExternalBuildProjection,
    ) -> Result<Self> {
        projection.validate(source)?;
        if projection.maximum_primary_records > source.maximum_records
            || projection.maximum_tenant_bytes as usize > MAX_STRING_BYTES
            || projection.maximum_resource_id_bytes as usize > MAX_STRING_BYTES
        {
            return Err(contract(
                "vector external projection exceeds its authoritative source",
            ));
        }
        let records = projection.maximum_primary_records;
        let maximum_tenant_bytes = if records == 0 {
            0
        } else {
            projection.maximum_tenant_bytes
        };
        let maximum_resource_id_bytes = if records == 0 {
            0
        } else {
            projection.maximum_resource_id_bytes
        };
        Ok(Self {
            records,
            payload_bytes: projection.maximum_primary_payload_bytes,
            maximum_record_bytes: projection.maximum_primary_record_bytes,
            tenant_bytes: projection
                .source_tenant_bytes
                .min(checked_mul(records, u64::from(maximum_tenant_bytes))?),
            resource_id_bytes: projection
                .source_resource_id_bytes
                .min(checked_mul(records, u64::from(maximum_resource_id_bytes))?),
            maximum_tenant_bytes,
            maximum_resource_id_bytes,
            maximum_batch_memory_bytes: projection.maximum_primary_batch_memory_bytes,
            profiled: true,
        })
    }

    fn maximum_key_bytes(self) -> Result<u64> {
        checked_add(
            u64::from(self.maximum_tenant_bytes),
            u64::from(self.maximum_resource_id_bytes),
        )
    }

    fn one_run_bytes(self, spec: RunSpec) -> Result<u64> {
        if self.profiled {
            maximum_profiled_run_bytes(
                self.records,
                self.payload_bytes,
                self.maximum_tenant_bytes,
                self.maximum_resource_id_bytes,
            )
        } else {
            maximum_run_bytes(spec, self.records)
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct SourceRunPlan {
    one_run_bytes: u64,
    memory_peak_bytes: u64,
    maximum_scratch_bytes: u64,
    maximum_scratch_entries: u32,
    maximum_runs: u32,
    maximum_merge_passes: u16,
}

fn plan_source_runs(
    source: ExternalBuildSourceShape,
    spec: RunSpec,
    policy: ExternalPlanPolicy,
    bounds: SourceRunBounds,
) -> Result<SourceRunPlan> {
    let retained_input = source
        .maximum_records
        .checked_mul(RUN_RECORD_ACCOUNTING_BYTES)
        .and_then(|bytes| bytes.checked_add(source.maximum_input_bytes))
        .ok_or_else(|| limit("external chunk input bound overflow"))?;
    let initial_runs = retained_input.div_ceil(policy.run_memory_bytes).max(1);
    let maximum_runs = u32::try_from(initial_runs)
        .ok()
        .filter(|runs| *runs <= policy.maximum_runs)
        .ok_or_else(|| limit("external build exceeds the configured run count"))?;
    let maximum_merge_passes = merge_passes(initial_runs, policy.fan_in)?;
    if maximum_merge_passes > policy.maximum_merge_passes {
        return Err(limit("external build exceeds the configured merge passes"));
    }
    let one_run_bytes = bounds.one_run_bytes(spec)?;
    let run_headers = initial_runs
        .checked_sub(1)
        .and_then(|runs| runs.checked_mul(FILE_ENVELOPE_BYTES))
        .ok_or_else(|| limit("external run envelope bound overflow"))?;
    let all_runs = one_run_bytes
        .checked_add(run_headers)
        .ok_or_else(|| limit("external run byte bound overflow"))?;
    let maximum_scratch_bytes = all_runs
        .checked_mul(2)
        .ok_or_else(|| limit("external merge scratch bound overflow"))?;
    let next_runs = initial_runs.div_ceil(u64::from(policy.fan_in));
    let maximum_scratch_entries = initial_runs
        .checked_add(next_runs)
        .and_then(|entries| entries.checked_add(2))
        .and_then(|entries| u32::try_from(entries).ok())
        .ok_or_else(|| limit("external scratch entry bound overflow"))?;
    let page_bytes = u64::try_from(spec.page_payload_bytes)
        .map_err(|_| limit("external page bytes exceed u64"))?;
    let merge_record = checked_add(
        bounds.maximum_record_bytes,
        checked_add(bounds.maximum_key_bytes()?, 512)?,
    )?;
    let merge_memory = u64::from(policy.fan_in)
        .checked_mul(
            page_bytes
                .checked_add(merge_record)
                .ok_or_else(|| limit("external merge reader memory overflow"))?,
        )
        .and_then(|bytes| bytes.checked_add(page_bytes * 2))
        .ok_or_else(|| limit("external merge memory bound overflow"))?;
    let chunk_memory = policy
        .run_memory_bytes
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(page_bytes))
        .ok_or_else(|| limit("external chunk memory bound overflow"))?;
    Ok(SourceRunPlan {
        one_run_bytes,
        memory_peak_bytes: chunk_memory
            .max(merge_memory)
            .max(bounds.maximum_batch_memory_bytes),
        maximum_scratch_bytes,
        maximum_scratch_entries,
        maximum_runs,
        maximum_merge_passes,
    })
}

pub(crate) fn maximum_source_run_bytes(
    source: ExternalBuildSourceShape,
    spec: RunSpec,
    projection: Option<&ExternalBuildProjection>,
) -> Result<u64> {
    source.validate()?;
    spec.validate()?;
    match projection {
        Some(projection) => SourceRunBounds::profiled(source, projection)?,
        None => SourceRunBounds::conservative(source, spec)?,
    }
    .one_run_bytes(spec)
}

pub(crate) fn build_plan_versioned(
    config: &PagedVectorConfig,
    source: ExternalBuildSourceShape,
    spec: RunSpec,
    policy: ExternalPlanPolicy,
    routed: bool,
) -> Result<ExternalBuildPlan> {
    source.validate()?;
    spec.validate()?;
    validate_policy(policy)?;
    if spec.dimension != config.dimension || spec.snapshot != source.snapshot {
        return Err(contract("external plan inputs are not bound to one build"));
    }
    let source_runs = plan_source_runs(
        source,
        spec,
        policy,
        SourceRunBounds::conservative(source, spec)?,
    )?;

    let (_maximum_data_bytes, maximum_directory_bytes, maximum_final_bytes) =
        final_bounds(config, source.maximum_records, routed)?;
    if maximum_final_bytes > policy.maximum_final_bytes {
        return Err(limit(
            "external final artifacts exceed the configured byte cap",
        ));
    }
    let final_scratch = source_runs
        .one_run_bytes
        .checked_add(
            maximum_directory_bytes
                .checked_mul(2)
                .ok_or_else(|| limit("external layout scratch bound overflow"))?,
        )
        .ok_or_else(|| limit("external final scratch bound overflow"))?;
    let maximum_scratch_bytes = source_runs
        .maximum_scratch_bytes
        .max(final_scratch)
        .max(policy.run_memory_bytes);
    if maximum_scratch_bytes > policy.maximum_scratch_bytes {
        return Err(limit("external scratch exceeds the configured byte cap"));
    }
    let maximum_workspace_bytes = maximum_scratch_bytes
        .checked_add(maximum_final_bytes)
        .ok_or_else(|| limit("external workspace byte bound overflow"))?;
    let page_bytes = u64::try_from(spec.page_payload_bytes)
        .map_err(|_| limit("external page bytes exceed u64"))?;
    let quantized_memory = if config.candidate_quantization.is_some() {
        let padded = u64::from(config.dimension).div_ceil(64) * 64;
        padded
            .checked_mul(16)
            .and_then(|bytes| bytes.checked_add(page_bytes.checked_mul(3)?))
            .ok_or_else(|| limit("external quantized memory bound overflow"))?
    } else {
        0
    };
    let final_memory = (MAX_ROOT_BYTES as u64)
        .checked_add(
            page_bytes
                .checked_mul(3)
                .ok_or_else(|| limit("external final page memory overflow"))?,
        )
        .and_then(|bytes| {
            bytes.checked_add(if routed {
                u64::from(MAX_ROUTE_HEIGHT)
                    .checked_mul(config.directory_leaf_bytes as u64)?
                    .checked_mul(3)?
            } else {
                0
            })
        })
        .and_then(|bytes| bytes.checked_add(quantized_memory))
        .ok_or_else(|| limit("external final memory bound overflow"))?;
    let memory = IndexMemoryEstimate::new(source_runs.memory_peak_bytes.max(final_memory), 0)?;
    let plan = ExternalBuildPlan {
        memory,
        run_memory_bytes: policy.run_memory_bytes,
        maximum_scratch_bytes,
        maximum_workspace_bytes,
        maximum_scratch_entries: source_runs.maximum_scratch_entries,
        maximum_final_bytes,
        final_file_count: if config.candidate_quantization.is_some() {
            8
        } else if routed {
            4
        } else {
            3
        },
        fan_in: policy.fan_in,
        maximum_runs: source_runs.maximum_runs,
        maximum_merge_passes: source_runs.maximum_merge_passes,
    };
    plan.validate(source)
}

/// Builds the pre-source admission envelope for the format 1.3 producer.
/// Exact model and page layouts are frozen only after deduplication, but every
/// exact stage must fit this monotonic worst-case envelope.
pub(crate) fn build_partitioned_plan(
    config: &PagedVectorConfig,
    resources: &PagedVectorResources,
    source: ExternalBuildSourceShape,
    projection: Option<&ExternalBuildProjection>,
    spec: RunSpec,
    policy: ExternalPlanPolicy,
) -> Result<ExternalBuildPlan> {
    source.validate()?;
    spec.validate()?;
    validate_policy(policy)?;
    if spec.dimension != config.dimension || spec.snapshot != source.snapshot {
        return Err(contract("external plan inputs are not bound to one build"));
    }
    let bounds = match projection {
        Some(projection) => SourceRunBounds::profiled(source, projection)?,
        None => SourceRunBounds::conservative(source, spec)?,
    };
    let source_runs = plan_source_runs(source, spec, policy, bounds)?;
    let partitioning = config
        .partitioning
        .as_ref()
        .ok_or_else(|| contract("format 1.3 requires partitioning"))?;
    let candidate = config
        .candidate_quantization
        .as_ref()
        .ok_or_else(|| contract("format 1.3 requires candidate quantization"))?;
    let partitioner = resources
        .partitioners
        .partitioner(&partitioning.provider()?)?;
    let quantizer = resources
        .segmented_quantizers
        .quantizer(&candidate.provider()?)?;
    let partition_spec = partitioning.spec(config);
    let quantization_spec = candidate.spec(config);
    partitioner.validate(&partition_spec)?;
    quantizer.validate(quantization_spec)?;
    let input = VectorQuantizationInput {
        vector_count: source.maximum_records,
        vector_elements: checked_mul(source.maximum_records, u64::from(config.dimension))?,
    };
    let partition_training = partitioner
        .train_memory(&partition_spec, input)?
        .validate()?;
    let quantization_training = quantizer
        .train_memory(quantization_spec, input)?
        .validate()?;
    let code_bytes = quantizer.fixed_width_code_bytes_bound(quantization_spec)?;
    if code_bytes == 0 || code_bytes > 4 * 1024 * 1024 {
        return Err(limit(
            "quantizer fixed-width code bound exceeds the partition page contract",
        ));
    }

    let locality_shape = locality_shape(config.dimension, bounds)?;
    let locality_sort = SortPlan::build(
        locality_shape.sort_source_shape()?,
        partition_locality_sort_policy(),
    )?;
    let route_shape = route_shape(bounds)?;
    let route = plan_point_route_pipeline(
        route_shape,
        point_route_sort_policy(),
        partitioning.point_route_node_bytes,
    )?;
    let directory = plan_partition_directory_build(
        PartitionDirectoryBuildShape {
            entry_count: bounds.records,
            tenant_count: bounds.records,
            total_record_count: bounds.records,
            maximum_tenant_bytes: bounds.maximum_tenant_bytes,
        },
        partitioning.partition_directory_node_bytes,
    )?;

    let fp32_data =
        maximum_partition_data_bytes(bounds, checked_mul(u64::from(config.dimension), 4)?)?;
    let quantized_data = maximum_partition_data_bytes(bounds, u64::from(code_bytes))?;
    let maximum_final_bytes = checked_add(
        checked_add(
            checked_add(
                checked_add(
                    partitioning.maximum_model_file_bytes,
                    candidate.maximum_model_file_bytes,
                )?,
                checked_add(fp32_data, quantized_data)?,
            )?,
            route.tree.final_bytes_upper_bound,
        )?,
        directory.final_bytes_upper_bound,
    )?;
    if maximum_final_bytes > policy.maximum_final_bytes {
        return Err(limit(
            "partitioned final artifacts exceed the configured byte cap",
        ));
    }

    let locality_stage = checked_add(
        source_runs.one_run_bytes,
        locality_sort.maximum_scratch_bytes,
    )?;
    let composite = maximum_fp32_route_composite_bytes(fp32_data, route_shape)?;
    let generation_stage = checked_add(
        locality_sort.maximum_final_bytes,
        checked_add(composite, route.maximum_scratch_bytes)?.max(directory.final_bytes_upper_bound),
    )?;
    let maximum_scratch_bytes = source_runs
        .maximum_scratch_bytes
        .max(locality_stage)
        .max(generation_stage)
        .max(policy.run_memory_bytes);
    if maximum_scratch_bytes > policy.maximum_scratch_bytes {
        return Err(limit("partitioned scratch exceeds the configured byte cap"));
    }
    let locality_entries = locality_sort
        .maximum_live_files
        .checked_add(1)
        .ok_or_else(|| limit("partitioned locality scratch entry bound overflow"))?;
    let generation_entries = route
        .maximum_scratch_entries
        .checked_add(2)
        .ok_or_else(|| limit("partitioned generation scratch entry bound overflow"))?;
    let maximum_scratch_entries = source_runs
        .maximum_scratch_entries
        .max(locality_entries)
        .max(generation_entries);
    let maximum_workspace_bytes = checked_add(maximum_scratch_bytes, maximum_final_bytes)?;

    let retained_models = checked_add(
        checked_add(
            partitioning.maximum_model_file_bytes,
            partitioning.maximum_model_resident_bytes,
        )?,
        checked_add(
            candidate.maximum_model_file_bytes,
            candidate.maximum_model_resident_bytes,
        )?,
    )?;
    let generation_memory = checked_add(
        retained_models,
        route
            .memory
            .peak_bytes
            .max(directory.memory.peak_bytes)
            .max(checked_mul(config.data_page_bytes as u64, 8)?),
    )?;
    let assignment_memory = checked_add(
        checked_add(
            partitioning.maximum_model_file_bytes,
            partitioning.maximum_model_resident_bytes,
        )?,
        locality_sort.maximum_operation_memory_bytes,
    )?;
    let memory = IndexMemoryEstimate::new(
        source_runs
            .memory_peak_bytes
            .max(partition_training.peak_bytes)
            .max(quantization_training.peak_bytes)
            .max(assignment_memory)
            .max(generation_memory),
        0,
    )?;
    let plan = ExternalBuildPlan {
        memory,
        run_memory_bytes: policy.run_memory_bytes,
        maximum_scratch_bytes,
        maximum_workspace_bytes,
        maximum_scratch_entries,
        maximum_final_bytes,
        final_file_count: 6,
        fan_in: policy.fan_in,
        maximum_runs: source_runs.maximum_runs,
        maximum_merge_passes: source_runs.maximum_merge_passes,
    };
    plan.validate(source)
}

pub(crate) fn partition_locality_sort_policy() -> SortPolicy {
    SortPolicy {
        duplicate_policy: DuplicatePolicy::Reject,
        run_compression: RunCompression::Raw,
        ..SortPolicy::default()
    }
}

pub(crate) fn point_route_sort_policy() -> SortPolicy {
    partition_locality_sort_policy()
}

fn locality_shape(dimension: u32, bounds: SourceRunBounds) -> Result<PartitionLocalityShape> {
    PartitionLocalityShape {
        record_count: bounds.records,
        tenant_bytes: bounds.tenant_bytes,
        resource_id_bytes: bounds.resource_id_bytes,
        maximum_tuple_bytes: if bounds.records == 0 {
            0
        } else {
            bounds
                .maximum_tenant_bytes
                .checked_add(bounds.maximum_resource_id_bytes)
                .ok_or_else(|| limit("partitioned maximum tuple bytes exceed u32"))?
        },
        dimension,
    }
    .validate()
}

fn route_shape(bounds: SourceRunBounds) -> Result<PointRoutePipelineShape> {
    PointRoutePipelineShape {
        record_count: bounds.records,
        tenant_bytes: bounds.tenant_bytes,
        resource_id_bytes: bounds.resource_id_bytes,
        maximum_tenant_bytes: bounds.maximum_tenant_bytes,
        maximum_resource_id_bytes: bounds.maximum_resource_id_bytes,
        maximum_tuple_bytes: if bounds.records == 0 {
            0
        } else {
            bounds
                .maximum_tenant_bytes
                .checked_add(bounds.maximum_resource_id_bytes)
                .ok_or_else(|| limit("partitioned route tuple bytes exceed u32"))?
        },
    }
    .validate()
}

fn nonempty_max(records: u64) -> u32 {
    if records == 0 {
        0
    } else {
        MAX_STRING_BYTES as u32
    }
}

fn maximum_partition_data_bytes(bounds: SourceRunBounds, representation_bytes: u64) -> Result<u64> {
    let fixed = checked_mul(bounds.records, 128 + 16 + 4 + 8)?;
    let representations = checked_mul(bounds.records, representation_bytes)?;
    let resource_bytes = checked_mul(bounds.resource_id_bytes, 3)?;
    checked_add(
        256,
        checked_add(
            checked_add(fixed, representations)?,
            checked_add(bounds.tenant_bytes, resource_bytes)?,
        )?,
    )
}

fn maximum_fp32_route_composite_bytes(
    fp32_data_bytes: u64,
    shape: PointRoutePipelineShape,
) -> Result<u64> {
    let route_per_record = checked_add(96, checked_mul(u64::from(shape.maximum_tuple_bytes), 2)?)?;
    checked_add(
        checked_add(fp32_data_bytes, 512)?,
        checked_mul(shape.record_count, route_per_record)?,
    )
}

fn final_bounds(config: &PagedVectorConfig, records: u64, routed: bool) -> Result<(u64, u64, u64)> {
    let vector_bytes = u64::from(config.dimension)
        .checked_mul(4)
        .ok_or_else(|| limit("external final vector byte bound overflow"))?;
    let per_record = FINAL_RECORD_PREFIX_BYTES
        .checked_add(MAX_STRING_BYTES as u64)
        .and_then(|bytes| bytes.checked_add(vector_bytes))
        .and_then(|bytes| bytes.checked_add(FINAL_PAGE_HEADER_BYTES))
        .ok_or_else(|| limit("external final record byte bound overflow"))?;
    let data = records
        .checked_mul(per_record)
        .and_then(|bytes| bytes.checked_add(FINAL_DATA_HEADER_BYTES))
        .ok_or_else(|| limit("external final data byte bound overflow"))?;
    let tenants = records.min(config.max_tenants);
    let entry_bytes = tenants
        .checked_mul(68 + MAX_STRING_BYTES as u64 + if routed { 40 } else { 0 })
        .ok_or_else(|| limit("external directory entry byte bound overflow"))?;
    let directory = maximum_directory_shape(entry_bytes, tenants, config)?;
    let route = if routed {
        records
            .checked_mul(
                (MAX_STRING_BYTES as u64 * 8)
                    .checked_add(1_024)
                    .ok_or_else(|| limit("external route entry bound overflow"))?,
            )
            .and_then(|bytes| bytes.checked_add(128))
            .ok_or_else(|| limit("external route byte bound overflow"))?
    } else {
        0
    };
    let total = data
        .checked_add(directory)
        .and_then(|bytes| bytes.checked_add(route))
        .and_then(|bytes| {
            if config.candidate_quantization.is_some() {
                let padded = u64::from(config.dimension).div_ceil(64) * 64;
                let model = 144_u64
                    .checked_add(padded.checked_mul(4)?)?
                    .checked_add(padded / 2)?;
                let code_record = (MAX_STRING_BYTES as u64 + 2)
                    .checked_add(padded.checked_mul(7)?.div_ceil(8))?
                    .checked_add(12)?
                    .checked_add(FINAL_PAGE_HEADER_BYTES)?;
                let code_data = records.checked_mul(code_record)?.checked_add(160)?;
                bytes
                    .checked_add(model)?
                    .checked_add(code_data)?
                    .checked_add(directory)?
                    .checked_add(route)
            } else {
                Some(bytes)
            }
        })
        .and_then(|bytes| bytes.checked_add(MAX_METADATA_BYTES as u64))
        .ok_or_else(|| limit("external final artifact byte bound overflow"))?;
    Ok((data, directory, total))
}

fn merge_passes(mut runs: u64, fan_in: u16) -> Result<u16> {
    let mut passes = 1_u16;
    while runs > u64::from(fan_in) {
        runs = runs.div_ceil(u64::from(fan_in));
        passes = passes
            .checked_add(1)
            .ok_or_else(|| limit("external merge pass count overflow"))?;
    }
    Ok(passes)
}

fn validate_policy(policy: ExternalPlanPolicy) -> Result<()> {
    if policy.run_memory_bytes == 0
        || !(2..=64).contains(&policy.fan_in)
        || policy.maximum_runs == 0
        || policy.maximum_merge_passes == 0
        || policy.maximum_scratch_bytes == 0
        || policy.maximum_final_bytes == 0
    {
        return Err(contract("external plan policy is invalid"));
    }
    Ok(())
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_EXTERNAL_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use cognivium_common::Digest;
    use cognivium_index_api::VectorMetric;
    use cognivium_types::{CommitSeq, ProviderId};
    use cognivium_vector_partition_centroid::PortableCentroidPartitioner;
    use cognivium_vector_rabitq::SegmentedRaBitQ4;

    use super::*;

    fn config() -> PagedVectorConfig {
        PagedVectorConfig {
            dimension: 64,
            metric: VectorMetric::Cosine,
            ..PagedVectorConfig::default()
        }
    }

    fn source(records: u64, bytes: u64) -> ExternalBuildSourceShape {
        ExternalBuildSourceShape {
            snapshot: CommitSeq(11),
            maximum_records: records,
            maximum_input_bytes: bytes,
            maximum_record_bytes: if records == 0 { 0 } else { bytes },
            maximum_text_bytes: 0,
        }
    }

    fn spec() -> RunSpec {
        let dimension = 64;
        RunSpec {
            dimension,
            metric: VectorMetric::Cosine,
            curvature_bits: 1.0_f64.to_bits(),
            normalization: cognivium_index_api::VectorNormalization::None,
            page_payload_bytes: crate::build::external::run::maximum_record_bytes(dimension)
                .unwrap()
                .max(config().data_page_bytes),
            snapshot: CommitSeq(11),
            config_digest: [3; 32],
        }
    }

    #[test]
    fn plan_is_checked_zero_retained_and_monotonic() {
        let small = build_plan(
            &config(),
            source(1_000, 1_000_000),
            spec(),
            Default::default(),
        )
        .unwrap();
        let large = build_plan(
            &config(),
            source(100_000, 100_000_000),
            spec(),
            Default::default(),
        )
        .unwrap();
        assert_eq!(small.memory.retained_bytes, 0);
        assert_eq!(small.final_file_count, 3);
        assert!(large.maximum_scratch_bytes >= small.maximum_scratch_bytes);
        assert!(large.maximum_final_bytes >= small.maximum_final_bytes);
        assert!(large.maximum_runs >= small.maximum_runs);
    }

    #[test]
    fn empty_source_has_one_planning_slot_but_permits_zero_actual_runs() {
        let plan = build_plan(&config(), source(0, 0), spec(), Default::default()).unwrap();
        assert_eq!(plan.maximum_runs, 1);
        assert_eq!(plan.maximum_merge_passes, 1);
        assert!(plan.maximum_scratch_entries >= 3);
    }

    #[test]
    fn binding_policy_and_capacity_fail_before_workspace_use() {
        let shape = source(1_000, 1_000_000);
        assert_eq!(
            build_plan(
                &config(),
                shape,
                RunSpec {
                    snapshot: CommitSeq(10),
                    ..spec()
                },
                Default::default(),
            )
            .unwrap_err()
            .code,
            "PAGED_VECTOR_EXTERNAL_CONTRACT"
        );
        for policy in [
            ExternalPlanPolicy {
                fan_in: 1,
                ..Default::default()
            },
            ExternalPlanPolicy {
                maximum_runs: 1,
                run_memory_bytes: 1,
                ..Default::default()
            },
            ExternalPlanPolicy {
                maximum_scratch_bytes: 1,
                ..Default::default()
            },
            ExternalPlanPolicy {
                maximum_final_bytes: 1,
                ..Default::default()
            },
        ] {
            assert!(build_plan(&config(), shape, spec(), policy).is_err());
        }
    }

    #[test]
    fn profiled_million_shape_uses_short_key_fanout_without_weakening_fallback() {
        let records = 1_000_000_u64;
        let source = ExternalBuildSourceShape {
            snapshot: CommitSeq(11),
            maximum_records: records,
            maximum_input_bytes: records * 777,
            maximum_record_bytes: 777,
            maximum_text_bytes: 0,
        };
        let provider = ProviderId::parse("builtin.vector.paged-exact").unwrap();
        let config_digest = Digest::blake3(b"profiled-million-config");
        let projection = ExternalBuildProjection {
            provider,
            config_digest,
            source_snapshot: source.snapshot,
            source_records: records,
            source_bytes: source.maximum_input_bytes,
            source_tenant_bytes: records * 12,
            source_resource_id_bytes: records * 29,
            maximum_tenant_bytes: 12,
            maximum_resource_id_bytes: 29,
            maximum_primary_records: records,
            maximum_primary_payload_bytes: records * 325,
            maximum_primary_record_bytes: 325,
            maximum_primary_batch_memory_bytes: 1_595,
            maximum_auxiliary_records: 0,
            maximum_auxiliary_payload_bytes: 0,
            maximum_auxiliary_record_bytes: 0,
            projection_digest: Digest::blake3(b"profiled-million-source"),
        };
        let mut config = config();
        config.candidate_quantization = Some(Default::default());
        config.partitioning = Some(Default::default());
        config.max_documents = records;
        config.max_pages = records;
        let resources = PagedVectorResources::isolated(1024 * 1024 * 1024);
        resources
            .segmented_quantizers
            .register(std::sync::Arc::new(SegmentedRaBitQ4::new()))
            .unwrap();
        resources
            .partitioners
            .register(std::sync::Arc::new(PortableCentroidPartitioner::new()))
            .unwrap();
        let plan = build_partitioned_plan(
            &config,
            &resources,
            source,
            Some(&projection),
            spec(),
            Default::default(),
        )
        .unwrap();
        assert_eq!(plan.final_file_count, 6);
        assert!(plan.maximum_runs > 1);
        assert!(
            build_partitioned_plan(
                &config,
                &resources,
                source,
                None,
                spec(),
                Default::default(),
            )
            .is_err()
        );

        let mut understated = projection;
        understated.maximum_primary_records = records + 1;
        assert_eq!(
            build_partitioned_plan(
                &config,
                &resources,
                source,
                Some(&understated),
                spec(),
                Default::default(),
            )
            .unwrap_err()
            .code,
            "PAGED_VECTOR_EXTERNAL_CONTRACT"
        );
    }
}
