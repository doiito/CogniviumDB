//! Governed format 1.3 lifecycle: header plan, full scrub, then runtime open.

use std::collections::BTreeSet;

use cognivium_common::{Deadline, ResourceBudget, Result, StableError};
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add, checked_mul};
use cognivium_index_api::{ArtifactRangeFile, ArtifactRangeSnapshot};

use crate::PagedVectorResources;
use crate::config::PagedVectorConfig;
use crate::partition_data::{
    PARTITION_DATA_FILE_HEADER_BYTES, PARTITION_FP32_DATA_FILE_NAME,
    PARTITION_POINT_ROUTE_FILE_NAME, PARTITION_QUANTIZED_DATA_FILE_NAME, PartitionDataExtentReader,
    PartitionDataReadPlan,
};
use crate::partition_directory::{
    PARTITION_DIRECTORY_FILE_HEADER_BYTES, PartitionDirectoryIndex, PartitionDirectoryMetrics,
};
use crate::partition_generation::{
    PARTITION_DIRECTORY_FILE_NAME, PartitionedFullArtifactScrubReport, PartitionedFullScrubBudgets,
    PartitionedSelfScrubConfig, scrub_partitioned_full_artifact_self_describing,
    verify_and_open_model_self_describing, verify_and_open_quantization_model_self_describing,
};
use crate::partition_model::PARTITION_MODEL_FILE_NAME;
use crate::partition_quantization_model::PARTITION_QUANTIZATION_MODEL_FILE_NAME;
use crate::partition_query::PartitionBaseQueryKernel;
use crate::point_route::{
    POINT_ROUTE_FILE_HEADER_BYTES, PointRouteIndex, PointRouteMetrics, PointRouteReuse, ReusePlan,
};

const HASH_BUFFER_BYTES: u32 = 256 * 1024;
const ROUTE_BATCH_RECORDS: u32 = 4_096;
const RUNTIME_BASE_FIXED_BYTES: u64 = 16 * 1024;
const RUNTIME_ADMISSION_FIXED_BYTES: u64 = 32 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
struct ScrubBudgetPlan {
    artifact_hash_io: u64,
    model_io: u64,
    quantization_model_io: u64,
    data_io: u64,
    directory_io: u64,
    point_route_io: u64,
    total_io: u64,
    candidates: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PartitionRuntimeOpenPlan {
    reuse: ReusePlan,
    scrub: PartitionedSelfScrubConfig,
    budgets: ScrubBudgetPlan,
    memory: IndexMemoryEstimate,
    record_count: u64,
    page_count: u64,
    resident_limit: u64,
}

impl PartitionRuntimeOpenPlan {
    pub(crate) const fn memory(&self) -> IndexMemoryEstimate {
        self.memory
    }

    pub(crate) const fn record_count(&self) -> u64 {
        self.record_count
    }
}

#[derive(Debug)]
pub(crate) struct PartitionRuntimeBase {
    pub(crate) kernel: PartitionBaseQueryKernel,
    artifact: Box<ArtifactRangeSnapshot>,
    scrub_config: PartitionedSelfScrubConfig,
    budgets: ScrubBudgetPlan,
    pub(crate) open_proof: PartitionedFullArtifactScrubReport,
    pub(crate) resident_bytes: u64,
    pub(crate) record_count: u64,
    pub(crate) page_count: u64,
}

impl PartitionRuntimeBase {
    pub(crate) fn scrub_memory(&self, resources: &PagedVectorResources) -> Result<u64> {
        self.scrub_config
            .memory(&self.artifact, &resources.page_codecs)
            .map(|memory| memory.peak_bytes)
    }

    pub(crate) fn scrub(
        &self,
        resources: &PagedVectorResources,
        caller: &mut ResourceBudget,
    ) -> Result<PartitionedFullArtifactScrubReport> {
        caller.consume_candidates(self.budgets.candidates)?;
        caller.ensure_io(self.budgets.total_io)?;
        caller.consume_io(self.budgets.total_io)?;
        execute_scrub(
            &self.artifact,
            &self.scrub_config,
            &self.budgets,
            resources,
            caller.deadline(),
        )
    }
}

pub(crate) fn plan_open(
    config: &PagedVectorConfig,
    artifact: &ArtifactRangeSnapshot,
    resources: &PagedVectorResources,
    policy: PointRouteReuse,
) -> Result<PartitionRuntimeOpenPlan> {
    validate_file_set(artifact)?;
    let partitioning = config
        .partitioning
        .as_ref()
        .ok_or_else(|| contract("format 1.3 requires partitioning config"))?;
    let quantization = config
        .candidate_quantization
        .as_ref()
        .ok_or_else(|| contract("format 1.3 requires candidate quantization config"))?;
    let model_file = file(artifact, PARTITION_MODEL_FILE_NAME)?;
    let quantization_file = file(artifact, PARTITION_QUANTIZATION_MODEL_FILE_NAME)?;
    if model_file.metadata.bytes == 0
        || model_file.metadata.bytes > partitioning.maximum_model_file_bytes
        || quantization_file.metadata.bytes == 0
        || quantization_file.metadata.bytes > quantization.maximum_model_file_bytes
    {
        return Err(limit("partition model file exceeds normalized config"));
    }
    let scrub = PartitionedSelfScrubConfig {
        expected_manifest_seed: artifact.manifest.body.seed.clone(),
        quantization_provider: quantization.provider()?,
        quantization_spec: quantization.spec(config),
        hash_buffer_bytes: HASH_BUFFER_BYTES,
        route_batch_records: ROUTE_BATCH_RECORDS,
        maximum_partition_model_file_bytes: model_file.metadata.bytes,
        maximum_partition_model_resident_bytes: partitioning.maximum_model_resident_bytes,
        maximum_quantization_model_file_bytes: quantization_file.metadata.bytes,
        maximum_quantization_model_resident_bytes: quantization.maximum_model_resident_bytes,
    };
    let scrub_memory = scrub.memory(artifact, &resources.page_codecs)?;
    let fp32 = PartitionDataReadPlan::open(
        file(artifact, PARTITION_FP32_DATA_FILE_NAME)?
            .source
            .clone(),
        &resources.page_codecs,
    )?;
    let quantized = PartitionDataReadPlan::open(
        file(artifact, PARTITION_QUANTIZED_DATA_FILE_NAME)?
            .source
            .clone(),
        &resources.page_codecs,
    )?;
    if fp32.summary.record_count > config.max_documents
        || fp32.summary.page_count > config.max_pages
        || fp32.identity.page.dimension != config.dimension
        || fp32.identity.page.partition_count != partitioning.partition_count
        || quantized.summary.record_count != fp32.summary.record_count
        || quantized.summary.page_count > config.max_pages
    {
        return Err(corrupt("partition data headers exceed normalized config"));
    }
    let partitioner = resources
        .partitioners
        .partitioner(&partitioning.provider()?)?;
    let assignment_work = partitioner.assignment_candidate_work(&partitioning.spec(config))?;
    if assignment_work == 0 {
        return Err(corrupt(
            "partition provider declared zero assignment candidate work",
        ));
    }
    let budgets = scrub_budget_plan(artifact, &fp32, assignment_work)?;
    let reuse = ReusePlan::new(
        file(artifact, PARTITION_POINT_ROUTE_FILE_NAME)?
            .source
            .as_ref(),
        partitioning.point_route_node_bytes,
        policy,
    );
    let resident_limit = checked_add(
        checked_add(RUNTIME_ADMISSION_FIXED_BYTES, reuse.resident_bytes())?,
        checked_add(
            partitioning.maximum_model_resident_bytes,
            quantization.maximum_model_resident_bytes,
        )?,
    )?;
    let partition_reopen = checked_add(
        model_file.metadata.bytes,
        partitioning.maximum_model_resident_bytes,
    )?;
    let quantization_reopen = checked_add(
        partitioning.maximum_model_resident_bytes,
        checked_add(
            quantization_file.metadata.bytes,
            quantization.maximum_model_resident_bytes,
        )?,
    )?;
    let open_peak = checked_add(
        RUNTIME_ADMISSION_FIXED_BYTES,
        partition_reopen.max(quantization_reopen),
    )?;
    let memory = IndexMemoryEstimate::new(
        scrub_memory.peak_bytes.max(open_peak).max(resident_limit),
        resident_limit,
    )?;
    Ok(PartitionRuntimeOpenPlan {
        reuse,
        scrub,
        budgets,
        memory,
        record_count: fp32.summary.record_count,
        page_count: fp32.summary.page_count,
        resident_limit,
    })
}

pub(crate) fn open(
    config: &PagedVectorConfig,
    artifact: ArtifactRangeSnapshot,
    resources: &PagedVectorResources,
    plan: &PartitionRuntimeOpenPlan,
) -> Result<PartitionRuntimeBase> {
    let rebuilt = plan_open(config, &artifact, resources, plan.reuse.policy)?;
    if &rebuilt != plan {
        return Err(corrupt("partition open plan changed before execution"));
    }
    let open_proof = execute_scrub(
        &artifact,
        &plan.scrub,
        &plan.budgets,
        resources,
        Deadline::unbounded(),
    )?;
    if !open_proof.full_artifact || open_proof.data.record_count != plan.record_count {
        return Err(corrupt("partition open proof has inconsistent totals"));
    }

    let mut model_budget = ResourceBudget::new(0, plan.budgets.model_io, Deadline::unbounded());
    let opened_model = verify_and_open_model_self_describing(
        file(&artifact, PARTITION_MODEL_FILE_NAME)?.source.as_ref(),
        resources.partitioners.as_ref(),
        plan.scrub.maximum_partition_model_file_bytes,
        plan.scrub.maximum_partition_model_resident_bytes,
        &mut model_budget,
    )?;
    let mut quantization_budget =
        ResourceBudget::new(0, plan.budgets.quantization_model_io, Deadline::unbounded());
    let opened_quantization = verify_and_open_quantization_model_self_describing(
        file(&artifact, PARTITION_QUANTIZATION_MODEL_FILE_NAME)?
            .source
            .as_ref(),
        &plan.scrub.quantization_provider,
        plan.scrub.quantization_spec,
        resources.segmented_quantizers.as_ref(),
        plan.scrub.maximum_quantization_model_file_bytes,
        plan.scrub.maximum_quantization_model_resident_bytes,
        &mut quantization_budget,
    )?;
    let directory = PartitionDirectoryIndex::open_self_describing(
        file(&artifact, PARTITION_DIRECTORY_FILE_NAME)?
            .source
            .clone(),
        PartitionDirectoryMetrics::default(),
    )?;
    let quantized = PartitionDataExtentReader::open_self_describing(
        file(&artifact, PARTITION_QUANTIZED_DATA_FILE_NAME)?
            .source
            .clone(),
        resources.page_codecs.clone(),
    )?;
    let point_route = PointRouteIndex::open_self_describing(
        file(&artifact, PARTITION_POINT_ROUTE_FILE_NAME)?
            .source
            .clone(),
        PointRouteMetrics::default(),
    )?
    .with_reuse(plan.reuse)?;
    let kernel = PartitionBaseQueryKernel::open_self_describing(
        opened_model.model,
        opened_model.summary.file_digest,
        opened_quantization.model,
        directory,
        quantized,
        point_route,
        file(&artifact, PARTITION_FP32_DATA_FILE_NAME)?
            .source
            .clone(),
        resources.page_codecs.clone(),
        config.metric_spec(),
    )?;
    let resident_bytes = checked_add(
        checked_add(RUNTIME_BASE_FIXED_BYTES, plan.reuse.resident_bytes())?,
        checked_add(
            kernel.partition_model_resident_bytes()?,
            kernel.quantization_model_resident_bytes()?,
        )?,
    )?;
    if resident_bytes > plan.resident_limit {
        return Err(corrupt(
            "partition runtime resident memory exceeds the admitted plan",
        ));
    }
    Ok(PartitionRuntimeBase {
        kernel,
        artifact: Box::new(artifact),
        scrub_config: plan.scrub.clone(),
        budgets: plan.budgets.clone(),
        open_proof,
        resident_bytes,
        record_count: plan.record_count,
        page_count: plan.page_count,
    })
}

fn execute_scrub(
    artifact: &ArtifactRangeSnapshot,
    config: &PartitionedSelfScrubConfig,
    plan: &ScrubBudgetPlan,
    resources: &PagedVectorResources,
    deadline: Deadline,
) -> Result<PartitionedFullArtifactScrubReport> {
    let mut artifact_hash = ResourceBudget::new(0, plan.artifact_hash_io, deadline);
    let mut model = ResourceBudget::new(0, plan.model_io, deadline);
    let mut quantization_model = ResourceBudget::new(0, plan.quantization_model_io, deadline);
    let mut data = ResourceBudget::new(0, plan.data_io, deadline);
    let mut assignment = ResourceBudget::new(plan.candidates, 0, deadline);
    let mut directory = ResourceBudget::new(0, plan.directory_io, deadline);
    let mut point_route = ResourceBudget::new(0, plan.point_route_io, deadline);
    scrub_partitioned_full_artifact_self_describing(
        artifact,
        config,
        resources.partitioners.as_ref(),
        resources.segmented_quantizers.as_ref(),
        &resources.page_codecs,
        PartitionedFullScrubBudgets {
            artifact_hash: &mut artifact_hash,
            model: &mut model,
            quantization_model: &mut quantization_model,
            data: &mut data,
            assignment: &mut assignment,
            directory: &mut directory,
            point_route: &mut point_route,
        },
    )
}

fn scrub_budget_plan(
    artifact: &ArtifactRangeSnapshot,
    fp32: &PartitionDataReadPlan,
    assignment_work: usize,
) -> Result<ScrubBudgetPlan> {
    let model_io = file(artifact, PARTITION_MODEL_FILE_NAME)?.metadata.bytes;
    let quantization_model_io = file(artifact, PARTITION_QUANTIZATION_MODEL_FILE_NAME)?
        .metadata
        .bytes;
    let data_io = checked_add(
        checked_add(
            file(artifact, PARTITION_FP32_DATA_FILE_NAME)?
                .metadata
                .bytes,
            file(artifact, PARTITION_QUANTIZED_DATA_FILE_NAME)?
                .metadata
                .bytes,
        )?,
        (2 * PARTITION_DATA_FILE_HEADER_BYTES) as u64,
    )?;
    let directory_io = checked_add(
        file(artifact, PARTITION_DIRECTORY_FILE_NAME)?
            .metadata
            .bytes,
        PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64,
    )?;
    let repeated_fp32_pages = checked_mul(
        fp32.summary.record_count,
        u64::from(fp32.identity.page.maximum_page_bytes),
    )?;
    let point_route_io = checked_add(
        checked_add(
            file(artifact, PARTITION_POINT_ROUTE_FILE_NAME)?
                .metadata
                .bytes,
            (POINT_ROUTE_FILE_HEADER_BYTES + PARTITION_DATA_FILE_HEADER_BYTES) as u64,
        )?,
        repeated_fp32_pages,
    )?;
    let artifact_hash_io = artifact.manifest.body.total_bytes;
    let total_io = [
        artifact_hash_io,
        model_io,
        quantization_model_io,
        data_io,
        directory_io,
        point_route_io,
    ]
    .into_iter()
    .try_fold(0_u64, checked_add)?;
    Ok(ScrubBudgetPlan {
        artifact_hash_io,
        model_io,
        quantization_model_io,
        data_io,
        directory_io,
        point_route_io,
        total_io,
        candidates: usize::try_from(checked_mul(
            fp32.summary.record_count,
            u64::try_from(assignment_work)
                .map_err(|_| limit("partition assignment work exceeds u64"))?,
        )?)
        .map_err(|_| limit("partition assignment work exceeds address space"))?,
    })
}

fn validate_file_set(artifact: &ArtifactRangeSnapshot) -> Result<()> {
    let expected = BTreeSet::from([
        PARTITION_MODEL_FILE_NAME.to_owned(),
        PARTITION_QUANTIZATION_MODEL_FILE_NAME.to_owned(),
        PARTITION_FP32_DATA_FILE_NAME.to_owned(),
        PARTITION_QUANTIZED_DATA_FILE_NAME.to_owned(),
        PARTITION_DIRECTORY_FILE_NAME.to_owned(),
        PARTITION_POINT_ROUTE_FILE_NAME.to_owned(),
    ]);
    if artifact.files.keys().cloned().collect::<BTreeSet<_>>() != expected
        || artifact
            .files
            .values()
            .any(|file| file.metadata.bytes == 0 || file.source.len() != file.metadata.bytes)
    {
        return Err(corrupt("format 1.3 artifact file set or length is invalid"));
    }
    Ok(())
}

fn file<'a>(artifact: &'a ArtifactRangeSnapshot, name: &str) -> Result<&'a ArtifactRangeFile> {
    artifact
        .files
        .get(name)
        .ok_or_else(|| corrupt(format!("partition artifact file is missing: {name}")))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_RUNTIME_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_RUNTIME_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_RUNTIME_LIMIT", message)
}
