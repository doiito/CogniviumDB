//! Governed format 1.3 external builder.
//!
//! This module deliberately contains no retired disk-format branch. It turns
//! one profiled source into the canonical six-file partitioned generation.

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ExternalBuildPlan, ExternalBuildProfiler, ExternalBuildProjection,
    ExternalBuildReceipt, ExternalBuildSourceShape, ExternalIndexBuildOutput, ExternalIndexBuilder,
    IndexDeltaSource, IndexVerificationReport, IndexWatermark,
};
use cognivium_types::Generation;

use super::chunk::spill_chunks;
use super::merge::merge_runs;
use super::partitioned::emit_partitioned;
use super::plan::{ExternalPlanPolicy, build_partitioned_plan, maximum_source_run_bytes};
use super::profile::PagedVectorProfiler;
use super::run::{RunSpec, maximum_record_bytes};
use super::workspace::TrackedWorkspace;
use crate::{PagedVectorConfig, PagedVectorResources};

const RUN_CHAIN_DOMAIN: &[u8] = b"cognivium.vector.external-build.v1";

#[derive(Debug)]
pub(crate) struct PagedExternalBuilder {
    config: PagedVectorConfig,
    resources: PagedVectorResources,
    plan: ExternalBuildPlan,
    config_digest: [u8; 32],
}

impl PagedExternalBuilder {
    pub(crate) fn new(
        config: PagedVectorConfig,
        resources: PagedVectorResources,
        plan: ExternalBuildPlan,
        canonical_config: &[u8],
    ) -> Self {
        Self {
            config,
            resources,
            plan,
            config_digest: *blake3::hash(canonical_config).as_bytes(),
        }
    }
}

pub(crate) fn plan_for_with_resources(
    config: &PagedVectorConfig,
    resources: &PagedVectorResources,
    canonical_config: &[u8],
    source: ExternalBuildSourceShape,
    projection: Option<&ExternalBuildProjection>,
) -> Result<ExternalBuildPlan> {
    build_partitioned_plan(
        config,
        resources,
        source,
        projection,
        run_spec(config, canonical_config, source.snapshot)?,
        ExternalPlanPolicy::default(),
    )
}

impl ExternalIndexBuilder for PagedExternalBuilder {
    fn build(
        self: Box<Self>,
        source: &mut dyn IndexDeltaSource,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ExternalIndexBuildOutput> {
        let source_shape = source.shape().validate()?;
        let plan = self.plan.validate(source_shape)?;
        let spec = run_spec_from_digest(&self.config, self.config_digest, source_shape.snapshot)?;
        let projection = source.projection().cloned();
        let expected_plan = build_partitioned_plan(
            &self.config,
            &self.resources,
            source_shape,
            projection.as_ref(),
            spec,
            ExternalPlanPolicy::default(),
        )?;
        if plan != expected_plan {
            return Err(contract(
                "external builder plan is not the provider's frozen source plan",
            ));
        }

        let maximum_run_bytes = maximum_source_run_bytes(source_shape, spec, projection.as_ref())?;
        let mut workspace = TrackedWorkspace::new(workspace, plan.workspace_plan())?;
        let mut profiler = projection.as_ref().map(|projection| {
            PagedVectorProfiler::new(
                projection.provider.clone(),
                projection.config_digest.clone(),
                self.config.clone(),
            )
        });
        let spilled = spill_chunks(
            source,
            &mut workspace,
            &self.config,
            spec,
            plan,
            maximum_run_bytes,
            profiler
                .as_mut()
                .map(|value| value as &mut dyn ExternalBuildProfiler),
        )?;
        if let (Some(expected), Some(profiler)) = (projection.as_ref(), profiler) {
            let actual = Box::new(profiler).finish(source_shape)?;
            if &actual != expected {
                return Err(contract(
                    "external build source changed after its vector authority profile",
                ));
            }
        }

        let spill_runs = u32::try_from(spilled.runs.len())
            .map_err(|_| limit("external spill run count exceeds u32"))?;
        let merged = merge_runs(
            spilled.runs,
            &mut workspace,
            &self.config,
            spec,
            plan,
            maximum_run_bytes,
        )?;
        let merge_passes = merged.as_ref().map_or(0, |value| value.passes);
        let run_chain_digest = merged.as_ref().map_or_else(
            || empty_chain_digest(spec),
            |value| {
                run_chain_digest(
                    spec,
                    &value.run.artifact.digest,
                    &value.run.summary,
                    value.passes,
                )
            },
        );
        let partitioned = emit_partitioned(
            &self.config,
            &self.resources,
            &mut workspace,
            spec,
            merged,
            plan,
        )?;
        if workspace.has_scratch() {
            return Err(contract(
                "external builder retained scratch after final emission",
            ));
        }
        let usage = workspace.usage();
        if usage.final_files != plan.final_file_count
            || usage.final_bytes > plan.maximum_final_bytes
        {
            return Err(contract(
                "external final output disagrees with its frozen plan",
            ));
        }
        let watermark = IndexWatermark {
            base_seq: source_shape.snapshot,
            delta_seq: source_shape.snapshot,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        };
        Ok(ExternalIndexBuildOutput {
            watermark,
            verification: IndexVerificationReport {
                checked_files: usage.final_files,
                checked_entries: partitioned.records,
                exact_samples: u32::try_from(partitioned.records).unwrap_or(u32::MAX),
                recall_at_k: Some(1.0),
                recall_k: Some(1),
            },
            receipt: ExternalBuildReceipt {
                source_snapshot: source_shape.snapshot,
                source_records: spilled.source_records,
                source_bytes: spilled.source_bytes,
                output_records: partitioned.records,
                spill_runs,
                merge_passes,
                scratch_peak_bytes: usage.scratch_peak_bytes,
                scratch_peak_entries: usage.scratch_peak_entries,
                final_bytes: usage.final_bytes,
                final_file_count: usage.final_files,
                run_chain_digest,
            },
        })
    }
}

fn run_spec(
    config: &PagedVectorConfig,
    canonical_config: &[u8],
    snapshot: cognivium_types::CommitSeq,
) -> Result<RunSpec> {
    run_spec_from_digest(config, *blake3::hash(canonical_config).as_bytes(), snapshot)
}

fn run_spec_from_digest(
    config: &PagedVectorConfig,
    config_digest: [u8; 32],
    snapshot: cognivium_types::CommitSeq,
) -> Result<RunSpec> {
    RunSpec {
        dimension: config.dimension,
        metric: config.metric,
        curvature_bits: config.curvature.to_bits(),
        normalization: config.normalization,
        page_payload_bytes: config
            .data_page_bytes
            .max(maximum_record_bytes(config.dimension)?),
        snapshot,
        config_digest,
    }
    .validate()
}

fn run_chain_digest(
    spec: RunSpec,
    artifact: &Digest,
    summary: &super::run::RunSummary,
    passes: u16,
) -> Digest {
    let mut digest = blake3::Hasher::new();
    digest.update(RUN_CHAIN_DOMAIN);
    digest.update(&spec.snapshot.0.to_le_bytes());
    digest.update(&spec.config_digest);
    digest.update(&(artifact.algorithm.len() as u64).to_le_bytes());
    digest.update(artifact.algorithm.as_bytes());
    digest.update(&(artifact.value.len() as u64).to_le_bytes());
    digest.update(artifact.value.as_bytes());
    digest.update(&summary.records.to_le_bytes());
    digest.update(&summary.pages.to_le_bytes());
    digest.update(&summary.payload_bytes.to_le_bytes());
    digest.update(&summary.file_bytes.to_le_bytes());
    digest.update(&summary.first_key_digest);
    digest.update(&summary.last_key_digest);
    digest.update(&passes.to_le_bytes());
    Digest::from_blake3_bytes(*digest.finalize().as_bytes())
}

fn empty_chain_digest(spec: RunSpec) -> Digest {
    let mut digest = blake3::Hasher::new();
    digest.update(RUN_CHAIN_DOMAIN);
    digest.update(&spec.snapshot.0.to_le_bytes());
    digest.update(&spec.config_digest);
    digest.update(b"empty");
    Digest::from_blake3_bytes(*digest.finalize().as_bytes())
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_EXTERNAL_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_LIMIT", message)
}
