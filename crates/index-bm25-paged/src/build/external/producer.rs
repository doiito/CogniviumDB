use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::{
    Analyzer, ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFileEmitter, ExternalBuildPlan,
    ExternalBuildProjection, ExternalBuildReceipt, ExternalBuildSourceShape,
    ExternalIndexBuildOutput, ExternalIndexBuilder, FormatVersion, IndexDeltaSource,
    IndexDescriptor, IndexVerificationReport, IndexWatermark, ScratchArtifact,
};
use cognivium_types::{Generation, ProviderId};

use super::chunk::SpillRun;
use super::chunk::spill_chunks;
use super::layout::DirectorySpiller;
use super::merge::{MergeResult, merge_runs};
use super::plan::{ExternalPlanPolicy, build_plan, build_profiled_plan, run_spec};
use super::run::{RunEmitter, RunSpec};
use super::workspace::TrackedWorkspace;
use crate::build::ArtifactMetadata;
use crate::build_metrics::ExternalBuildStage;
use crate::config::MAX_METADATA_BYTES;
use crate::format::{
    DataStreamEmitter, DataStreamSummary, DirectoryStreamEmitter, DirectoryStreamPlan,
    empty_directory_plan, plan_data, plan_directory,
};
use crate::{DATA_FILE, DIRECTORY_FILE, META_FILE, PagedFullTextConfig, PagedFullTextResources};

const RUN_CHAIN_DOMAIN: &[u8] = b"cognivium.fulltext.external-build.v1";

#[derive(Debug)]
pub(crate) struct PagedExternalBuilder {
    config: PagedFullTextConfig,
    analyzer: Arc<dyn Analyzer>,
    resources: PagedFullTextResources,
    format: FormatVersion,
    plan: ExternalBuildPlan,
    canonical_config: Vec<u8>,
    provider: ProviderId,
    config_digest: Digest,
}

impl PagedExternalBuilder {
    pub(crate) fn new(
        config: PagedFullTextConfig,
        analyzer: Arc<dyn Analyzer>,
        resources: PagedFullTextResources,
        descriptor: &IndexDescriptor,
        plan: ExternalBuildPlan,
        canonical_config: &[u8],
    ) -> Self {
        Self {
            config,
            analyzer,
            resources,
            format: descriptor.format,
            plan,
            canonical_config: canonical_config.to_vec(),
            provider: descriptor.provider.clone(),
            config_digest: descriptor.config_digest.clone(),
        }
    }
}

pub(crate) fn profiled_plan_for(
    config: &PagedFullTextConfig,
    analyzer: &dyn Analyzer,
    canonical_config: &[u8],
    source: ExternalBuildSourceShape,
    projection: &ExternalBuildProjection,
    provider: &ProviderId,
    config_digest: &Digest,
) -> Result<ExternalBuildPlan> {
    projection.validate(source)?;
    if &projection.provider != provider || &projection.config_digest != config_digest {
        return Err(contract(
            "external projection does not bind provider and normalized config",
        ));
    }
    build_profiled_plan(
        config,
        analyzer.analyze_memory_bound(source.maximum_text_bytes)?,
        source,
        projection,
        run_spec(config, canonical_config, source.snapshot)?,
        ExternalPlanPolicy::default(),
    )
}

pub(crate) fn plan_for(
    config: &PagedFullTextConfig,
    analyzer: &dyn Analyzer,
    canonical_config: &[u8],
    source: ExternalBuildSourceShape,
) -> Result<ExternalBuildPlan> {
    let analyzer_memory = analyzer.analyze_memory_bound(source.maximum_text_bytes)?;
    build_plan(
        config,
        analyzer_memory,
        source,
        run_spec(config, canonical_config, source.snapshot)?,
        ExternalPlanPolicy::default(),
    )
}

impl ExternalIndexBuilder for PagedExternalBuilder {
    fn build(
        self: Box<Self>,
        source: &mut dyn IndexDeltaSource,
        workspace: &mut dyn cognivium_index_api::ArtifactBuildWorkspace,
    ) -> Result<ExternalIndexBuildOutput> {
        let metrics = self.resources.metrics.clone();
        metrics.measure_external_build(|| self.build_measured(source, workspace))
    }
}

impl PagedExternalBuilder {
    fn build_measured(
        self: Box<Self>,
        source: &mut dyn IndexDeltaSource,
        workspace: &mut dyn cognivium_index_api::ArtifactBuildWorkspace,
    ) -> Result<ExternalIndexBuildOutput> {
        let metrics = self.resources.metrics.clone();
        let (source_shape, plan, spec, projection) =
            metrics.measure_external_stage(ExternalBuildStage::PlanRevalidation, || {
                let source_shape = source.shape().validate()?;
                let plan = self.plan.validate(source_shape)?;
                let spec = run_spec(&self.config, &self.canonical_config, source_shape.snapshot)?;
                let projection = source.projection().cloned();
                let expected = match projection.as_ref() {
                    Some(projection) => profiled_plan_for(
                        &self.config,
                        self.analyzer.as_ref(),
                        &self.canonical_config,
                        source_shape,
                        projection,
                        &self.provider,
                        &self.config_digest,
                    )?,
                    None => build_plan(
                        &self.config,
                        self.analyzer
                            .analyze_memory_bound(source_shape.maximum_text_bytes)?,
                        source_shape,
                        spec,
                        ExternalPlanPolicy::default(),
                    )?,
                };
                if plan != expected {
                    return Err(contract(
                        "external builder plan is not the provider's frozen source plan",
                    ));
                }
                Ok((source_shape, plan, spec, projection))
            })?;
        let mut workspace = TrackedWorkspace::new(
            workspace,
            plan.maximum_scratch_bytes,
            plan.maximum_scratch_entries,
            plan.maximum_final_bytes,
            plan.final_file_count,
        )?;
        let spilled = metrics.measure_external_stage(ExternalBuildStage::SourceSpill, || {
            let spilled = spill_chunks(
                source,
                &mut workspace,
                self.analyzer.as_ref(),
                &self.config,
                spec,
                plan,
            )?;
            if let Some(projection) = &projection
                && (spilled.projection_digest.as_ref() != Some(&projection.projection_digest)
                    || spilled.primary_records > projection.maximum_primary_records
                    || spilled.primary_payload_bytes > projection.maximum_primary_payload_bytes)
            {
                return Err(contract(
                    "external build output changed after its authority profile",
                ));
            }
            Ok(spilled)
        })?;
        let spill_runs = u32::try_from(spilled.runs.len())
            .map_err(|_| limit("external spill run count exceeds u32"))?;
        let merged = metrics.measure_external_stage(ExternalBuildStage::SourceMerge, || {
            merge_runs(spilled.runs, &mut workspace, spec, plan)
        })?;
        let outcome = self.emit_final(&mut workspace, spec, merged, projection.as_ref())?;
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
        let receipt = ExternalBuildReceipt {
            source_snapshot: source_shape.snapshot,
            source_records: spilled.source_records,
            source_bytes: spilled.source_bytes,
            output_records: outcome.data.document_count,
            spill_runs,
            merge_passes: outcome.merge_passes,
            scratch_peak_bytes: usage.scratch_peak_bytes,
            scratch_peak_entries: usage.scratch_peak_entries,
            final_bytes: usage.final_bytes,
            final_file_count: usage.final_files,
            run_chain_digest: outcome.run_chain_digest,
        };
        receipt.validate(source_shape, plan)?;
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
                checked_entries: outcome.data.document_count,
                exact_samples: u32::try_from(outcome.data.document_count).unwrap_or(u32::MAX),
                recall_at_k: Some(1.0),
                recall_k: Some(1),
            },
            receipt,
        })
    }
}

impl PagedExternalBuilder {
    fn emit_final(
        &self,
        workspace: &mut TrackedWorkspace<'_>,
        spec: RunSpec,
        merged: Option<MergeResult>,
        projection: Option<&ExternalBuildProjection>,
    ) -> Result<BuildOutcome> {
        let metrics = self.resources.metrics.clone();
        let layout = metrics.measure_external_stage(ExternalBuildStage::DirectoryLayout, || {
            self.prepare_directory_layout(workspace, spec, merged, projection)
        })?;
        let merged = metrics.measure_external_stage(ExternalBuildStage::DirectoryMerge, || {
            self.prepare_directory_merge(workspace, spec, layout)
        })?;
        metrics.measure_external_stage(ExternalBuildStage::FinalEmitVerifyRetire, || {
            self.emit_verify_retire(workspace, spec, merged)
        })
    }

    fn prepare_directory_layout(
        &self,
        workspace: &mut TrackedWorkspace<'_>,
        spec: RunSpec,
        merged: Option<MergeResult>,
        projection: Option<&ExternalBuildProjection>,
    ) -> Result<DirectoryLayoutOutcome> {
        let source_passes = merged.as_ref().map_or(0, |value| value.passes);
        let (data_artifact, empty) = match merged {
            Some(value) => (value.run.artifact, false),
            None => {
                let mut emitter = RunEmitter::from_records(spec, Vec::new())?;
                (workspace.write_scratch(&mut emitter)?, true)
            }
        };
        let data_source = workspace.open_scratch(data_artifact.id)?.source;
        let mut reader = super::run::RunReader::open(data_source.clone(), spec)?;
        let mut directory_spiller = DirectorySpiller::new(workspace, spec, self.plan);
        let data_plan = plan_data(
            &mut reader,
            &self.config,
            &self.resources.page_codecs,
            |entry| directory_spiller.push(entry),
        )?;
        let (directory_runs, directory_records, directory_payload_bytes) =
            directory_spiller.finish()?;
        if directory_records != data_plan.directory_entry_count {
            return Err(corrupt("directory spill count disagrees with data layout"));
        }
        if let Some(projection) = projection
            && (directory_records > projection.maximum_auxiliary_records
                || directory_payload_bytes > projection.maximum_auxiliary_payload_bytes)
        {
            return Err(contract(
                "external directory output changed after its authority profile",
            ));
        }
        Ok(DirectoryLayoutOutcome {
            source_passes,
            data_artifact,
            data_source,
            data_plan,
            directory_runs,
            empty,
        })
    }

    fn prepare_directory_merge(
        &self,
        workspace: &mut TrackedWorkspace<'_>,
        spec: RunSpec,
        layout: DirectoryLayoutOutcome,
    ) -> Result<DirectoryMergeOutcome> {
        let directory_merged = merge_runs(layout.directory_runs, workspace, spec, self.plan)?;
        let directory_passes = directory_merged.as_ref().map_or(0, |value| value.passes);
        let merge_passes = layout
            .source_passes
            .checked_add(directory_passes)
            .filter(|passes| *passes <= self.plan.maximum_merge_passes)
            .ok_or_else(|| limit("combined external merge passes exceed the frozen plan"))?;
        let directory_source = directory_merged
            .as_ref()
            .map(|value| value.run.artifact.source.clone());
        let directory_plan = match &directory_source {
            Some(source) => plan_directory(source.clone(), spec, &self.config)?,
            None => empty_directory_plan(),
        };
        if directory_plan.entry_count != layout.data_plan.directory_entry_count {
            return Err(corrupt("directory layout count disagrees with data layout"));
        }
        Ok(DirectoryMergeOutcome {
            data_artifact: layout.data_artifact,
            data_source: layout.data_source,
            data_plan: layout.data_plan,
            directory_merged,
            directory_source,
            directory_plan,
            merge_passes,
            empty: layout.empty,
        })
    }

    fn emit_verify_retire(
        &self,
        workspace: &mut TrackedWorkspace<'_>,
        spec: RunSpec,
        merged: DirectoryMergeOutcome,
    ) -> Result<BuildOutcome> {
        let mut data = DataStreamEmitter::new(
            merged.data_source,
            spec,
            self.config.clone(),
            self.resources.page_codecs.clone(),
            merged.data_plan,
        );
        let data_file = workspace.write_final(DATA_FILE, &mut data)?;
        if data.summary() != Some(merged.data_plan)
            || data_file.bytes != merged.data_plan.file_bytes
        {
            return Err(corrupt("final data bytes disagree with its layout"));
        }
        let mut directory = DirectoryStreamEmitter::new(
            merged.directory_source,
            spec,
            self.config.clone(),
            merged.directory_plan,
        );
        let directory_file = workspace.write_final(DIRECTORY_FILE, &mut directory)?;
        if directory_file.bytes != merged.directory_plan.file_bytes {
            return Err(corrupt("final directory bytes disagree with its layout"));
        }
        self.write_metadata(workspace, merged.data_plan, directory_file.bytes)?;
        let chain = run_chain_digest(
            spec,
            &merged.data_artifact.digest,
            merged
                .directory_merged
                .as_ref()
                .map(|value| &value.run.artifact.digest),
            merged.merge_passes,
            merged.empty,
        );
        if let Some(value) = merged.directory_merged {
            workspace.remove_scratch(value.run.artifact.id)?;
        }
        workspace.remove_scratch(merged.data_artifact.id)?;
        Ok(BuildOutcome {
            data: merged.data_plan,
            merge_passes: merged.merge_passes,
            run_chain_digest: chain,
        })
    }

    fn write_metadata(
        &self,
        workspace: &mut TrackedWorkspace<'_>,
        data: DataStreamSummary,
        directory_bytes: u64,
    ) -> Result<()> {
        let metadata = ArtifactMetadata {
            format: self.format,
            config: self.config.clone(),
            analyzer_id: self.analyzer.analyzer_id(),
            analyzer_version: self.analyzer.version(),
            analyzer_config_digest: self.analyzer.config_digest(),
            document_count: data.document_count,
            term_count: data.term_count,
            tenant_count: data.tenant_count,
            directory_entry_count: data.directory_entry_count,
            page_count: data.page_count,
            raw_pages: data.raw_pages,
            compressed_pages: data.compressed_pages,
            directory_bytes,
            data_bytes: data.file_bytes,
        };
        let bytes = serde_json::to_vec(&metadata)
            .map_err(|error| StableError::new("INDEX_FORMAT", error.to_string()))?;
        if bytes.len() > MAX_METADATA_BYTES {
            return Err(limit("external metadata exceeds its byte limit"));
        }
        let mut emitter = BytesEmitter(bytes);
        workspace.write_final(META_FILE, &mut emitter)?;
        Ok(())
    }
}

#[derive(Debug)]
struct BuildOutcome {
    data: DataStreamSummary,
    merge_passes: u16,
    run_chain_digest: Digest,
}

#[derive(Debug)]
struct DirectoryLayoutOutcome {
    source_passes: u16,
    data_artifact: ScratchArtifact,
    data_source: Arc<dyn ArtifactByteSource>,
    data_plan: DataStreamSummary,
    directory_runs: Vec<SpillRun>,
    empty: bool,
}

#[derive(Debug)]
struct DirectoryMergeOutcome {
    data_artifact: ScratchArtifact,
    data_source: Arc<dyn ArtifactByteSource>,
    data_plan: DataStreamSummary,
    directory_merged: Option<MergeResult>,
    directory_source: Option<Arc<dyn ArtifactByteSource>>,
    directory_plan: DirectoryStreamPlan,
    merge_passes: u16,
    empty: bool,
}

#[derive(Debug)]
struct BytesEmitter(Vec<u8>);

impl ArtifactFileEmitter for BytesEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.0.len() as u64
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        output
            .write_all(&self.0)
            .map_err(|error| StableError::new("PAGED_FULLTEXT_STREAM_IO", error.to_string()))
    }
}

fn run_chain_digest(
    spec: RunSpec,
    data: &Digest,
    directory: Option<&Digest>,
    passes: u16,
    empty: bool,
) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(RUN_CHAIN_DOMAIN);
    hasher.update(&spec.snapshot.0.to_le_bytes());
    hasher.update(&spec.config_digest);
    update_digest(&mut hasher, data);
    if let Some(directory) = directory {
        update_digest(&mut hasher, directory);
    }
    hasher.update(&passes.to_le_bytes());
    hasher.update(&[u8::from(empty)]);
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    hasher.update(&(digest.algorithm.len() as u64).to_le_bytes());
    hasher.update(digest.algorithm.as_bytes());
    hasher.update(&(digest.value.len() as u64).to_le_bytes());
    hasher.update(digest.value.as_bytes());
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_EXTERNAL_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_EXTERNAL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_LIMIT", message)
}
