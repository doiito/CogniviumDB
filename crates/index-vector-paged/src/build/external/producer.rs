use std::collections::BTreeMap;
use std::io::Write;

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactFileEmitter, ExternalBuildPlan, ExternalBuildReceipt,
    ExternalBuildSourceShape, ExternalIndexBuildOutput, ExternalIndexBuilder, FormatVersion,
    IndexDeltaSource, IndexVerificationReport, IndexWatermark,
};
use cognivium_types::Generation;

use super::branches::BranchEmitter;
use super::chunk::spill_chunks;
use super::final_data::VerifiedFinalDataEmitter;
use super::final_directory::{
    DirectFinalDirectoryEmitter, HierarchicalFinalDirectoryEmitter, requires_hierarchical,
};
use super::final_route::VerifiedFinalRouteEmitter;
use super::layout::LayoutEmitter;
use super::merge::{MergeResult, merge_runs};
use super::plan::{ExternalPlanPolicy, build_plan_versioned};
use super::run::{RunSpec, maximum_record_bytes};
use super::workspace::TrackedWorkspace;
use crate::config::MAX_METADATA_BYTES;
use crate::format::{
    DataBuildSummary, DataStreamSummary, PageRouteSummary, encode_page_route_header,
    maximum_data_bytes, maximum_directory_bytes, maximum_routed_directory_bytes, write_data,
    write_directory, write_routed_directory,
};
use crate::model::{DocumentKey, VectorRecord};
use crate::{
    ArtifactMetadata, DATA_FILE, DIRECTORY_FILE, META_FILE, PAGE_ROUTE_FILE, PageRouteMetadata,
    PagedVectorConfig, PagedVectorResources,
};

const RUN_CHAIN_DOMAIN: &[u8] = b"cognivium.vector.external-build.v1";

#[derive(Debug)]
pub(crate) struct PagedExternalBuilder {
    config: PagedVectorConfig,
    resources: PagedVectorResources,
    format: FormatVersion,
    plan: ExternalBuildPlan,
    config_digest: [u8; 32],
}

impl PagedExternalBuilder {
    pub(crate) fn new(
        config: PagedVectorConfig,
        resources: PagedVectorResources,
        format: FormatVersion,
        plan: ExternalBuildPlan,
        canonical_config: &[u8],
    ) -> Self {
        Self {
            config,
            resources,
            format,
            plan,
            config_digest: *blake3::hash(canonical_config).as_bytes(),
        }
    }
}

pub(crate) fn plan_for(
    config: &PagedVectorConfig,
    canonical_config: &[u8],
    source: ExternalBuildSourceShape,
    format: FormatVersion,
) -> Result<ExternalBuildPlan> {
    let spec = run_spec(config, canonical_config, source.snapshot)?;
    build_plan_versioned(
        config,
        source,
        spec,
        ExternalPlanPolicy::default(),
        format.minor == 1,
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
        let expected_plan = build_plan_versioned(
            &self.config,
            source_shape,
            spec,
            ExternalPlanPolicy::default(),
            self.format.minor == 1,
        )?;
        if plan != expected_plan {
            return Err(contract(
                "external builder plan is not the provider's frozen source plan",
            ));
        }
        let mut workspace = TrackedWorkspace::new(workspace, plan.workspace_plan())?;
        let spilled = spill_chunks(source, &mut workspace, &self.config, spec, plan)?;
        let spill_runs = u32::try_from(spilled.runs.len())
            .map_err(|_| limit("external spill run count exceeds u32"))?;
        let merged = merge_runs(spilled.runs, &mut workspace, &self.config, spec, plan)?;

        let outcome = match merged {
            Some(merged) => self.emit_merged(&mut workspace, spec, merged)?,
            None => self.emit_empty(&mut workspace, spec)?,
        };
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
                checked_entries: outcome.records,
                exact_samples: u32::try_from(outcome.records).unwrap_or(u32::MAX),
                recall_at_k: Some(1.0),
                recall_k: Some(1),
            },
            receipt: ExternalBuildReceipt {
                source_snapshot: source_shape.snapshot,
                source_records: spilled.source_records,
                source_bytes: spilled.source_bytes,
                output_records: outcome.records,
                spill_runs,
                merge_passes: outcome.merge_passes,
                scratch_peak_bytes: usage.scratch_peak_bytes,
                scratch_peak_entries: usage.scratch_peak_entries,
                final_bytes: usage.final_bytes,
                final_file_count: usage.final_files,
                run_chain_digest: outcome.run_chain_digest,
            },
        })
    }
}

impl PagedExternalBuilder {
    fn emit_merged(
        &self,
        workspace: &mut TrackedWorkspace<'_>,
        spec: RunSpec,
        merged: MergeResult,
    ) -> Result<BuildOutcome> {
        validate_output_plan(merged.data_plan, &self.config)?;
        let run = workspace.open_scratch(merged.run.artifact.id)?;
        let mut layout_emitter = LayoutEmitter::new(
            run.source,
            spec,
            merged.data_plan,
            &self.config,
            &self.resources.page_codecs,
            self.format.minor == 1,
        )?;
        let layout_artifact = workspace.write_scratch(&mut layout_emitter)?;
        let layout = layout_emitter
            .summary()
            .ok_or_else(|| corrupt("layout emitter returned no summary"))?;
        if layout_artifact.bytes != layout.file_bytes {
            return Err(corrupt("layout bytes disagree with workspace receipt"));
        }

        let branch = if requires_hierarchical(layout)? {
            let layout_source = workspace.open_scratch(layout_artifact.id)?.source;
            let mut emitter =
                BranchEmitter::new(layout_source, layout, spec, merged.data_plan, &self.config)?;
            let artifact = workspace.write_scratch(&mut emitter)?;
            let summary = emitter
                .summary()
                .ok_or_else(|| corrupt("branch emitter returned no summary"))?;
            if artifact.bytes != summary.file_bytes {
                return Err(corrupt("branch bytes disagree with workspace receipt"));
            }
            Some((artifact, summary))
        } else {
            None
        };

        let run_source = workspace.open_scratch(merged.run.artifact.id)?.source;
        let mut data = VerifiedFinalDataEmitter::new(
            run_source,
            spec,
            &self.config,
            &self.resources.page_codecs,
            layout.data,
        )?;
        let data_file = workspace.write_final(DATA_FILE, &mut data)?;
        let data_summary = data
            .summary()
            .ok_or_else(|| corrupt("final data emitter returned no summary"))?;
        if data_file.bytes != data_summary.file_bytes {
            return Err(corrupt("final data bytes disagree with workspace receipt"));
        }

        let route_summary = if let Some(expected_route) = layout.route {
            let run_source = workspace.open_scratch(merged.run.artifact.id)?.source;
            let mut route = VerifiedFinalRouteEmitter::new(
                run_source,
                spec,
                merged.data_plan,
                &self.config,
                &self.resources.page_codecs,
                layout.data,
                expected_route,
            )?;
            let file = workspace.write_final(PAGE_ROUTE_FILE, &mut route)?;
            let summary = route
                .summary()
                .ok_or_else(|| corrupt("final route emitter returned no summary"))?;
            if file.bytes != summary.summary.file_bytes {
                return Err(corrupt("final route bytes disagree with workspace receipt"));
            }
            Some(summary)
        } else {
            None
        };

        let directory_file = match &branch {
            Some((branch_artifact, branches)) => {
                let layout_source = workspace.open_scratch(layout_artifact.id)?.source;
                let branch_source = workspace.open_scratch(branch_artifact.id)?.source;
                let mut directory = HierarchicalFinalDirectoryEmitter::new(
                    layout_source,
                    branch_source,
                    spec,
                    merged.data_plan,
                    &self.config,
                    layout,
                    *branches,
                )?;
                let file = workspace.write_final(DIRECTORY_FILE, &mut directory)?;
                verify_directory(file.bytes, directory.summary())?;
                file
            }
            None => {
                let layout_source = workspace.open_scratch(layout_artifact.id)?.source;
                let mut directory = DirectFinalDirectoryEmitter::new(
                    layout_source,
                    spec,
                    merged.data_plan,
                    &self.config,
                    layout,
                )?;
                let file = workspace.write_final(DIRECTORY_FILE, &mut directory)?;
                verify_directory(file.bytes, directory.summary())?;
                file
            }
        };
        self.write_metadata(
            workspace,
            merged.data_plan.record_count,
            data_summary,
            directory_file.bytes,
            route_summary,
        )?;

        if let Some((artifact, _)) = branch {
            workspace.remove_scratch(artifact.id)?;
        }
        workspace.remove_scratch(layout_artifact.id)?;
        workspace.remove_scratch(merged.run.artifact.id)?;

        Ok(BuildOutcome {
            records: merged.data_plan.record_count,
            merge_passes: merged.passes,
            run_chain_digest: run_chain_digest(
                spec,
                &merged.run.artifact.digest,
                &merged.run.summary,
                merged.passes,
            ),
        })
    }

    fn emit_empty(
        &self,
        workspace: &mut TrackedWorkspace<'_>,
        spec: RunSpec,
    ) -> Result<BuildOutcome> {
        let records = BTreeMap::<DocumentKey, VectorRecord>::new();
        let mut data_summary = None;
        let mut data = EmptyDataEmitter {
            records: &records,
            config: &self.config,
            resources: &self.resources,
            maximum_bytes: maximum_data_bytes(&records, &self.config)?,
            summary: &mut data_summary,
        };
        let data_file = workspace.write_final(DATA_FILE, &mut data)?;
        let summary = data_summary
            .take()
            .ok_or_else(|| corrupt("empty data emitter returned no summary"))?;
        if data_file.bytes != summary.file_bytes {
            return Err(corrupt("empty data bytes disagree with workspace receipt"));
        }
        let routed = self.format.minor == 1;
        let mut directory = EmptyDirectoryEmitter {
            locations: &summary.locations,
            config: &self.config,
            maximum_bytes: if routed {
                maximum_routed_directory_bytes(&summary.locations, &self.config)?
            } else {
                maximum_directory_bytes(&summary.locations, &self.config)?
            },
            routed,
            emitted_bytes: None,
        };
        let directory_file = workspace.write_final(DIRECTORY_FILE, &mut directory)?;
        if directory.emitted_bytes != Some(directory_file.bytes) {
            return Err(corrupt(
                "empty directory bytes disagree with workspace receipt",
            ));
        }
        let route_summary = if routed {
            let summary = PageRouteSummary {
                file_bytes: 128,
                ..PageRouteSummary::default()
            };
            let bytes = encode_page_route_header(summary, self.config.directory_leaf_bytes)?;
            let mut route = BytesEmitter { bytes };
            let file = workspace.write_final(PAGE_ROUTE_FILE, &mut route)?;
            if file.bytes != summary.file_bytes {
                return Err(corrupt("empty route bytes disagree with workspace receipt"));
            }
            Some(super::final_data::FinalRouteLayout {
                summary,
                node_digest: *blake3::hash(&[]).as_bytes(),
                location_digest: *crate::format::route_location_digest().finalize().as_bytes(),
            })
        } else {
            None
        };
        let stream = DataStreamSummary {
            tenant_count: 0,
            page_count: summary.page_count,
            raw_pages: summary.raw_pages,
            compressed_pages: summary.compressed_pages,
            file_bytes: summary.file_bytes,
        };
        self.write_metadata(workspace, 0, stream, directory_file.bytes, route_summary)?;
        Ok(BuildOutcome {
            records: 0,
            merge_passes: 0,
            run_chain_digest: empty_chain_digest(spec),
        })
    }

    fn write_metadata(
        &self,
        workspace: &mut TrackedWorkspace<'_>,
        records: u64,
        data: DataStreamSummary,
        directory_bytes: u64,
        route: Option<super::final_data::FinalRouteLayout>,
    ) -> Result<()> {
        let metadata = ArtifactMetadata {
            format: self.format,
            config: self.config.clone(),
            vector_count: records,
            tenant_count: data.tenant_count,
            page_count: data.page_count,
            directory_bytes,
            data_bytes: data.file_bytes,
            raw_pages: data.raw_pages,
            compressed_pages: data.compressed_pages,
            page_route: route.map(|route| PageRouteMetadata {
                bytes: route.summary.file_bytes,
                nodes: route.summary.node_count,
                leaves: route.summary.leaf_count,
                entries: route.summary.entry_count,
                maximum_height: route.summary.maximum_height,
            }),
        };
        let bytes = serde_json::to_vec(&metadata)
            .map_err(|error| StableError::new("INDEX_FORMAT", error.to_string()))?;
        if bytes.len() > MAX_METADATA_BYTES {
            return Err(limit("external metadata exceeds its byte limit"));
        }
        let mut emitter = BytesEmitter { bytes };
        workspace.write_final(META_FILE, &mut emitter)?;
        Ok(())
    }
}

#[derive(Debug)]
struct BuildOutcome {
    records: u64,
    merge_passes: u16,
    run_chain_digest: Digest,
}

#[derive(Debug)]
struct EmptyDataEmitter<'a> {
    records: &'a BTreeMap<DocumentKey, VectorRecord>,
    config: &'a PagedVectorConfig,
    resources: &'a PagedVectorResources,
    maximum_bytes: u64,
    summary: &'a mut Option<DataBuildSummary>,
}

impl ArtifactFileEmitter for EmptyDataEmitter<'_> {
    fn maximum_bytes(&self) -> u64 {
        self.maximum_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.summary.is_some() {
            return Err(contract("empty data emitter cannot be consumed twice"));
        }
        *self.summary = Some(write_data(
            self.records,
            self.config,
            &self.resources.page_codecs,
            output,
        )?);
        Ok(())
    }
}

#[derive(Debug)]
struct EmptyDirectoryEmitter<'a> {
    locations: &'a [(String, crate::model::TenantLocation)],
    config: &'a PagedVectorConfig,
    maximum_bytes: u64,
    routed: bool,
    emitted_bytes: Option<u64>,
}

impl ArtifactFileEmitter for EmptyDirectoryEmitter<'_> {
    fn maximum_bytes(&self) -> u64 {
        self.maximum_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.emitted_bytes.is_some() {
            return Err(contract("empty directory emitter cannot be consumed twice"));
        }
        self.emitted_bytes = Some(if self.routed {
            write_routed_directory(self.locations, self.config, 0, output)?
        } else {
            write_directory(self.locations, self.config, 0, output)?
        });
        Ok(())
    }
}

#[derive(Debug)]
struct BytesEmitter {
    bytes: Vec<u8>,
}

impl ArtifactFileEmitter for BytesEmitter {
    fn maximum_bytes(&self) -> u64 {
        MAX_METADATA_BYTES as u64
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        output
            .write_all(&self.bytes)
            .map_err(|error| StableError::new("ARTIFACT_STREAM_IO", error.to_string()))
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

fn validate_output_plan(plan: crate::format::DataPlan, config: &PagedVectorConfig) -> Result<()> {
    if plan.record_count > config.max_documents
        || plan.tenant_count > config.max_tenants
        || plan.page_count > config.max_pages
    {
        return Err(limit(
            "external output exceeds configured cardinality limits",
        ));
    }
    Ok(())
}

fn verify_directory(
    file_bytes: u64,
    summary: Option<crate::format::DirectoryStreamSummary>,
) -> Result<()> {
    let summary = summary.ok_or_else(|| corrupt("final directory emitter returned no summary"))?;
    if file_bytes != summary.file_bytes {
        return Err(corrupt(
            "final directory bytes disagree with workspace receipt",
        ));
    }
    Ok(())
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

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_EXTERNAL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_LIMIT", message)
}
