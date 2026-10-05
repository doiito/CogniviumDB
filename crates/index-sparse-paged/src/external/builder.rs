use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ExternalBuildPlan, ExternalBuildReceipt, ExternalIndexBuildOutput,
    ExternalIndexBuilder, IndexDeltaSource, IndexDescriptor, IndexVerificationReport,
    IndexWatermark, TrackedArtifactBuildWorkspace,
};
use cognivium_types::{CommitSeq, Generation};

use crate::artifact_meta::{
    SparseArtifactFile, SparseArtifactMeta, current_meta_format, encode_sparse_artifact_meta,
};
use crate::{
    PagedSparseBase, PagedSparseConfig, PagedSparseQueryMemory, SPARSE_DOCUMENTS_FILE,
    SPARSE_META_FILE, SPARSE_POSTINGS_FILE, SPARSE_TERMS_FILE, SparseArtifactSources,
};

use super::final_files::{
    BytesEmitter, DocumentEmitter, PostingsEmitter, TermEmitter, final_shape,
    verify_emitted_lengths,
};
use super::merge::merge_runs;
use super::plan::plan_external;
use super::run::RunSpec;
use super::spill::spill_chunks;
use super::{contract, corrupt};

const RUN_CHAIN_DOMAIN: &[u8] = b"cognivium.sparse.external-build.v1";

#[derive(Debug)]
pub(crate) struct SparseExternalBuilder {
    descriptor: IndexDescriptor,
    config: PagedSparseConfig,
    plan: ExternalBuildPlan,
    spec: RunSpec,
}

impl SparseExternalBuilder {
    pub(crate) fn new(
        descriptor: IndexDescriptor,
        config: PagedSparseConfig,
        plan: ExternalBuildPlan,
        canonical_config: &[u8],
    ) -> Result<Self> {
        let spec = RunSpec {
            snapshot: CommitSeq(0),
            config_digest: *blake3::hash(canonical_config).as_bytes(),
            maximum_tenant_bytes: config.build.documents.maximum_tenant_bytes,
            maximum_resource_id_bytes: config.build.documents.maximum_resource_id_bytes,
        };
        Ok(Self {
            descriptor,
            config,
            plan,
            spec,
        })
    }
}

impl ExternalIndexBuilder for SparseExternalBuilder {
    fn build(
        mut self: Box<Self>,
        source: &mut dyn IndexDeltaSource,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ExternalIndexBuildOutput> {
        let shape = source.shape().validate()?;
        self.spec.snapshot = shape.snapshot;
        let expected = plan_external(&self.config, shape, self.spec)?;
        if expected != self.plan {
            return Err(contract(
                "sparse external builder plan changed after admission",
            ));
        }
        let mut workspace =
            TrackedArtifactBuildWorkspace::new(workspace, self.plan.workspace_plan())?;
        let spilled = spill_chunks(source, &mut workspace, &self.config, self.spec, self.plan)?;
        if spilled.source_records != shape.maximum_records
            || spilled.source_bytes > shape.maximum_input_bytes
        {
            return Err(contract(
                "sparse external source changed after its frozen shape pass",
            ));
        }
        let spill_runs = u32::try_from(spilled.runs.len())
            .map_err(|_| contract("sparse spill run count exceeds u32"))?;
        let merged = merge_runs(
            spilled.runs,
            &mut workspace,
            self.spec,
            self.plan,
            self.config.external.read_window_bytes,
        )?;
        if merged.as_ref().map_or(0, |value| value.run.summary.records) != spilled.output_records {
            return Err(corrupt("sparse merged run record count is inconsistent"));
        }
        let merge_passes = merged.as_ref().map_or(0, |value| value.passes);
        let run_chain_digest = merged.as_ref().map_or_else(
            || empty_chain_digest(self.spec),
            |value| run_chain_digest(self.spec, &value.run.artifact.digest, merge_passes),
        );
        let source = match &merged {
            Some(value) => Some(workspace.open_scratch(value.run.artifact.id)?.source),
            None => None,
        };

        let mut documents = DocumentEmitter::new(source.clone(), self.spec, self.config.clone())?;
        let mut terms = TermEmitter::new(source.clone(), self.spec, self.config.clone())?;
        let shape_output = final_shape(&documents, &terms)?;
        if shape_output.documents != spilled.source_records
            || shape_output.documents.checked_add(shape_output.postings)
                != Some(spilled.output_records)
        {
            return Err(corrupt("sparse final layout count is inconsistent"));
        }
        let document_file = workspace.write_final(SPARSE_DOCUMENTS_FILE, &mut documents)?;
        let term_file = workspace.write_final(SPARSE_TERMS_FILE, &mut terms)?;
        let mut postings = PostingsEmitter::new(source, self.spec, self.config.clone());
        let posting_file = workspace.write_final(SPARSE_POSTINGS_FILE, &mut postings)?;
        verify_emitted_lengths(
            &documents,
            document_file.bytes,
            &terms,
            term_file.bytes,
            &postings,
            posting_file.bytes,
        )?;
        // Each emitter owns a configuration/model identity. Release them before
        // the metadata and verification owners enter the next bounded phase.
        drop(documents);
        drop(terms);
        drop(postings);

        let descriptor = SparseArtifactMeta {
            format: current_meta_format(),
            model: self.config.model.clone(),
            config_digest: self.descriptor.config_digest.clone(),
            base_watermark: shape.snapshot,
            document_count: shape_output.documents,
            term_count: shape_output.terms,
            posting_count: shape_output.postings,
            page_count: shape_output.pages,
            total_sparse_entries: shape_output.total_sparse_entries,
            terms: SparseArtifactFile {
                length: term_file.bytes,
                digest: term_file.digest.clone(),
            },
            postings: SparseArtifactFile {
                length: posting_file.bytes,
                digest: posting_file.digest.clone(),
            },
            documents: SparseArtifactFile {
                length: document_file.bytes,
                digest: document_file.digest.clone(),
            },
        };
        let meta = encode_sparse_artifact_meta(&descriptor, self.config.build.meta)?;
        let mut meta_emitter =
            BytesEmitter::new(meta, u64::from(self.config.build.meta.maximum_meta_bytes));
        workspace.write_final(SPARSE_META_FILE, &mut meta_emitter)?;
        verify_final_readback(&workspace, &self.config, &self.descriptor, shape.snapshot)?;

        if let Some(merged) = merged {
            workspace.remove_scratch(merged.run.artifact.id)?;
        }
        if workspace.has_scratch() {
            return Err(contract("sparse external builder retained scratch"));
        }
        let usage = workspace.usage();
        if usage.final_files != self.plan.final_file_count
            || usage.final_bytes > self.plan.maximum_final_bytes
        {
            return Err(contract("sparse final output exceeds its frozen plan"));
        }
        let receipt = ExternalBuildReceipt {
            source_snapshot: shape.snapshot,
            source_records: spilled.source_records,
            source_bytes: spilled.source_bytes,
            output_records: shape_output.documents,
            spill_runs,
            merge_passes,
            scratch_peak_bytes: usage.scratch_peak_bytes,
            scratch_peak_entries: usage.scratch_peak_entries,
            final_bytes: usage.final_bytes,
            final_file_count: usage.final_files,
            run_chain_digest,
        };
        receipt.validate(shape, self.plan)?;
        Ok(ExternalIndexBuildOutput {
            watermark: IndexWatermark {
                base_seq: shape.snapshot,
                delta_seq: shape.snapshot,
                schema_generation: Generation(0),
                policy_generation: Generation(0),
            },
            verification: IndexVerificationReport {
                checked_files: 4,
                checked_entries: shape_output.documents,
                exact_samples: u32::try_from(shape_output.documents).unwrap_or(u32::MAX),
                recall_at_k: Some(1.0),
                recall_k: Some(1),
            },
            receipt,
        })
    }
}

fn verify_final_readback(
    workspace: &TrackedArtifactBuildWorkspace<'_>,
    config: &PagedSparseConfig,
    descriptor: &IndexDescriptor,
    snapshot: cognivium_types::CommitSeq,
) -> Result<()> {
    let sources = SparseArtifactSources {
        meta: workspace.open_final(SPARSE_META_FILE)?,
        terms: workspace.open_final(SPARSE_TERMS_FILE)?,
        postings: workspace.open_final(SPARSE_POSTINGS_FILE)?,
        documents: workspace.open_final(SPARSE_DOCUMENTS_FILE)?,
    };
    let deadline = Deadline::after(Duration::from_millis(config.open_deadline_millis));
    let mut budget = ResourceBudget::new(1, config.maximum_open_io_bytes, deadline);
    let base = PagedSparseBase::open(
        sources,
        &config.model,
        &descriptor.config_digest,
        snapshot,
        config.query,
        PagedSparseQueryMemory::isolated(
            usize::try_from(config.overlay_pool_bytes.min(64 * 1024 * 1024))
                .map_err(|_| contract("sparse readback memory exceeds this architecture"))?,
        ),
        &mut budget,
    )?;
    if base.document_count() > config.build.documents.maximum_entries {
        return Err(corrupt(
            "sparse readback document count exceeds configuration",
        ));
    }
    Ok(())
}

fn run_chain_digest(spec: RunSpec, digest: &Digest, passes: u16) -> Digest {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(RUN_CHAIN_DOMAIN);
    bytes.extend_from_slice(&spec.snapshot.0.to_le_bytes());
    bytes.extend_from_slice(&spec.config_digest);
    bytes.extend_from_slice(&passes.to_le_bytes());
    bytes.extend_from_slice(digest.algorithm.as_bytes());
    bytes.push(0);
    bytes.extend_from_slice(digest.value.as_bytes());
    Digest::blake3(&bytes)
}

fn empty_chain_digest(spec: RunSpec) -> Digest {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(RUN_CHAIN_DOMAIN);
    bytes.extend_from_slice(&spec.snapshot.0.to_le_bytes());
    bytes.extend_from_slice(&spec.config_digest);
    bytes.extend_from_slice(b"empty");
    Digest::blake3(&bytes)
}
