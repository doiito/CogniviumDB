use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use cognivium_common::{Deadline, Digest, ResourceBudget, Result, StableError};
use cognivium_index_api::sparse::{
    SparseDocument, SparseDocumentKey, SparseEmbedding, SparseEntry, SparseIndexQuery,
    SparseInferenceUsage, SparseModelIdentity, SparseOutputTransform,
};
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactStore, ExternalBuildSourceShape, FormatVersion,
    IndexDelta, IndexDeltaSource, IndexDescriptor, IndexIntegrityDepth, IndexProvider,
    IndexWatermark, descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_index_sparse_paged::{
    BufferedSparseArtifactLimits, DocumentDirectoryLimits, PagedSparseConfig,
    PagedSparseIndexProvider, PagedSparseQueryLimits, PagedSparseResources,
    PostingArtifactBuildLimits, PostingExtentReadLimits, PostingPageLimits,
    SparseArtifactMetaLimits, SparseDeltaLimits, SparseExternalBuildConfig, TermDirectoryLimits,
};
use cognivium_testkit::benchmark::{
    command, distribution, process_io_counters, report_from_env, write_report,
};
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};
use serde_json::json;

const DEFAULT_DOCUMENTS: usize = 10_000;
const DEFAULT_NON_ZERO: usize = 16;
const DEFAULT_SAMPLES: usize = 30;
const VOCABULARY_SIZE: u32 = 32_768;
const RUNTIME_BYTES: usize = 512 * 1024 * 1024;
const QUERY_POOL_BYTES: usize = 256 * 1024 * 1024;

#[derive(Debug)]
struct GeneratedSparseSource {
    shape: ExternalBuildSourceShape,
    documents: usize,
    non_zero: usize,
    next: usize,
    model: SparseModelIdentity,
}

impl GeneratedSparseSource {
    fn new(documents: usize, non_zero: usize, model: SparseModelIdentity) -> Self {
        let sample = sparse_document(0, non_zero, &model, CommitSeq(documents as u64));
        let record_bytes = sparse_record_bytes(&sample);
        Self {
            shape: ExternalBuildSourceShape {
                snapshot: CommitSeq(documents as u64),
                maximum_records: documents as u64,
                maximum_input_bytes: record_bytes.checked_mul(documents as u64).unwrap(),
                maximum_record_bytes: record_bytes,
                maximum_text_bytes: sample.embedding.usage.input_bytes,
            },
            documents,
            non_zero,
            next: 0,
            model,
        }
    }
}

impl IndexDeltaSource for GeneratedSparseSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn next(&mut self) -> Result<Option<IndexDelta>> {
        Err(StableError::new(
            "PERF_TYPED_SOURCE",
            "learned-sparse benchmark source is typed",
        ))
    }

    fn next_sparse(&mut self) -> Result<Option<SparseDocument>> {
        if self.next == self.documents {
            return Ok(None);
        }
        let document = sparse_document(self.next, self.non_zero, &self.model, self.shape.snapshot);
        self.next += 1;
        Ok(Some(document))
    }
}

#[derive(Debug)]
struct Sample {
    build_ns: u64,
    open_ns: u64,
    query_ns: u64,
    scrub_ns: u64,
    artifact_bytes: u64,
    result_digest: Digest,
    process_read_bytes: Option<u64>,
    process_write_bytes: Option<u64>,
    process_read_calls: Option<u64>,
    process_write_calls: Option<u64>,
    high_water_kib: u64,
    receipt: serde_json::Value,
    workspace: serde_json::Value,
    plan: serde_json::Value,
}

#[test]
#[ignore = "requires persistent COGNIVIUM_SPARSE_EXTERNAL_ROOT and a new report"]
fn persistent_sparse_external_build_open_query_scrub_profile() {
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_SPARSE_EXTERNAL_ROOT")
            .expect("persistent learned-sparse benchmark root required"),
    )
    .unwrap();
    assert_persistent(&root);
    let documents = positive_env("COGNIVIUM_SPARSE_EXTERNAL_DOCUMENTS", DEFAULT_DOCUMENTS);
    let non_zero = positive_env("COGNIVIUM_SPARSE_EXTERNAL_NON_ZERO", DEFAULT_NON_ZERO);
    let samples = positive_env("COGNIVIUM_SPARSE_EXTERNAL_SAMPLES", DEFAULT_SAMPLES);
    assert!(documents <= 1_000_000);
    assert!((1..=128).contains(&non_zero));
    let total_entries = documents.checked_mul(non_zero).unwrap();
    assert!(total_entries <= u32::MAX as usize);

    let (report, mut environment) = report_from_env("COGNIVIUM_SPARSE_EXTERNAL_REPORT").unwrap();
    environment["benchmark_root"] = json!(root);
    environment["filesystem"] =
        json!(command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap());
    environment["cache_state"] = json!(
        "fresh Store namespaces and handles; no privileged host cache eviction; temperature uncontrolled"
    );
    let source_status = command("git", &["status", "--porcelain"]).unwrap();
    let source_dirty = source_status
        .lines()
        .any(|line| !line.trim_end().ends_with(".gitignore"));

    let model = model_identity();
    let config = sparse_config(documents, non_zero, model.clone());
    let mut results = Vec::with_capacity(samples);
    for _ in 0..samples {
        results.push(run_sample(
            &root,
            documents,
            non_zero,
            model.clone(),
            config.clone(),
        ));
    }
    let expected_digest = &results[0].result_digest;
    assert!(
        results
            .iter()
            .all(|sample| &sample.result_digest == expected_digest)
    );
    let build = results
        .iter()
        .map(|sample| sample.build_ns)
        .collect::<Vec<_>>();
    let open = results
        .iter()
        .map(|sample| sample.open_ns)
        .collect::<Vec<_>>();
    let query = results
        .iter()
        .map(|sample| sample.query_ns)
        .collect::<Vec<_>>();
    let scrub = results
        .iter()
        .map(|sample| sample.scrub_ns)
        .collect::<Vec<_>>();
    let artifact_bytes = results
        .iter()
        .map(|sample| sample.artifact_bytes)
        .collect::<Vec<_>>();
    let process_read_bytes = results
        .iter()
        .map(|sample| sample.process_read_bytes)
        .collect::<Vec<_>>();
    let process_write_bytes = results
        .iter()
        .map(|sample| sample.process_write_bytes)
        .collect::<Vec<_>>();
    let process_read_calls = results
        .iter()
        .map(|sample| sample.process_read_calls)
        .collect::<Vec<_>>();
    let process_write_calls = results
        .iter()
        .map(|sample| sample.process_write_calls)
        .collect::<Vec<_>>();
    let high_water_kib = results
        .iter()
        .map(|sample| sample.high_water_kib)
        .collect::<Vec<_>>();
    let production_shape = documents >= DEFAULT_DOCUMENTS
        && non_zero >= DEFAULT_NON_ZERO
        && samples >= DEFAULT_SAMPLES;

    write_report(
        report,
        &json!({
            "schema":"cognivium.learned-sparse.external-performance.v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "source_dirty":source_dirty,
            "excluded_user_worktree_paths":[".gitignore"],
            "environment":environment,
            "documents":documents,
            "non_zero_per_document":non_zero,
            "samples":samples,
            "validation_tier":if production_shape { "persistent-regression" } else { "smoke-only" },
            "timed_scope":"synthetic typed source generation, External plan admission, spill/merge/final and durable publication; verified-range open, one typed query and FullArtifact scrub timed separately; real model inference excluded",
            "build":distribution(&build),
            "open":distribution(&open),
            "query":distribution(&query),
            "scrub":distribution(&scrub),
            "artifact_bytes":artifact_bytes,
            "process_storage_read_bytes":process_read_bytes,
            "process_storage_write_bytes":process_write_bytes,
            "process_read_calls":process_read_calls,
            "process_write_calls":process_write_calls,
            "process_high_water_kib":high_water_kib,
            "representative_plan":results[0].plan,
            "representative_receipt":results[0].receipt,
            "representative_workspace":results[0].workspace,
            "result_digest":expected_digest,
            "limitations":[
                "synthetic sparse documents exclude tokenizer and model inference cost",
                "shared virtual ext4 is not a certified physical HDD",
                "no privileged cache eviction; physical read counters may remain zero",
                "single build/query concurrency; rebuild/backup interference is not covered",
                "native ARM64 requires a separate native run"
            ]
        }),
    )
    .unwrap();
}

fn run_sample(
    root: &Path,
    documents: usize,
    non_zero: usize,
    model: SparseModelIdentity,
    config: PagedSparseConfig,
) -> Sample {
    let workspace = tempfile::Builder::new()
        .prefix("learned-sparse-external-")
        .tempdir_in(root)
        .unwrap();
    let provider = PagedSparseIndexProvider::new(
        ProviderId::parse("builtin.sparse.paged").unwrap(),
        PagedSparseResources::isolated(QUERY_POOL_BYTES),
    );
    let normalized = provider
        .normalize_config(&serde_json::to_vec(&config).unwrap())
        .unwrap();
    let descriptor = IndexDescriptor {
        id: IndexId::parse("claim-sparse-benchmark").unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Claim,
        capabilities: provider.capabilities(),
        format: cognivium_index_sparse_paged::PAGED_SPARSE_FORMAT,
        generation: Generation(1),
        config_digest: provider.validate(&normalized).unwrap(),
    };
    let mut source = GeneratedSparseSource::new(documents, non_zero, model.clone());
    let shape = source.shape();
    let plan = provider
        .external_build_plan(&descriptor, &normalized, shape)
        .unwrap();
    let runtime = IndexMemoryRuntime::isolated(RUNTIME_BYTES);
    let store = LocalArtifactStore::open(workspace.path().join("artifacts")).unwrap();
    let io_before = process_io_counters();
    let started = Instant::now();
    let published = runtime
        .build_external_and_publish(
            &provider,
            descriptor.clone(),
            &normalized,
            &store,
            seed(&descriptor, shape),
            &mut source,
        )
        .unwrap();
    let build_ns = elapsed_ns(started);
    let io_after = process_io_counters();
    assert_eq!(published.output.receipt.source_records, documents as u64);
    assert_eq!(published.output.receipt.output_records, documents as u64);
    assert!(published.output.receipt.spill_runs > 1);
    assert!(published.output.receipt.merge_passes > 0);
    assert_eq!(published.output.receipt.final_file_count, 4);
    assert_eq!(published.workspace.scratch_read_errors, 0);
    assert_eq!(
        published.workspace.scratch_remove_calls,
        published.workspace.scratch_write_calls
    );
    assert!(published.workspace.workspace_peak_bytes <= plan.maximum_workspace_bytes);
    assert_no_staging(workspace.path());

    let started = Instant::now();
    let snapshot = store
        .open_range(
            &published.manifest.body.seed.key,
            &published.manifest.manifest_digest,
        )
        .unwrap();
    let index = runtime
        .open_range(&provider, descriptor, &normalized, snapshot)
        .unwrap();
    index.verify().unwrap();
    let open_ns = elapsed_ns(started);

    let query_embedding = SparseEmbedding {
        identity: model,
        entries: vec![SparseEntry {
            term_id: 0,
            weight: 1.0,
        }],
        usage: SparseInferenceUsage {
            input_bytes: 1,
            token_count: 1,
            output_non_zero: 1,
        },
    };
    let mut query_budget = ResourceBudget::new(
        documents.saturating_mul(2),
        1024 * 1024 * 1024,
        Deadline::after(Duration::from_secs(120)),
    );
    let started = Instant::now();
    let hits = index
        .search_sparse(
            &SparseIndexQuery {
                tenant: TenantId::parse("tenant-benchmark").unwrap(),
                embedding: query_embedding,
                limit: 25,
                snapshot: shape.snapshot,
            },
            &mut query_budget,
        )
        .unwrap();
    let query_ns = elapsed_ns(started);
    assert!(!hits.ids.is_empty());
    let result_digest = Digest::blake3(&serde_json::to_vec(&hits).unwrap());

    let mut scrub_budget = ResourceBudget::new(
        usize::MAX,
        u64::MAX,
        Deadline::after(Duration::from_secs(300)),
    );
    let started = Instant::now();
    let scrub = index.scrub(&mut scrub_budget).unwrap();
    let scrub_ns = elapsed_ns(started);
    assert_eq!(scrub.depth, IndexIntegrityDepth::FullArtifact);
    assert_eq!(scrub.checked_files, 4);
    assert_eq!(scrub.checked_entries, documents as u64);
    assert!(scrub.checked_pages > 0);
    assert!(scrub.checked_bytes >= published.manifest.body.total_bytes);
    drop(index);
    assert_eq!(runtime.snapshot().memory.used, 0);
    assert_no_staging(workspace.path());

    let io = io_before.zip(io_after);
    Sample {
        build_ns,
        open_ns,
        query_ns,
        scrub_ns,
        artifact_bytes: published.manifest.body.total_bytes,
        result_digest,
        process_read_bytes: io
            .map(|(before, after)| after.storage_bytes[0].saturating_sub(before.storage_bytes[0])),
        process_write_bytes: io
            .map(|(before, after)| after.storage_bytes[1].saturating_sub(before.storage_bytes[1])),
        process_read_calls: io.map(|(before, after)| {
            after.read_write_calls[0].saturating_sub(before.read_write_calls[0])
        }),
        process_write_calls: io.map(|(before, after)| {
            after.read_write_calls[1].saturating_sub(before.read_write_calls[1])
        }),
        high_water_kib: process_high_water_kib(),
        receipt: serde_json::to_value(&published.output.receipt).unwrap(),
        workspace: serde_json::to_value(published.workspace).unwrap(),
        plan: serde_json::to_value(plan).unwrap(),
    }
}

fn model_identity() -> SparseModelIdentity {
    SparseModelIdentity {
        provider_id: ProviderId::parse("fixture.sparse-external-performance").unwrap(),
        format: FormatVersion { major: 1, minor: 0 },
        revision: "fixture-v1".into(),
        model_digest: Digest::blake3(b"model"),
        tokenizer_digest: Digest::blake3(b"tokenizer"),
        vocabulary_digest: Digest::blake3(b"vocabulary"),
        pipeline_digest: Digest::blake3(b"fixture-pipeline"),
        vocabulary_size: VOCABULARY_SIZE,
        output_transform: SparseOutputTransform::SpladeMaxLog1pRelu,
    }
}

fn sparse_document(
    ordinal: usize,
    non_zero: usize,
    model: &SparseModelIdentity,
    snapshot: CommitSeq,
) -> SparseDocument {
    let mut entries = (0..non_zero)
        .map(|offset| SparseEntry {
            term_id: ((ordinal as u32).wrapping_mul(131) + u32::try_from(offset).unwrap() * 17)
                % VOCABULARY_SIZE,
            weight: (offset + 1) as f32 / non_zero as f32,
        })
        .collect::<Vec<_>>();
    entries.sort_by_key(|entry| entry.term_id);
    assert!(
        entries
            .windows(2)
            .all(|pair| pair[0].term_id < pair[1].term_id)
    );
    SparseDocument {
        key: SparseDocumentKey {
            tenant: TenantId::parse("tenant-benchmark").unwrap(),
            resource_id: ResourceId::parse(format!("document-{ordinal:012}")).unwrap(),
        },
        source_commit: snapshot,
        embedding: SparseEmbedding {
            identity: model.clone(),
            usage: SparseInferenceUsage {
                input_bytes: 64,
                token_count: 16,
                output_non_zero: entries.len() as u32,
            },
            entries,
        },
    }
}

fn sparse_record_bytes(document: &SparseDocument) -> u64 {
    document.embedding.usage.input_bytes
        + document.key.tenant.as_str().len() as u64
        + document.key.resource_id.as_str().len() as u64
        + document.embedding.entries.len() as u64 * 8
        + 512
}

fn sparse_config(
    documents: usize,
    non_zero: usize,
    model: SparseModelIdentity,
) -> PagedSparseConfig {
    let documents = documents as u64;
    let total_entries = documents * non_zero as u64;
    let terms = TermDirectoryLimits {
        leaf_page_bytes: 16 * 1024,
        maximum_root_bytes: 1024 * 1024,
        maximum_entries: u64::from(VOCABULARY_SIZE),
        maximum_leaves: 100_000,
        maximum_tenant_bytes: 64,
        maximum_resource_id_bytes: 64,
        maximum_directory_bytes: 256 * 1024 * 1024,
    };
    let document_directory = DocumentDirectoryLimits {
        leaf_page_bytes: 16 * 1024,
        maximum_root_bytes: 1024 * 1024,
        maximum_entries: documents,
        maximum_leaves: 100_000,
        maximum_tenant_bytes: 64,
        maximum_resource_id_bytes: 64,
        maximum_directory_bytes: 256 * 1024 * 1024,
        maximum_total_sparse_entries: total_entries,
    };
    let page = PostingPageLimits {
        maximum_page_bytes: 32 * 1024,
        maximum_records: 4_096,
        maximum_tenant_bytes: 64,
        maximum_resource_id_bytes: 64,
    };
    let meta = SparseArtifactMetaLimits {
        maximum_meta_bytes: 64 * 1024,
        maximum_documents: documents,
        maximum_terms: u64::from(VOCABULARY_SIZE),
        maximum_postings: total_entries,
        maximum_pages: total_entries,
        maximum_binary_file_bytes: 2 * 1024 * 1024 * 1024,
    };
    PagedSparseConfig {
        model,
        build: BufferedSparseArtifactLimits {
            postings: PostingArtifactBuildLimits {
                page,
                directory: terms,
                maximum_terms: u64::from(VOCABULARY_SIZE),
                maximum_total_postings: total_entries,
                maximum_postings_bytes: 2 * 1024 * 1024 * 1024,
            },
            documents: document_directory,
            meta,
            maximum_entries_per_document: non_zero as u32,
        },
        query: PagedSparseQueryLimits {
            meta,
            terms,
            documents: document_directory,
            postings: PostingExtentReadLimits {
                page,
                maximum_extent_bytes: 64 * 1024 * 1024,
                maximum_pages: u32::try_from(total_entries).unwrap(),
                maximum_postings: u32::try_from(documents).unwrap(),
            },
            maximum_query_non_zero: non_zero as u32,
            maximum_result_limit: 1_000,
            maximum_query_candidates: documents,
            maximum_query_io_bytes: 1024 * 1024 * 1024,
            candidate_memory_bytes: 256,
            decoded_posting_memory_bytes: 256,
            fixed_query_memory_bytes: 64 * 1024,
        },
        delta: SparseDeltaLimits {
            maximum_documents: documents,
            maximum_total_entries: total_entries,
            maximum_entries_per_document: non_zero as u32,
            maximum_changed_documents: documents,
            maximum_overlay_postings: total_entries,
            maximum_resident_bytes: 32 * 1024 * 1024,
            maximum_apply_io_bytes: 1024 * 1024 * 1024,
        },
        external: SparseExternalBuildConfig {
            run_memory_bytes: 4 * 1024 * 1024,
            read_window_bytes: 256 * 1024,
            fan_in: 8,
            maximum_runs: 4_096,
            maximum_merge_passes: 16,
            maximum_scratch_bytes: 4 * 1024 * 1024 * 1024,
            maximum_final_bytes: 4 * 1024 * 1024 * 1024,
        },
        maximum_open_io_bytes: 1024 * 1024 * 1024,
        open_deadline_millis: 300_000,
        scrub_buffer_bytes: 1024 * 1024,
        overlay_pool_bytes: 64 * 1024 * 1024,
    }
}

fn seed(descriptor: &IndexDescriptor, shape: ExternalBuildSourceShape) -> ArtifactManifestSeed {
    ArtifactManifestSeed {
        format: descriptor.format,
        key: ArtifactKey {
            index_id: descriptor.id.clone(),
            generation: descriptor.generation,
        },
        provider: descriptor.provider.clone(),
        descriptor_digest: descriptor_digest(descriptor).unwrap(),
        config_digest: descriptor.config_digest.clone(),
        watermark: IndexWatermark {
            base_seq: shape.snapshot,
            delta_seq: shape.snapshot,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        },
    }
}

fn assert_no_staging(root: &Path) {
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name();
            let name = name.to_string_lossy();
            assert!(!name.starts_with(".tmp-") && !name.starts_with(".scratch-"));
            if entry.file_type().unwrap().is_dir() {
                pending.push(entry.path());
            }
        }
    }
}

fn assert_persistent(root: &Path) {
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(!matches!(filesystem.as_str(), "tmpfs" | "ramfs"));
}

fn positive_env(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .map(|value| {
            value
                .parse::<usize>()
                .expect("benchmark value must be usize")
        })
        .unwrap_or(default)
        .max(1)
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos())
        .unwrap_or(u64::MAX)
        .max(1)
}

fn process_high_water_kib() -> u64 {
    fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|text| {
            text.lines().find_map(|line| {
                line.strip_prefix("VmHWM:")?
                    .split_whitespace()
                    .next()?
                    .parse()
                    .ok()
            })
        })
        .unwrap_or(0)
}
