use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cognivium_common::{Deadline, Digest, ResourceBudget};
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactRangeSnapshot, ArtifactSourceUsage, ArtifactStore,
    DeltaOperation, IndexDelta, IndexDescriptor, IndexProvider, IndexQuery, MutableIndex,
    VectorMetric, VectorMetricSpec, VectorNormalization, descriptor_digest, vector_score_with_spec,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_index_vector_paged::{
    PagedVectorCandidateQuantization, PagedVectorCompression, PagedVectorConfig,
    PagedVectorIndexProvider, PagedVectorMetricsSnapshot, PagedVectorResources,
};
use cognivium_testkit::benchmark::block_device::{
    BlockStatSnapshot, KERNEL_SECTOR_BYTES, LeafBlockTopology, PhysicalHddRequirements,
};
use cognivium_testkit::benchmark::{
    ThreadSchedstat, command, current_thread_schedstat, distribution, process_io_counters,
    report_from_env, thread_schedstat_delta, thread_schedstat_report, write_report,
};
use cognivium_types::{
    CandidateSet, CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId,
};
use cognivium_vector_rabitq::{SegmentedRaBitQ4, SegmentedRaBitQ7};
use serde::Serialize;
use serde_json::{Value, json};

const DEFAULT_SAMPLES: usize = 30;
const DEFAULT_DOCUMENTS: usize = 100_000;
const DEFAULT_DIMENSION: usize = 64;
const DEFAULT_QUERIES: usize = 64;
const DEFAULT_CLUSTERS: usize = 512;
// Exact scans still coalesce these pages into 256 KiB+ sequential extents,
// while candidate reranking avoids paying 256 KiB for one scattered hit.
const DEFAULT_PAGE_BYTES: usize = 16 * 1024;
const DEFAULT_RERANK_MAX_GAP_BYTES: usize = 32 * 1024;
const QUERY_LIMIT: usize = 25;
const DEFAULT_RERANK_FACTOR: u16 = 8;
const RUNTIME_BYTES: usize = 4 * 1024 * 1024 * 1024;
const QUERY_IO_BUDGET_BYTES: u64 = 8 * 1024 * 1024 * 1024;
const Q4_RECALL_GATE: f64 = 0.90;
const Q7_RECALL_GATE: f64 = 0.95;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ArmKind {
    Exact,
    RaBitQ4,
    RaBitQ7,
}

impl ArmKind {
    fn name(self) -> &'static str {
        match self {
            Self::Exact => "exact-fp32",
            Self::RaBitQ4 => "segmented-rabitq4",
            Self::RaBitQ7 => "segmented-rabitq7",
        }
    }

    fn provider_id(self) -> Option<&'static str> {
        match self {
            Self::Exact => None,
            Self::RaBitQ4 => Some("builtin.vector.segmented-rabitq4"),
            Self::RaBitQ7 => Some("builtin.vector.segmented-rabitq7"),
        }
    }
}

struct BenchArm {
    kind: ArmKind,
    provider: PagedVectorIndexProvider,
    runtime: IndexMemoryRuntime,
    index: Arc<dyn MutableIndex>,
    sources: ArtifactRangeSnapshot,
    artifact_bytes: u64,
    files: BTreeMap<String, u64>,
    source_backends: BTreeSet<&'static str>,
}

#[derive(Debug, Default)]
struct ArmAccumulator {
    samples_ns: Vec<u64>,
    schedstat_samples: Vec<ThreadSchedstat>,
    source: ArtifactSourceUsage,
    provider: MetricDelta,
    result_digest: Option<Digest>,
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
struct MetricDelta {
    directory_read_calls: u64,
    directory_read_bytes: u64,
    route_read_calls: u64,
    route_read_bytes: u64,
    route_nodes_verified: u64,
    data_source_read_calls: u64,
    data_source_read_bytes: u64,
    pages_read: u64,
    pages_verified: u64,
    encoded_bytes: u64,
    decoded_bytes: u64,
    raw_pages: u64,
    compressed_pages: u64,
    checksum_bytes: u64,
    checksum_failures: u64,
    tenant_records_scanned: u64,
    overlay_records_scanned: u64,
    rerank_candidates: u64,
    rerank_unique_candidates: u64,
    rerank_matched_candidates: u64,
    rerank_distinct_pages: u64,
    rerank_data_extents: u64,
    rerank_target_page_bytes: u64,
    rerank_gap_bytes: u64,
    quantized_queries: u64,
    quantized_code_records: u64,
    quantized_code_pages: u64,
    quantized_code_extents: u64,
    quantized_code_bytes: u64,
    budget_aborts: u64,
    deadline_aborts: u64,
}

#[derive(Debug, Clone, Serialize)]
struct QualitySummary {
    queries: usize,
    mean_recall_at_k: f64,
    minimum_recall_at_k: f64,
    mean_ndcg_at_k: f64,
    minimum_ndcg_at_k: f64,
    authoritative_scores_checked: usize,
    result_digest: Digest,
}

#[test]
#[ignore = "requires COGNIVIUM_PAGED_VECTOR_QUANTIZATION_ROOT and a persistent-media report"]
fn persistent_quantized_candidate_quality_and_performance() {
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_PAGED_VECTOR_QUANTIZATION_ROOT")
            .expect("persistent quantized-candidate benchmark root required"),
    )
    .unwrap();
    assert_persistent(&root);
    let samples = positive_env(
        "COGNIVIUM_PAGED_VECTOR_QUANTIZATION_SAMPLES",
        DEFAULT_SAMPLES,
    );
    let documents = positive_env(
        "COGNIVIUM_PAGED_VECTOR_QUANTIZATION_DOCUMENTS",
        DEFAULT_DOCUMENTS,
    );
    let dimension = positive_env(
        "COGNIVIUM_PAGED_VECTOR_QUANTIZATION_DIMENSION",
        DEFAULT_DIMENSION,
    );
    let queries = positive_env(
        "COGNIVIUM_PAGED_VECTOR_QUANTIZATION_QUERIES",
        DEFAULT_QUERIES,
    );
    let clusters = positive_env(
        "COGNIVIUM_PAGED_VECTOR_QUANTIZATION_CLUSTERS",
        DEFAULT_CLUSTERS,
    )
    .min(documents);
    let page_bytes = positive_env(
        "COGNIVIUM_PAGED_VECTOR_QUANTIZATION_PAGE_BYTES",
        DEFAULT_PAGE_BYTES,
    );
    let rerank_factor = u16::try_from(positive_env(
        "COGNIVIUM_PAGED_VECTOR_QUANTIZATION_RERANK_FACTOR",
        usize::from(DEFAULT_RERANK_FACTOR),
    ))
    .unwrap();
    let rerank_max_gap_bytes = nonnegative_env(
        "COGNIVIUM_PAGED_VECTOR_QUANTIZATION_RERANK_MAX_GAP_BYTES",
        DEFAULT_RERANK_MAX_GAP_BYTES,
    );
    assert!((1..=64).contains(&rerank_factor));
    assert!(documents >= QUERY_LIMIT * usize::from(rerank_factor));
    assert!(dimension >= 8);

    let topology = LeafBlockTopology::discover(&root).unwrap();
    let block_before = BlockStatSnapshot::capture(&topology).unwrap();
    let process_before = process_io_counters();
    let source_status = command("git", &["status", "--porcelain"]).unwrap();
    let source_dirty = source_status
        .lines()
        .any(|line| !line.trim_end().ends_with(".gitignore"));
    let cache_state = std::env::var("COGNIVIUM_PAGED_VECTOR_QUANTIZATION_CACHE_STATE")
        .unwrap_or_else(|_| "uncontrolled-warm".into());
    let cache_protocol = std::env::var("COGNIVIUM_PAGED_VECTOR_QUANTIZATION_CACHE_PROTOCOL").ok();
    let host_exclusive = bool_env("COGNIVIUM_PAGED_VECTOR_QUANTIZATION_HOST_EXCLUSIVE");
    let certify = bool_env("COGNIVIUM_PAGED_VECTOR_QUANTIZATION_CERTIFY");
    let mut certification_rejections = PhysicalHddRequirements {
        host_exclusive,
        cache_protocol: cache_protocol.as_deref(),
    }
    .rejections(&topology);
    if source_dirty {
        certification_rejections.push("physical certification requires a clean source tree".into());
    }
    if samples < 30 || documents < DEFAULT_DOCUMENTS || dimension < DEFAULT_DIMENSION {
        certification_rejections.push(
            "physical certification requires >=30 samples, >=100000 documents and >=64 dimensions"
                .into(),
        );
    }
    if !matches!(cache_state.as_str(), "cold" | "warm") {
        certification_rejections
            .push("physical certification cache state must be exactly cold or warm".into());
    }

    let workspace = tempfile::Builder::new()
        .prefix("paged-vector-quantization-")
        .tempdir_in(&root)
        .unwrap();
    let fixture = fixture(documents, dimension, clusters);
    let arms = [ArmKind::Exact, ArmKind::RaBitQ4, ArmKind::RaBitQ7].map(|kind| {
        build_arm(
            workspace.path(),
            kind,
            &fixture,
            dimension,
            page_bytes,
            rerank_factor,
            rerank_max_gap_bytes,
        )
    });
    let query_vectors = (0..queries)
        .map(|query| query_values(query, dimension, clusters))
        .collect::<Vec<_>>();

    let exact_results = quality_results(&arms[0], &query_vectors, documents, rerank_factor);
    let q4_results = quality_results(&arms[1], &query_vectors, documents, rerank_factor);
    let q7_results = quality_results(&arms[2], &query_vectors, documents, rerank_factor);
    for (result, query) in exact_results.iter().zip(&query_vectors) {
        assert_authoritative_scores(result, query, dimension, clusters);
    }
    let exact_quality = exact_quality(&exact_results);
    let q4_quality = quality_summary(
        &exact_results,
        &q4_results,
        &query_vectors,
        dimension,
        clusters,
    );
    let q7_quality = quality_summary(
        &exact_results,
        &q7_results,
        &query_vectors,
        dimension,
        clusters,
    );
    assert_quality_gates(&q4_quality, &q7_quality);

    let expected = [&exact_results, &q4_results, &q7_results];
    let mut accumulators = [
        ArmAccumulator::default(),
        ArmAccumulator::default(),
        ArmAccumulator::default(),
    ];
    for sample in 0..samples {
        let query_ordinal = sample % queries;
        for step in 0..3 {
            let arm_ordinal = (sample + step) % 3;
            run_query_arm(
                &arms[arm_ordinal],
                &query_vectors[query_ordinal],
                &expected[arm_ordinal][query_ordinal],
                documents,
                rerank_factor,
                &mut accumulators[arm_ordinal],
            );
        }
    }
    for (arm, accumulator) in arms.iter().zip(&accumulators) {
        assert_arm_clean(arm, accumulator, samples, documents);
    }

    let block_after = BlockStatSnapshot::capture(&topology).unwrap();
    let block_delta = block_after.checked_delta(&block_before).unwrap();
    if block_delta.sectors_read().unwrap() == 0 {
        certification_rejections
            .push("physical certification requires non-zero leaf sectors read".into());
    }
    certification_rejections.extend(physical_threshold_rejections(&accumulators));
    let validation_tier = if certify && certification_rejections.is_empty() {
        "physical-hdd-candidate"
    } else if certify {
        "physical-hdd-rejected"
    } else {
        "persistent-smoke"
    };
    let process_after = process_io_counters();

    let (report, mut environment) =
        report_from_env("COGNIVIUM_PAGED_VECTOR_QUANTIZATION_REPORT").unwrap();
    environment["benchmark_root"] = json!(root);
    environment["topology"] = json!(topology);
    environment["cache_state"] = json!(cache_state);
    environment["cache_protocol"] = json!(cache_protocol);
    environment["host_exclusive"] = json!(host_exclusive);
    environment["crc32"] = json!(cognivium_common::checksum::process_kernel().info());
    write_report(
        report,
        &json!({
            "schema":"cognivium-paged-vector-quantization-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "source_dirty":source_dirty,
            "excluded_user_worktree_paths":[".gitignore"],
            "environment":environment,
            "samples_per_arm":samples,
            "quality_queries":queries,
            "documents":documents,
            "dimension":dimension,
            "clusters":clusters,
            "decoded_page_bytes":page_bytes,
            "query_limit":QUERY_LIMIT,
            "rerank_factor":rerank_factor,
            "rerank_max_gap_bytes":rerank_max_gap_bytes,
            "quality_gates":{
                "q4_mean_recall_at_k":Q4_RECALL_GATE,
                "q7_mean_recall_at_k":Q7_RECALL_GATE,
                "q7_not_below_q4":true,
                "authoritative_fp32_score_bits":true,
            },
            "kernel_sector_bytes":KERNEL_SECTOR_BYTES,
            "leaf_block_delta":block_delta,
            "process_io":process_io_delta_json(process_before, process_after),
            "certification_requested":certify,
            "certification_rejections":certification_rejections,
            "validation_tier":validation_tier,
            "invariants":"same deterministic corpus/query/metric/page layout; exact stable oracle; quantized public scores bit-exact to FP32 authority; bounded query memory released; provider/source errors zero",
            "limitations":[
                "deterministic clustered synthetic quality is a regression gate, not a domain gold set",
                "cold and warm require separate reports with an externally documented cache protocol",
                "suite-level leaf counters include build/open and may include unrelated work unless the host is exclusive",
                "the authority FP32 artifact remains present, so theoretical code bits are not total storage reduction",
                "native x86-64 and ARM64 each require independent reports"
            ],
            "quality":{
                "exact":exact_quality,
                "segmented_rabitq4":q4_quality,
                "segmented_rabitq7":q7_quality,
            },
            "arms":arms.iter().zip(&accumulators).map(|(arm, accumulator)| {
                arm_json(arm, accumulator, samples)
            }).collect::<Vec<_>>(),
        }),
    )
    .unwrap();
    if certify {
        assert!(
            certification_rejections.is_empty(),
            "physical HDD certification rejected: {certification_rejections:?}"
        );
    }
}

fn build_arm(
    root: &Path,
    kind: ArmKind,
    fixture: &[IndexDelta],
    dimension: usize,
    page_bytes: usize,
    rerank_factor: u16,
    rerank_max_gap_bytes: usize,
) -> BenchArm {
    let case_root = root.join(kind.name());
    fs::create_dir(&case_root).unwrap();
    let resources = PagedVectorResources::isolated(
        page_bytes
            .saturating_mul(32)
            .saturating_add(32 * 1024 * 1024),
    );
    resources
        .segmented_quantizers
        .register(Arc::new(SegmentedRaBitQ4::new()))
        .unwrap();
    resources
        .segmented_quantizers
        .register(Arc::new(SegmentedRaBitQ7::new()))
        .unwrap();
    let provider = PagedVectorIndexProvider::new(
        ProviderId::parse("builtin.vector.paged-exact").unwrap(),
        resources,
    );
    let documents = fixture.len();
    let config = PagedVectorConfig {
        dimension: u32::try_from(dimension).unwrap(),
        metric: VectorMetric::Cosine,
        curvature: 1.0,
        normalization: VectorNormalization::None,
        data_page_bytes: page_bytes,
        directory_leaf_bytes: 64 * 1024,
        compression: PagedVectorCompression::Raw,
        max_page_expansion_ratio: 128,
        max_documents: u64::try_from(documents).unwrap(),
        max_tenants: 1,
        max_pages: u64::try_from(documents).unwrap(),
        max_overlay_documents: 100_000,
        max_query_k: 1_000,
        max_rerank_candidates: 100_000,
        candidate_quantization: kind.provider_id().map(|provider_id| {
            PagedVectorCandidateQuantization {
                provider_id: provider_id.into(),
                build_seed: 7,
                rerank_factor,
                exact_scan_threshold: 1,
                rerank_max_gap_bytes,
                ..PagedVectorCandidateQuantization::default()
            }
        }),
        partitioning: None,
    };
    let normalized = provider
        .normalize_config(&serde_json::to_vec(&config).unwrap())
        .unwrap();
    let format = provider.preferred_format();
    assert_eq!((format.major, format.minor), (1, 2));
    let descriptor = IndexDescriptor {
        id: IndexId::parse(format!("quantization-{}", kind.name())).unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Claim,
        capabilities: provider.capabilities_for_format(format).unwrap(),
        format,
        generation: Generation(1),
        config_digest: provider.validate(&normalized).unwrap(),
    };
    let runtime = IndexMemoryRuntime::isolated(RUNTIME_BYTES);
    let output = runtime
        .build(&provider, descriptor.clone(), &normalized, fixture)
        .unwrap();
    let watermark = output.watermark();
    let store = LocalArtifactStore::open(&case_root).unwrap();
    let published = output
        .publish(
            &store,
            ArtifactManifestSeed {
                format,
                key: ArtifactKey {
                    index_id: descriptor.id.clone(),
                    generation: descriptor.generation,
                },
                provider: descriptor.provider.clone(),
                descriptor_digest: descriptor_digest(&descriptor).unwrap(),
                config_digest: descriptor.config_digest.clone(),
                watermark,
            },
        )
        .unwrap();
    assert_eq!(
        published.manifest.body.files.len(),
        if kind == ArmKind::Exact { 4 } else { 8 }
    );
    let artifact_bytes = published.manifest.body.total_bytes;
    let files = published
        .manifest
        .body
        .files
        .iter()
        .map(|(name, file)| (name.clone(), file.bytes))
        .collect();
    let snapshot = store
        .open_range(
            &published.manifest.body.seed.key,
            &published.manifest.manifest_digest,
        )
        .unwrap();
    let sources = snapshot.clone();
    let source_backends = sources
        .files
        .values()
        .map(|file| file.source.backend_name())
        .collect();
    let index = runtime
        .open_range(&provider, descriptor, &normalized, snapshot)
        .unwrap();
    BenchArm {
        kind,
        provider,
        runtime,
        index,
        sources,
        artifact_bytes,
        files,
        source_backends,
    }
}

fn quality_results(
    arm: &BenchArm,
    queries: &[Vec<f32>],
    documents: usize,
    rerank_factor: u16,
) -> Vec<CandidateSet> {
    queries
        .iter()
        .map(|query| search(arm, query, documents, rerank_factor))
        .collect()
}

fn exact_quality(results: &[CandidateSet]) -> QualitySummary {
    QualitySummary {
        queries: results.len(),
        mean_recall_at_k: 1.0,
        minimum_recall_at_k: 1.0,
        mean_ndcg_at_k: 1.0,
        minimum_ndcg_at_k: 1.0,
        authoritative_scores_checked: results.iter().map(|result| result.scores.len()).sum(),
        result_digest: result_set_digest(results),
    }
}

fn quality_summary(
    oracle: &[CandidateSet],
    actual: &[CandidateSet],
    queries: &[Vec<f32>],
    dimension: usize,
    clusters: usize,
) -> QualitySummary {
    assert_eq!(oracle.len(), actual.len());
    let mut recalls = Vec::with_capacity(actual.len());
    let mut ndcgs = Vec::with_capacity(actual.len());
    let mut checked = 0_usize;
    for ((gold, observed), query) in oracle.iter().zip(actual).zip(queries) {
        assert_authoritative_scores(observed, query, dimension, clusters);
        checked += observed.scores.len();
        recalls.push(recall_at_k(gold, observed));
        ndcgs.push(ndcg_at_k(gold, observed));
    }
    QualitySummary {
        queries: actual.len(),
        mean_recall_at_k: mean(&recalls),
        minimum_recall_at_k: recalls.iter().copied().fold(1.0_f64, f64::min),
        mean_ndcg_at_k: mean(&ndcgs),
        minimum_ndcg_at_k: ndcgs.iter().copied().fold(1.0_f64, f64::min),
        authoritative_scores_checked: checked,
        result_digest: result_set_digest(actual),
    }
}

fn assert_quality_gates(q4: &QualitySummary, q7: &QualitySummary) {
    assert!(
        q4.mean_recall_at_k >= Q4_RECALL_GATE,
        "4-bit mean Recall@K {} is below {}",
        q4.mean_recall_at_k,
        Q4_RECALL_GATE
    );
    assert!(
        q7.mean_recall_at_k >= Q7_RECALL_GATE,
        "7-bit mean Recall@K {} is below {}",
        q7.mean_recall_at_k,
        Q7_RECALL_GATE
    );
    assert!(q7.mean_recall_at_k >= q4.mean_recall_at_k);
    assert!(q4.mean_ndcg_at_k >= Q4_RECALL_GATE);
    assert!(q7.mean_ndcg_at_k >= Q7_RECALL_GATE);
}

fn run_query_arm(
    arm: &BenchArm,
    query: &[f32],
    expected: &CandidateSet,
    documents: usize,
    rerank_factor: u16,
    accumulator: &mut ArmAccumulator,
) {
    let source_before = source_usage(&arm.sources);
    let metrics_before = arm.provider.metrics_snapshot();
    let schedstat_before = current_thread_schedstat().unwrap();
    let started = Instant::now();
    let result = search(arm, query, documents, rerank_factor);
    accumulator.samples_ns.push(elapsed_ns(started));
    accumulator.schedstat_samples.push(
        thread_schedstat_delta(schedstat_before, current_thread_schedstat().unwrap()).unwrap(),
    );
    assert_eq!(&result, expected);
    accumulator.source = add_source(
        accumulator.source,
        source_delta(source_before, source_usage(&arm.sources)),
    );
    accumulator.provider = add_metrics(
        accumulator.provider,
        metric_delta(metrics_before, arm.provider.metrics_snapshot()),
    );
    let digest = Digest::blake3(&serde_json::to_vec(expected).unwrap());
    accumulator.result_digest = Some(match accumulator.result_digest.take() {
        Some(previous) => Digest::blake3(&serde_json::to_vec(&(previous, digest)).unwrap()),
        None => digest,
    });
}

fn search(arm: &BenchArm, query: &[f32], documents: usize, rerank_factor: u16) -> CandidateSet {
    let mut budget = ResourceBudget::new(
        documents
            .saturating_add(QUERY_LIMIT * usize::from(rerank_factor))
            .saturating_add(1),
        QUERY_IO_BUDGET_BYTES,
        Deadline::after(Duration::from_secs(120)),
    );
    arm.index
        .search(
            &IndexQuery::VectorKnn {
                tenant: TenantId::parse("tenant-benchmark").unwrap(),
                vector: query.to_vec(),
                limit: QUERY_LIMIT,
                snapshot: arm.index.watermark().delta_seq,
            },
            &mut budget,
        )
        .unwrap()
}

fn assert_arm_clean(
    arm: &BenchArm,
    accumulator: &ArmAccumulator,
    samples: usize,
    documents: usize,
) {
    assert_eq!(accumulator.samples_ns.len(), samples);
    assert_eq!(accumulator.source.read_errors, 0);
    assert_eq!(accumulator.provider.checksum_failures, 0);
    assert_eq!(accumulator.provider.budget_aborts, 0);
    assert_eq!(accumulator.provider.deadline_aborts, 0);
    assert_eq!(
        accumulator.provider.pages_read,
        accumulator.provider.pages_verified
    );
    assert_eq!(arm.provider.query_memory_snapshot().memory.used, 0);
    match arm.kind {
        ArmKind::Exact => {
            assert_eq!(accumulator.provider.quantized_queries, 0);
            assert_eq!(
                accumulator.provider.tenant_records_scanned,
                (samples * documents) as u64
            );
        }
        ArmKind::RaBitQ4 | ArmKind::RaBitQ7 => {
            assert_eq!(accumulator.provider.quantized_queries, samples as u64);
            assert_eq!(
                accumulator.provider.quantized_code_records,
                (samples * documents) as u64
            );
            assert!(accumulator.provider.quantized_code_pages > 0);
            assert!(accumulator.provider.quantized_code_extents > 0);
            assert!(accumulator.provider.quantized_code_bytes > 0);
            assert!(accumulator.provider.rerank_candidates > 0);
            assert!(accumulator.provider.rerank_matched_candidates > 0);
        }
    }
}

fn physical_threshold_rejections(accumulators: &[ArmAccumulator; 3]) -> Vec<String> {
    let exact = &accumulators[0];
    let mut rejections = Vec::new();
    for (name, candidate) in [
        ("segmented-rabitq4", &accumulators[1]),
        ("segmented-rabitq7", &accumulators[2]),
    ] {
        if candidate.provider.data_source_read_bytes.saturating_mul(10)
            > exact.provider.data_source_read_bytes.saturating_mul(3)
        {
            rejections.push(format!("{name} FP32 source byte reduction is below 70%"));
        }
        if candidate.source.read_bytes.saturating_mul(10)
            > exact.source.read_bytes.saturating_mul(6)
        {
            rejections.push(format!("{name} total source byte reduction is below 40%"));
        }
        if percentile(&candidate.samples_ns, 95).saturating_mul(100)
            > percentile(&exact.samples_ns, 95).saturating_mul(110)
        {
            rejections.push(format!("{name} P95 regression exceeds 10%"));
        }
        if percentile(&candidate.samples_ns, 99).saturating_mul(100)
            > percentile(&exact.samples_ns, 99).saturating_mul(115)
        {
            rejections.push(format!("{name} P99 regression exceeds 15%"));
        }
    }
    rejections
}

fn arm_json(arm: &BenchArm, accumulator: &ArmAccumulator, samples: usize) -> Value {
    let vector_data_bytes = arm.files.get("vector.data.bin").copied().unwrap_or(0);
    let quantized_data_bytes = arm.files.get("vector.quant-data.bin").copied().unwrap_or(0);
    json!({
        "name":arm.kind.name(),
        "artifact_bytes":arm.artifact_bytes,
        "files":arm.files,
        "vector_data_bytes":vector_data_bytes,
        "quantized_data_bytes":quantized_data_bytes,
        "quantized_data_to_fp32_data_ratio":if quantized_data_bytes == 0 {
            Value::Null
        } else {
            json!(quantized_data_bytes as f64 / vector_data_bytes as f64)
        },
        "source_backends":arm.source_backends,
        "runtime_memory":arm.runtime.snapshot().memory,
        "query_memory":arm.provider.query_memory_snapshot(),
        "latency":distribution(&accumulator.samples_ns),
        "thread_schedstat":thread_schedstat_report(&accumulator.schedstat_samples),
        "source":accumulator.source,
        "provider":accumulator.provider,
        "result_sequence_digest":accumulator.result_digest,
        "source_bytes_per_query":accumulator.source.read_bytes as f64 / samples as f64,
        "source_calls_per_query":accumulator.source.read_calls as f64 / samples as f64,
        "fp32_data_bytes_per_query":accumulator.provider.data_source_read_bytes as f64 / samples as f64,
        "quantized_code_bytes_per_query":accumulator.provider.quantized_code_bytes as f64 / samples as f64,
    })
}

fn fixture(documents: usize, dimension: usize, clusters: usize) -> Vec<IndexDelta> {
    (0..documents)
        .map(|ordinal| IndexDelta {
            commit_seq: CommitSeq(ordinal as u64 + 1),
            tenant: TenantId::parse("tenant-benchmark").unwrap(),
            resource_id: resource(ordinal),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::new(),
            ordered_fields: BTreeMap::new(),
            text: None,
            vector: Some(vector_values(ordinal, dimension, clusters)),
            prior_vector_presence: None,
            links: Vec::new(),
            graph: None,
        })
        .collect()
}

fn vector_values(ordinal: usize, dimension: usize, clusters: usize) -> Vec<f32> {
    let cluster = ordinal % clusters;
    (0..dimension)
        .map(|column| {
            let center = unit_value(mix(cluster as u64, column as u64, 0x9e37_79b9));
            let noise = unit_value(mix(ordinal as u64, column as u64, 0x243f_6a88));
            center + noise * 0.08
        })
        .collect()
}

fn query_values(query: usize, dimension: usize, clusters: usize) -> Vec<f32> {
    let cluster = query.wrapping_mul(7_919) % clusters;
    (0..dimension)
        .map(|column| {
            let center = unit_value(mix(cluster as u64, column as u64, 0x9e37_79b9));
            let noise = unit_value(mix(query as u64, column as u64, 0xb7e1_5163));
            center + noise * 0.04
        })
        .collect()
}

fn mix(left: u64, right: u64, salt: u64) -> u64 {
    let mut value = left
        .wrapping_mul(0x9e37_79b9_7f4a_7c15)
        .wrapping_add(right.wrapping_mul(0xbf58_476d_1ce4_e5b9))
        .wrapping_add(salt);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn unit_value(value: u64) -> f32 {
    let fraction = (value >> 40) as u32;
    fraction as f32 / 8_388_607.5_f32 - 1.0
}

fn resource(ordinal: usize) -> ResourceId {
    ResourceId::parse(format!("vector-{ordinal:012}")).unwrap()
}

fn resource_ordinal(id: &ResourceId) -> usize {
    id.as_str()
        .strip_prefix("vector-")
        .unwrap()
        .parse()
        .unwrap()
}

fn assert_authoritative_scores(
    result: &CandidateSet,
    query: &[f32],
    dimension: usize,
    clusters: usize,
) {
    let spec = VectorMetricSpec {
        metric: VectorMetric::Cosine,
        curvature: 1.0,
    };
    for score in &result.scores {
        let expected = vector_score_with_spec(
            spec,
            query,
            &vector_values(resource_ordinal(&score.id), dimension, clusters),
        )
        .unwrap();
        assert_eq!(score.score.to_bits(), expected.to_bits());
    }
}

fn recall_at_k(oracle: &CandidateSet, actual: &CandidateSet) -> f64 {
    let gold = oracle
        .scores
        .iter()
        .map(|score| &score.id)
        .collect::<BTreeSet<_>>();
    let matches = actual
        .scores
        .iter()
        .filter(|score| gold.contains(&score.id))
        .count();
    matches as f64 / oracle.scores.len() as f64
}

fn ndcg_at_k(oracle: &CandidateSet, actual: &CandidateSet) -> f64 {
    let relevance = oracle
        .scores
        .iter()
        .enumerate()
        .map(|(rank, score)| (score.id.clone(), oracle.scores.len() - rank))
        .collect::<BTreeMap<_, _>>();
    let dcg = actual
        .scores
        .iter()
        .enumerate()
        .map(|(rank, score)| {
            *relevance.get(&score.id).unwrap_or(&0) as f64 / (rank as f64 + 2.0).log2()
        })
        .sum::<f64>();
    let ideal = (0..oracle.scores.len())
        .map(|rank| (oracle.scores.len() - rank) as f64 / (rank as f64 + 2.0).log2())
        .sum::<f64>();
    dcg / ideal
}

fn mean(values: &[f64]) -> f64 {
    values.iter().sum::<f64>() / values.len() as f64
}

fn result_set_digest(results: &[CandidateSet]) -> Digest {
    Digest::blake3(&serde_json::to_vec(results).unwrap())
}

fn source_usage(snapshot: &ArtifactRangeSnapshot) -> ArtifactSourceUsage {
    snapshot
        .files
        .values()
        .map(|file| file.source.usage())
        .fold(ArtifactSourceUsage::default(), add_source)
}

fn source_delta(before: ArtifactSourceUsage, after: ArtifactSourceUsage) -> ArtifactSourceUsage {
    ArtifactSourceUsage {
        read_calls: after.read_calls.saturating_sub(before.read_calls),
        read_bytes: after.read_bytes.saturating_sub(before.read_bytes),
        read_errors: after.read_errors.saturating_sub(before.read_errors),
        backend_calls: after.backend_calls.saturating_sub(before.backend_calls),
        backend_interrupts: after
            .backend_interrupts
            .saturating_sub(before.backend_interrupts),
        backend_short_progress: after
            .backend_short_progress
            .saturating_sub(before.backend_short_progress),
    }
}

fn add_source(left: ArtifactSourceUsage, right: ArtifactSourceUsage) -> ArtifactSourceUsage {
    ArtifactSourceUsage {
        read_calls: left.read_calls.saturating_add(right.read_calls),
        read_bytes: left.read_bytes.saturating_add(right.read_bytes),
        read_errors: left.read_errors.saturating_add(right.read_errors),
        backend_calls: left.backend_calls.saturating_add(right.backend_calls),
        backend_interrupts: left
            .backend_interrupts
            .saturating_add(right.backend_interrupts),
        backend_short_progress: left
            .backend_short_progress
            .saturating_add(right.backend_short_progress),
    }
}

fn metric_delta(
    before: PagedVectorMetricsSnapshot,
    after: PagedVectorMetricsSnapshot,
) -> MetricDelta {
    macro_rules! delta {
        ($field:ident) => {
            after.$field.saturating_sub(before.$field)
        };
    }
    MetricDelta {
        directory_read_calls: delta!(directory_read_calls),
        directory_read_bytes: delta!(directory_read_bytes),
        route_read_calls: delta!(route_read_calls),
        route_read_bytes: delta!(route_read_bytes),
        route_nodes_verified: delta!(route_nodes_verified),
        data_source_read_calls: delta!(data_source_read_calls),
        data_source_read_bytes: delta!(data_source_read_bytes),
        pages_read: delta!(pages_read),
        pages_verified: delta!(pages_verified),
        encoded_bytes: delta!(encoded_bytes),
        decoded_bytes: delta!(decoded_bytes),
        raw_pages: delta!(raw_pages),
        compressed_pages: delta!(compressed_pages),
        checksum_bytes: delta!(checksum_bytes),
        checksum_failures: delta!(checksum_failures),
        tenant_records_scanned: delta!(tenant_records_scanned),
        overlay_records_scanned: delta!(overlay_records_scanned),
        rerank_candidates: delta!(rerank_candidates),
        rerank_unique_candidates: delta!(rerank_unique_candidates),
        rerank_matched_candidates: delta!(rerank_matched_candidates),
        rerank_distinct_pages: delta!(rerank_distinct_pages),
        rerank_data_extents: delta!(rerank_data_extents),
        rerank_target_page_bytes: delta!(rerank_target_page_bytes),
        rerank_gap_bytes: delta!(rerank_gap_bytes),
        quantized_queries: delta!(quantized_queries),
        quantized_code_records: delta!(quantized_code_records),
        quantized_code_pages: delta!(quantized_code_pages),
        quantized_code_extents: delta!(quantized_code_extents),
        quantized_code_bytes: delta!(quantized_code_bytes),
        budget_aborts: delta!(budget_aborts),
        deadline_aborts: delta!(deadline_aborts),
    }
}

fn add_metrics(left: MetricDelta, right: MetricDelta) -> MetricDelta {
    macro_rules! add {
        ($field:ident) => {
            left.$field.saturating_add(right.$field)
        };
    }
    MetricDelta {
        directory_read_calls: add!(directory_read_calls),
        directory_read_bytes: add!(directory_read_bytes),
        route_read_calls: add!(route_read_calls),
        route_read_bytes: add!(route_read_bytes),
        route_nodes_verified: add!(route_nodes_verified),
        data_source_read_calls: add!(data_source_read_calls),
        data_source_read_bytes: add!(data_source_read_bytes),
        pages_read: add!(pages_read),
        pages_verified: add!(pages_verified),
        encoded_bytes: add!(encoded_bytes),
        decoded_bytes: add!(decoded_bytes),
        raw_pages: add!(raw_pages),
        compressed_pages: add!(compressed_pages),
        checksum_bytes: add!(checksum_bytes),
        checksum_failures: add!(checksum_failures),
        tenant_records_scanned: add!(tenant_records_scanned),
        overlay_records_scanned: add!(overlay_records_scanned),
        rerank_candidates: add!(rerank_candidates),
        rerank_unique_candidates: add!(rerank_unique_candidates),
        rerank_matched_candidates: add!(rerank_matched_candidates),
        rerank_distinct_pages: add!(rerank_distinct_pages),
        rerank_data_extents: add!(rerank_data_extents),
        rerank_target_page_bytes: add!(rerank_target_page_bytes),
        rerank_gap_bytes: add!(rerank_gap_bytes),
        quantized_queries: add!(quantized_queries),
        quantized_code_records: add!(quantized_code_records),
        quantized_code_pages: add!(quantized_code_pages),
        quantized_code_extents: add!(quantized_code_extents),
        quantized_code_bytes: add!(quantized_code_bytes),
        budget_aborts: add!(budget_aborts),
        deadline_aborts: add!(deadline_aborts),
    }
}

fn percentile(samples: &[u64], percent: usize) -> u64 {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    sorted[sorted.len().saturating_mul(percent).div_ceil(100) - 1]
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

fn nonnegative_env(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .map(|value| {
            value
                .parse::<usize>()
                .expect("benchmark value must be usize")
        })
        .unwrap_or(default)
}

fn bool_env(name: &str) -> bool {
    std::env::var(name).is_ok_and(|value| value.eq_ignore_ascii_case("true") || value == "1")
}

fn process_io_delta_json(
    before: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
    after: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
) -> Value {
    match (before, after) {
        (Some(before), Some(after)) => json!({
            "storage_read_bytes":after.storage_bytes[0].checked_sub(before.storage_bytes[0]).unwrap(),
            "storage_write_bytes":after.storage_bytes[1].checked_sub(before.storage_bytes[1]).unwrap(),
            "read_calls":after.read_write_calls[0].checked_sub(before.read_write_calls[0]).unwrap(),
            "write_calls":after.read_write_calls[1].checked_sub(before.read_write_calls[1]).unwrap(),
        }),
        _ => Value::Null,
    }
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos())
        .unwrap_or(u64::MAX)
        .max(1)
}
