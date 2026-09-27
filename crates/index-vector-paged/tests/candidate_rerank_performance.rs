use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use cognivium_common::{Deadline, Digest, ResourceBudget};
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactRangeSnapshot, ArtifactSourceUsage, ArtifactStore,
    DeltaOperation, IndexDelta, IndexDescriptor, IndexProvider, IndexQuery, QueryCapability,
    VectorMetric, descriptor_digest, vector_distance,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_index_vector_paged::{
    PagedVectorCompression, PagedVectorConfig, PagedVectorIndexProvider,
    PagedVectorMetricsSnapshot, PagedVectorResources,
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
use serde::Serialize;
use serde_json::{Value, json};

const DEFAULT_SAMPLES: usize = 30;
const DEFAULT_DOCUMENTS: usize = 100_000;
const DEFAULT_DIMENSION: usize = 64;
const DEFAULT_PAGE_BYTES: usize = 256 * 1024;
const RERANK_CANDIDATES: usize = 64;
const QUERY_LIMIT: usize = 25;
const RUNTIME_BYTES: usize = 4 * 1024 * 1024 * 1024;
const QUERY_IO_BUDGET_BYTES: u64 = 8 * 1024 * 1024 * 1024;

#[derive(Debug, Default)]
struct ArmAccumulator {
    samples_ns: Vec<u64>,
    schedstat_samples: Vec<ThreadSchedstat>,
    source: ArtifactSourceUsage,
    provider: MetricDelta,
    digest: Option<Digest>,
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
    rerank_candidates: u64,
    rerank_unique_candidates: u64,
    rerank_matched_candidates: u64,
    rerank_distinct_pages: u64,
    rerank_data_extents: u64,
    rerank_target_page_bytes: u64,
    rerank_gap_bytes: u64,
    budget_aborts: u64,
    deadline_aborts: u64,
}

#[derive(Debug)]
struct CaseResult {
    name: String,
    compression: PagedVectorCompression,
    compressible: bool,
    artifact_bytes: u64,
    data_bytes: u64,
    full_scan: ArmAccumulator,
    clustered: ArmAccumulator,
    strided: ArmAccumulator,
    source_backends: BTreeSet<&'static str>,
    runtime_peak_bytes: usize,
    query_memory: cognivium_index_vector_paged::PagedVectorQueryMemorySnapshot,
}

#[test]
#[ignore = "requires COGNIVIUM_PAGED_VECTOR_RERANK_ROOT and a new persistent-media report"]
fn persistent_candidate_rerank_hdd_profile() {
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_PAGED_VECTOR_RERANK_ROOT")
            .expect("persistent candidate-rerank benchmark root required"),
    )
    .unwrap();
    assert_persistent(&root);
    let samples = positive_env("COGNIVIUM_PAGED_VECTOR_RERANK_SAMPLES", DEFAULT_SAMPLES);
    let documents = positive_env("COGNIVIUM_PAGED_VECTOR_RERANK_DOCUMENTS", DEFAULT_DOCUMENTS);
    let dimension = positive_env("COGNIVIUM_PAGED_VECTOR_RERANK_DIMENSION", DEFAULT_DIMENSION);
    let page_bytes = positive_env(
        "COGNIVIUM_PAGED_VECTOR_RERANK_PAGE_BYTES",
        DEFAULT_PAGE_BYTES,
    );
    assert!(documents >= RERANK_CANDIDATES);

    let topology = LeafBlockTopology::discover(&root).unwrap();
    let block_before = BlockStatSnapshot::capture(&topology).unwrap();
    let process_before = process_io_counters();
    let source_status = command("git", &["status", "--porcelain"]).unwrap();
    let source_dirty = source_status
        .lines()
        .any(|line| !line.trim_end().ends_with(".gitignore"));
    let cache_state = std::env::var("COGNIVIUM_PAGED_VECTOR_RERANK_CACHE_STATE")
        .unwrap_or_else(|_| "uncontrolled-warm".into());
    let cache_protocol = std::env::var("COGNIVIUM_PAGED_VECTOR_RERANK_CACHE_PROTOCOL").ok();
    let host_exclusive = bool_env("COGNIVIUM_PAGED_VECTOR_RERANK_HOST_EXCLUSIVE");
    let certify = bool_env("COGNIVIUM_PAGED_VECTOR_RERANK_CERTIFY");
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
        .prefix("paged-vector-rerank-hdd-")
        .tempdir_in(&root)
        .unwrap();
    let mut cases = Vec::new();
    for compressible in [true, false] {
        for compression in [
            PagedVectorCompression::Raw,
            PagedVectorCompression::AdaptiveLz4Fast,
            PagedVectorCompression::AdaptiveZstdLevel1,
        ] {
            cases.push(run_case(
                workspace.path(),
                samples,
                documents,
                dimension,
                page_bytes,
                compressible,
                compression,
            ));
        }
    }
    assert_codec_digests(&cases);
    let block_after = BlockStatSnapshot::capture(&topology).unwrap();
    let block_delta = block_after.checked_delta(&block_before).unwrap();
    if block_delta.sectors_read().unwrap() == 0 {
        certification_rejections
            .push("physical certification requires non-zero leaf sectors read".into());
    }
    certification_rejections.extend(physical_threshold_rejections(&cases, samples));
    let validation_tier = if certify && certification_rejections.is_empty() {
        "physical-hdd-candidate"
    } else if certify {
        "physical-hdd-rejected"
    } else {
        "persistent-smoke"
    };
    let process_after = process_io_counters();

    let (report, mut environment) =
        report_from_env("COGNIVIUM_PAGED_VECTOR_RERANK_REPORT").unwrap();
    environment["benchmark_root"] = json!(root);
    environment["topology"] = json!(topology);
    environment["cache_state"] = json!(cache_state);
    environment["cache_protocol"] = json!(cache_protocol);
    environment["host_exclusive"] = json!(host_exclusive);
    environment["crc32"] = json!(cognivium_common::checksum::process_kernel().info());
    write_report(
        report,
        &json!({
            "schema":"cognivium-paged-vector-rerank-hdd-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "source_dirty":source_dirty,
            "excluded_user_worktree_paths":[".gitignore"],
            "environment":environment,
            "samples_per_arm":samples,
            "documents":documents,
            "dimension":dimension,
            "decoded_page_bytes":page_bytes,
            "rerank_candidates":RERANK_CANDIDATES,
            "query_limit":QUERY_LIMIT,
            "kernel_sector_bytes":KERNEL_SECTOR_BYTES,
            "leaf_block_delta":block_delta,
            "process_io":process_io_delta_json(process_before, process_after),
            "certification_requested":certify,
            "certification_rejections":&certification_rejections,
            "validation_tier":validation_tier,
            "invariants":"format 1.1 four-file generation; exact stable rerank oracle; codec digests equal; provider/source errors zero; query memory released",
            "limitations":[
                "cold and warm require separate reports with an externally documented cache protocol",
                "suite-level leaf counters include build/open and may include unrelated work unless the host is exclusive",
                "strided candidates intentionally expose random-I/O tail latency and are not required to beat a full scan",
                "native x86-64 and ARM64 each require independent reports"
            ],
            "cases":cases.iter().map(|case| case_json(case, samples)).collect::<Vec<_>>(),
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

fn run_case(
    root: &Path,
    samples: usize,
    documents: usize,
    dimension: usize,
    page_bytes: usize,
    compressible: bool,
    compression: PagedVectorCompression,
) -> CaseResult {
    let name = format!(
        "{}-{compression:?}",
        if compressible {
            "compressible"
        } else {
            "incompressible"
        }
    )
    .to_ascii_lowercase();
    let case_root = root.join(&name);
    fs::create_dir(&case_root).unwrap();
    let resources = PagedVectorResources::isolated(
        page_bytes
            .saturating_mul(24)
            .saturating_add(16 * 1024 * 1024),
    );
    let provider = PagedVectorIndexProvider::new(
        ProviderId::parse("builtin.vector.paged-exact").unwrap(),
        resources,
    );
    let config = PagedVectorConfig {
        dimension: u32::try_from(dimension).unwrap(),
        metric: VectorMetric::Cosine,
        curvature: 1.0,
        normalization: cognivium_index_api::VectorNormalization::None,
        data_page_bytes: page_bytes,
        directory_leaf_bytes: 64 * 1024,
        compression,
        max_page_expansion_ratio: 128,
        max_documents: u64::try_from(documents).unwrap(),
        max_tenants: 1,
        max_pages: u64::try_from(documents).unwrap(),
        max_overlay_documents: 100_000,
        max_query_k: 1_000,
        max_rerank_candidates: 100_000,
        candidate_quantization: None,
        partitioning: None,
    };
    let normalized = provider
        .normalize_config(&serde_json::to_vec(&config).unwrap())
        .unwrap();
    let format = provider.preferred_format();
    assert_eq!((format.major, format.minor), (1, 2));
    let capabilities = provider.capabilities_for_format(format).unwrap();
    assert!(
        capabilities
            .queries
            .contains(&QueryCapability::VectorRerank)
    );
    let descriptor = IndexDescriptor {
        id: IndexId::parse(format!("rerank-{name}")).unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Claim,
        capabilities,
        format,
        generation: Generation(1),
        config_digest: provider.validate(&normalized).unwrap(),
    };
    let runtime = IndexMemoryRuntime::isolated(RUNTIME_BYTES);
    let output = runtime
        .build(
            &provider,
            descriptor.clone(),
            &normalized,
            &fixture(documents, dimension, compressible),
        )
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
    assert_eq!(published.manifest.body.files.len(), 4);
    let artifact_bytes = published.manifest.body.total_bytes;
    let data_bytes = published.manifest.body.files["vector.data.bin"].bytes;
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
    let query_vector = vector_values(documents / 3, dimension, compressible);
    let clustered_ordinals = clustered_ordinals(documents, dimension, page_bytes);
    let strided_ordinals = strided_ordinals(documents);
    let full_query = IndexQuery::VectorKnn {
        tenant: TenantId::parse("tenant-benchmark").unwrap(),
        vector: query_vector.clone(),
        limit: QUERY_LIMIT,
        snapshot: index.watermark().delta_seq,
    };
    let clustered_query = rerank_query(
        &query_vector,
        &clustered_ordinals,
        index.watermark().delta_seq,
    );
    let strided_query = rerank_query(
        &query_vector,
        &strided_ordinals,
        index.watermark().delta_seq,
    );
    let clustered_oracle = oracle(&query_vector, &clustered_ordinals, dimension, compressible);
    let strided_oracle = oracle(&query_vector, &strided_ordinals, dimension, compressible);
    let mut arms = [
        ArmAccumulator::default(),
        ArmAccumulator::default(),
        ArmAccumulator::default(),
    ];
    for sample in 0..samples {
        for step in 0..3 {
            let arm = (sample + step) % 3;
            let (query, expected) = match arm {
                0 => (&full_query, None),
                1 => (&clustered_query, Some(clustered_oracle.as_slice())),
                _ => (&strided_query, Some(strided_oracle.as_slice())),
            };
            run_query_arm(
                &provider,
                &sources,
                index.as_ref(),
                query,
                expected,
                artifact_bytes,
                documents,
                &mut arms[arm],
            );
        }
    }
    assert_eq!(provider.query_memory_snapshot().memory.used, 0);
    let query_memory = provider.query_memory_snapshot();
    let runtime_peak_bytes = runtime.snapshot().memory.peak;
    let [full_scan, clustered, strided] = arms;
    assert_arm_clean(&full_scan);
    assert_arm_clean(&clustered);
    assert_arm_clean(&strided);
    assert_eq!(
        clustered.provider.rerank_candidates,
        (samples * RERANK_CANDIDATES) as u64
    );
    assert_eq!(
        clustered.provider.route_read_calls,
        clustered.provider.route_nodes_verified
    );
    assert_eq!(
        strided.provider.route_read_calls,
        strided.provider.route_nodes_verified
    );
    assert_eq!(
        clustered.provider.data_source_read_calls,
        clustered.provider.rerank_data_extents
    );
    assert_eq!(
        strided.provider.data_source_read_calls,
        strided.provider.rerank_data_extents
    );
    assert_eq!(
        clustered.provider.pages_verified,
        clustered.provider.rerank_distinct_pages
    );
    assert_eq!(
        strided.provider.pages_verified,
        strided.provider.rerank_distinct_pages
    );
    assert!(clustered.provider.rerank_data_extents <= clustered.provider.rerank_distinct_pages);
    CaseResult {
        name,
        compression,
        compressible,
        artifact_bytes,
        data_bytes,
        full_scan,
        clustered,
        strided,
        source_backends,
        runtime_peak_bytes,
        query_memory,
    }
}

fn assert_arm_clean(arm: &ArmAccumulator) {
    assert_eq!(arm.source.read_errors, 0);
    assert_eq!(arm.provider.checksum_failures, 0);
    assert_eq!(arm.provider.budget_aborts, 0);
    assert_eq!(arm.provider.deadline_aborts, 0);
    assert_eq!(arm.provider.pages_read, arm.provider.pages_verified);
}

#[allow(clippy::too_many_arguments)]
fn run_query_arm(
    provider: &PagedVectorIndexProvider,
    sources: &ArtifactRangeSnapshot,
    index: &dyn cognivium_index_api::MutableIndex,
    query: &IndexQuery,
    expected: Option<&[(String, u32)]>,
    _artifact_bytes: u64,
    documents: usize,
    accumulator: &mut ArmAccumulator,
) {
    let source_before = source_usage(sources);
    let metrics_before = provider.metrics_snapshot();
    let schedstat_before = current_thread_schedstat().unwrap();
    let mut budget = ResourceBudget::new(
        documents
            .saturating_add(RERANK_CANDIDATES)
            .saturating_add(1),
        QUERY_IO_BUDGET_BYTES,
        Deadline::after(Duration::from_secs(120)),
    );
    let started = Instant::now();
    let result = index.search(query, &mut budget).unwrap();
    accumulator.samples_ns.push(elapsed_ns(started));
    accumulator.schedstat_samples.push(
        thread_schedstat_delta(schedstat_before, current_thread_schedstat().unwrap()).unwrap(),
    );
    if let Some(expected) = expected {
        assert_eq!(score_bits(&result), expected);
    }
    let digest = Digest::blake3(&serde_json::to_vec(&result).unwrap());
    assert_eq!(
        *accumulator.digest.get_or_insert_with(|| digest.clone()),
        digest
    );
    accumulator.source = add_source(
        accumulator.source,
        source_delta(source_before, source_usage(sources)),
    );
    accumulator.provider = add_metrics(
        accumulator.provider,
        metric_delta(metrics_before, provider.metrics_snapshot()),
    );
}

fn fixture(documents: usize, dimension: usize, compressible: bool) -> Vec<IndexDelta> {
    (0..documents)
        .map(|ordinal| IndexDelta {
            commit_seq: CommitSeq(ordinal as u64 + 1),
            tenant: TenantId::parse("tenant-benchmark").unwrap(),
            resource_id: resource(ordinal),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::new(),
            ordered_fields: BTreeMap::new(),
            text: None,
            vector: Some(vector_values(ordinal, dimension, compressible)),
            prior_vector_presence: None,
            links: Vec::new(),
            graph: None,
        })
        .collect()
}

fn vector_values(seed: usize, dimension: usize, compressible: bool) -> Vec<f32> {
    if compressible {
        return (0..dimension)
            .map(|column| (((seed + column) % 8) + 1) as f32 / 8.0)
            .collect();
    }
    let mut state = (seed as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    (0..dimension)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            f32::from_bits(0x3f00_0000 | ((state as u32) & 0x007f_ffff))
        })
        .collect()
}

fn resource(ordinal: usize) -> ResourceId {
    ResourceId::parse(format!("vector-{ordinal:012}")).unwrap()
}

fn clustered_ordinals(documents: usize, dimension: usize, page_bytes: usize) -> Vec<usize> {
    // All fixture IDs have 19 bytes. Straddling the first deterministic page
    // boundary proves that adjacent independently verified pages become one
    // source extent instead of merely measuring a one-page lookup.
    let record_bytes = dimension.saturating_mul(4).saturating_add(2 + 19 + 8);
    let first_boundary = page_bytes / record_bytes;
    let start = first_boundary
        .saturating_sub(RERANK_CANDIDATES / 2)
        .min(documents - RERANK_CANDIDATES);
    (start..start + RERANK_CANDIDATES).collect()
}

fn strided_ordinals(documents: usize) -> Vec<usize> {
    (0..RERANK_CANDIDATES)
        .map(|ordinal| ordinal * (documents - 1) / (RERANK_CANDIDATES - 1))
        .collect()
}

fn rerank_query(query_vector: &[f32], ordinals: &[usize], snapshot: CommitSeq) -> IndexQuery {
    IndexQuery::VectorRerank {
        tenant: TenantId::parse("tenant-benchmark").unwrap(),
        vector: query_vector.to_vec(),
        candidates: ordinals.iter().copied().map(resource).collect(),
        limit: QUERY_LIMIT,
        snapshot,
    }
}

fn oracle(
    query: &[f32],
    ordinals: &[usize],
    dimension: usize,
    compressible: bool,
) -> Vec<(String, u32)> {
    let mut values = ordinals
        .iter()
        .map(|ordinal| {
            let id = resource(*ordinal);
            let distance = vector_distance(
                VectorMetric::Cosine,
                query,
                &vector_values(*ordinal, dimension, compressible),
            )
            .unwrap();
            (id, 1.0_f32 - distance)
        })
        .collect::<Vec<_>>();
    values.sort_by(|left, right| {
        right
            .1
            .total_cmp(&left.1)
            .then_with(|| left.0.cmp(&right.0))
    });
    values.truncate(QUERY_LIMIT);
    values
        .into_iter()
        .map(|(id, score)| (id.as_str().to_owned(), score.to_bits()))
        .collect()
}

fn score_bits(result: &CandidateSet) -> Vec<(String, u32)> {
    result
        .scores
        .iter()
        .map(|score| (score.id.as_str().to_owned(), score.score.to_bits()))
        .collect()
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
        rerank_candidates: delta!(rerank_candidates),
        rerank_unique_candidates: delta!(rerank_unique_candidates),
        rerank_matched_candidates: delta!(rerank_matched_candidates),
        rerank_distinct_pages: delta!(rerank_distinct_pages),
        rerank_data_extents: delta!(rerank_data_extents),
        rerank_target_page_bytes: delta!(rerank_target_page_bytes),
        rerank_gap_bytes: delta!(rerank_gap_bytes),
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
        rerank_candidates: add!(rerank_candidates),
        rerank_unique_candidates: add!(rerank_unique_candidates),
        rerank_matched_candidates: add!(rerank_matched_candidates),
        rerank_distinct_pages: add!(rerank_distinct_pages),
        rerank_data_extents: add!(rerank_data_extents),
        rerank_target_page_bytes: add!(rerank_target_page_bytes),
        rerank_gap_bytes: add!(rerank_gap_bytes),
        budget_aborts: add!(budget_aborts),
        deadline_aborts: add!(deadline_aborts),
    }
}

fn assert_codec_digests(cases: &[CaseResult]) {
    for compressible in [true, false] {
        let matching = cases
            .iter()
            .filter(|case| case.compressible == compressible)
            .collect::<Vec<_>>();
        let authority = matching.first().unwrap();
        assert!(matching.iter().all(|case| {
            case.full_scan.digest == authority.full_scan.digest
                && case.clustered.digest == authority.clustered.digest
                && case.strided.digest == authority.strided.digest
        }));
    }
}

fn physical_threshold_rejections(cases: &[CaseResult], samples: usize) -> Vec<String> {
    let mut rejections = Vec::new();
    for case in cases {
        let full_p95 = percentile(&case.full_scan.samples_ns, 95);
        let clustered_p95 = percentile(&case.clustered.samples_ns, 95);
        let full_p99 = percentile(&case.full_scan.samples_ns, 99);
        let clustered_p99 = percentile(&case.clustered.samples_ns, 99);
        if clustered_p95.saturating_mul(2) > full_p95 {
            rejections.push(format!(
                "{} clustered P95 reduction is below 50%",
                case.name
            ));
        }
        if clustered_p99 > full_p99 {
            rejections.push(format!("{} clustered P99 exceeds full scan", case.name));
        }
        if case.clustered.source.read_bytes.saturating_mul(5) > case.full_scan.source.read_bytes {
            rejections.push(format!(
                "{} clustered source byte reduction is below 80%",
                case.name
            ));
        }
        if case.clustered.provider.rerank_data_extents
            > case.clustered.provider.rerank_distinct_pages
        {
            rejections.push(format!("{} extent count exceeds page count", case.name));
        }
        if case.clustered.provider.checksum_failures != 0 {
            rejections.push(format!("{} recorded checksum failures", case.name));
        }
        if case.clustered.samples_ns.len() != samples {
            rejections.push(format!("{} has an incomplete sample set", case.name));
        }
    }
    if !cases.iter().any(|case| {
        case.clustered.provider.rerank_data_extents < case.clustered.provider.rerank_distinct_pages
    }) {
        rejections.push("no case proved adjacent-page extent coalescing".into());
    }
    rejections
}

fn case_json(case: &CaseResult, samples: usize) -> Value {
    json!({
        "name":case.name,
        "compression":case.compression,
        "distribution":if case.compressible { "compressible" } else { "incompressible" },
        "artifact_bytes":case.artifact_bytes,
        "data_bytes":case.data_bytes,
        "source_backends":case.source_backends,
        "runtime_peak_bytes":case.runtime_peak_bytes,
        "query_memory":case.query_memory,
        "full_scan":arm_json(&case.full_scan, samples),
        "clustered_64":arm_json(&case.clustered, samples),
        "strided_64":arm_json(&case.strided, samples),
        "clustered_source_byte_reduction":1.0
            - case.clustered.source.read_bytes as f64 / case.full_scan.source.read_bytes as f64,
    })
}

fn arm_json(arm: &ArmAccumulator, samples: usize) -> Value {
    json!({
        "latency":distribution(&arm.samples_ns),
        "thread_schedstat":thread_schedstat_report(&arm.schedstat_samples),
        "source":arm.source,
        "provider":arm.provider,
        "result_digest":arm.digest,
        "source_bytes_per_query":arm.source.read_bytes as f64 / samples as f64,
        "source_calls_per_query":arm.source.read_calls as f64 / samples as f64,
    })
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
