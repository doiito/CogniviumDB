use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use cognivium_common::{Deadline, Digest, ResourceBudget};
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactRangeSnapshot, ArtifactSourceUsage, ArtifactStore,
    DeltaOperation, IndexDelta, IndexDescriptor, IndexProvider, IndexQuery, VectorMetric,
    VectorNormalization, descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};
use serde_json::{Value, json};

use super::{
    PagedVectorCompression, PagedVectorConfig, PagedVectorIndexProvider, PagedVectorResources,
};

const SAMPLES: usize = 30;
const DEFAULT_DOCUMENTS: usize = 100_000;
const DEFAULT_DIMENSION: usize = 64;
const QUERY_LIMIT: usize = 25;
const RUNTIME_BYTES: usize = 4 * 1024 * 1024 * 1024;

#[derive(Debug)]
struct CaseResult {
    name: String,
    metric: VectorMetric,
    normalization: VectorNormalization,
    compression: PagedVectorCompression,
    compressible: bool,
    artifact_bytes: u64,
    data_bytes: u64,
    build_ns: u64,
    publish_ns: u64,
    open_samples: Vec<u64>,
    query_samples: Vec<u64>,
    open_source_usage: ArtifactSourceUsage,
    query_source_usage: ArtifactSourceUsage,
    source_backends: BTreeSet<&'static str>,
    result_digest: Digest,
    process: ProcessDelta,
    runtime_peak_bytes: usize,
}

#[derive(Debug, Clone, Copy, Default)]
struct ProcessSnapshot {
    minor_faults: u64,
    major_faults: u64,
    user_ticks: u64,
    system_ticks: u64,
    high_water_kib: u64,
}

#[derive(Debug, Clone, Copy, Default)]
struct ProcessDelta {
    minor_faults: u64,
    major_faults: u64,
    user_ticks: u64,
    system_ticks: u64,
    high_water_kib: u64,
    storage_read_bytes: Option<u64>,
    storage_write_bytes: Option<u64>,
    read_calls: Option<u64>,
    write_calls: Option<u64>,
}

#[test]
#[ignore = "requires COGNIVIUM_PAGED_VECTOR_HDD_ROOT and a new persistent-media report"]
fn persistent_paged_vector_codec_and_scan_profile() {
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_PAGED_VECTOR_HDD_ROOT")
            .expect("persistent paged-vector benchmark root required"),
    )
    .unwrap();
    assert_persistent(&root);
    let documents = positive_env("COGNIVIUM_PAGED_VECTOR_DOCUMENTS", DEFAULT_DOCUMENTS);
    let dimension = positive_env("COGNIVIUM_PAGED_VECTOR_DIMENSION", DEFAULT_DIMENSION);
    let page_bytes = positive_env("COGNIVIUM_PAGED_VECTOR_PAGE_BYTES", 256 * 1024);
    let source_status = command("git", &["status", "--porcelain"]).unwrap();
    let source_dirty = source_status
        .lines()
        .any(|line| !line.trim_end().ends_with(".gitignore"));
    let (report, mut environment) = report_from_env("COGNIVIUM_PAGED_VECTOR_HDD_REPORT").unwrap();
    environment["benchmark_root"] = json!(root);
    environment["filesystem"] =
        json!(command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap());
    environment["cache_state"] = json!(
        "range-open samples rotate file handles but do not evict host page cache; query samples are warm"
    );
    environment["crc32"] = json!(cognivium_common::checksum::process_kernel().info());

    let workspace = tempfile::Builder::new()
        .prefix("paged-vector-hdd-")
        .tempdir_in(&root)
        .unwrap();
    let mut results = Vec::new();
    for compressible in [true, false] {
        for compression in [
            PagedVectorCompression::Raw,
            PagedVectorCompression::AdaptiveLz4Fast,
            PagedVectorCompression::AdaptiveZstdLevel1,
        ] {
            results.push(run_case(
                workspace.path(),
                documents,
                dimension,
                page_bytes,
                compressible,
                compression,
                (VectorMetric::Cosine, VectorNormalization::None),
            ));
        }
    }

    let comparisons = results
        .iter()
        .filter(|result| result.compression == PagedVectorCompression::Raw)
        .flat_map(|raw| {
            results
                .iter()
                .filter(move |candidate| {
                    candidate.compressible == raw.compressible
                        && candidate.compression != PagedVectorCompression::Raw
                })
                .map(move |candidate| {
                    assert_eq!(raw.result_digest, candidate.result_digest);
                    json!({
                        "distribution":if raw.compressible { "compressible" } else { "incompressible" },
                        "candidate":candidate.name,
                        "artifact_byte_ratio":candidate.artifact_bytes as f64 / raw.artifact_bytes as f64,
                        "open_relative_change_ci95":paired_change_ci95(&raw.open_samples, &candidate.open_samples),
                        "query_relative_change_ci95":paired_change_ci95(&raw.query_samples, &candidate.query_samples),
                    })
                })
        })
        .collect::<Vec<_>>();
    write_report(
        report,
        &json!({
            "schema":"cognivium-paged-vector-hdd-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "source_dirty":source_dirty,
            "excluded_user_worktree_paths":[".gitignore"],
            "environment":environment,
            "documents":documents,
            "dimension":dimension,
            "decoded_page_bytes":page_bytes,
            "samples_per_open_and_query_case":SAMPLES,
            "validation_tier":if documents >= 100_000 { "hdd-regression" } else { "smoke-only" },
            "timed_scope":"build once; streaming publication once; 30 verified range-open plus provider-open rotations; 30 exact single-tenant warm scans",
            "invariants":"all codecs return the same canonical top-k digest for each data distribution; query memory is released; source byte accounting is monotonic",
            "limitations":[
                "a ROTA=1 virtual disk is not a certified physical HDD",
                "no privileged host cache eviction; physical read counters may remain zero",
                "single process and single query concurrency; rebuild/backup interference is not covered",
                "native ARM64 CI covers correctness but this report only describes the executing architecture",
                "one build/publication observation per case is setup evidence, not a latency distribution"
            ],
            "cases":results.iter().map(case_json).collect::<Vec<_>>(),
            "paired_codec_comparisons":comparisons,
        }),
    )
    .unwrap();
}

#[test]
#[ignore = "requires COGNIVIUM_VECTOR_METRIC_HDD_ROOT and a new persistent-media report"]
fn persistent_vector_metric_exact_scan_profile() {
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_VECTOR_METRIC_HDD_ROOT")
            .expect("persistent vector metric benchmark root required"),
    )
    .unwrap();
    assert_persistent(&root);
    let documents = positive_env("COGNIVIUM_VECTOR_METRIC_DOCUMENTS", 10_000);
    let dimension = positive_env("COGNIVIUM_VECTOR_METRIC_DIMENSION", DEFAULT_DIMENSION).max(2);
    let page_bytes = positive_env("COGNIVIUM_VECTOR_METRIC_PAGE_BYTES", 256 * 1024);
    let (report, mut environment) = report_from_env("COGNIVIUM_VECTOR_METRIC_HDD_REPORT").unwrap();
    environment["benchmark_root"] = json!(root);
    environment["filesystem"] =
        json!(command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap());
    environment["cache_state"] = json!("warm exact scans; host page cache is not evicted");
    let workspace = tempfile::Builder::new()
        .prefix("hyperbolic-paged-hdd-")
        .tempdir_in(&root)
        .unwrap();
    let results = [
        (VectorMetric::Cosine, VectorNormalization::None),
        (VectorMetric::L2, VectorNormalization::None),
        (VectorMetric::L2Squared, VectorNormalization::None),
        (VectorMetric::InnerProduct, VectorNormalization::None),
        (
            VectorMetric::InnerProduct,
            VectorNormalization::OnWriteAndQuery,
        ),
        (VectorMetric::Poincare, VectorNormalization::None),
        (VectorMetric::Lorentz, VectorNormalization::None),
    ]
    .into_iter()
    .map(|(metric, normalization)| {
        run_case(
            workspace.path(),
            documents,
            dimension,
            page_bytes,
            false,
            PagedVectorCompression::Raw,
            (metric, normalization),
        )
    })
    .collect::<Vec<_>>();
    write_report(
        report,
        &json!({
            "schema":"cognivium-vector-metric-paged-hdd-v2",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "environment":environment,
            "documents":documents,
            "dimension":dimension,
            "samples_per_metric":SAMPLES,
            "timed_scope":"verified range-open plus exact warm full-tenant scan; no host cache eviction",
            "validation_tier":if documents >= 100_000 { "hdd-regression" } else { "smoke-only" },
            "limitations":[
                "physical HDD certification requires ROTA=1 and non-zero physical-read evidence",
                "warm-cache results do not predict cold latency",
                "the executing host does not certify native ARM64 performance"
            ],
            "cases":results.iter().map(case_json).collect::<Vec<_>>(),
        }),
    )
    .unwrap();
}

fn run_case(
    root: &Path,
    documents: usize,
    dimension: usize,
    page_bytes: usize,
    compressible: bool,
    compression: PagedVectorCompression,
    semantics: (VectorMetric, VectorNormalization),
) -> CaseResult {
    let (metric, normalization) = semantics;
    let name = format!(
        "{metric:?}-{normalization:?}-{}-{compression:?}",
        if compressible {
            "compressible"
        } else {
            "incompressible"
        }
    )
    .to_ascii_lowercase();
    let case_root = root.join(&name);
    fs::create_dir(&case_root).unwrap();
    let provider = PagedVectorIndexProvider::new(
        ProviderId::parse("builtin.vector.paged-exact").unwrap(),
        PagedVectorResources::isolated(page_bytes.saturating_mul(16).saturating_add(1024 * 1024)),
    );
    let config = PagedVectorConfig {
        dimension: u32::try_from(dimension).unwrap(),
        metric,
        curvature: 1.0,
        normalization,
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
    let encoded = serde_json::to_vec(&config).unwrap();
    let normalized = provider.normalize_config(&encoded).unwrap();
    let descriptor = benchmark_descriptor(&provider, &normalized, &name);
    let deltas = fixture(documents, dimension, compressible, metric);
    let runtime = IndexMemoryRuntime::isolated(RUNTIME_BYTES);
    let process_before = process_snapshot();
    let io_before = process_io_counters();

    let started = Instant::now();
    let output = runtime
        .build(&provider, descriptor.clone(), &normalized, &deltas)
        .unwrap();
    let build_ns = elapsed_ns(started);
    drop(deltas);
    let store = LocalArtifactStore::open(&case_root).unwrap();
    let seed = ArtifactManifestSeed {
        format: descriptor.format,
        key: ArtifactKey {
            index_id: descriptor.id.clone(),
            generation: descriptor.generation,
        },
        provider: descriptor.provider.clone(),
        descriptor_digest: descriptor_digest(&descriptor).unwrap(),
        config_digest: descriptor.config_digest.clone(),
        watermark: output.watermark(),
    };
    let started = Instant::now();
    let published = output.publish(&store, seed).unwrap();
    let publish_ns = elapsed_ns(started);
    let artifact_bytes = published.manifest.body.total_bytes;
    let data_bytes = published.manifest.body.files[super::DATA_FILE].bytes;

    let mut open_samples = Vec::with_capacity(SAMPLES);
    for _ in 0..SAMPLES {
        let started = Instant::now();
        let snapshot = store
            .open_range(
                &published.manifest.body.seed.key,
                &published.manifest.manifest_digest,
            )
            .unwrap();
        let index = runtime
            .open_range(&provider, descriptor.clone(), &normalized, snapshot)
            .unwrap();
        index.verify().unwrap();
        open_samples.push(elapsed_ns(started));
        drop(index);
    }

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
    let open_source_usage = source_usage(&sources);
    let index = runtime
        .open_range(&provider, descriptor, &normalized, snapshot)
        .unwrap();
    let before_queries = source_usage(&sources);
    let query_vector = vector_values(37, dimension, compressible, metric);
    let query = IndexQuery::VectorKnn {
        tenant: TenantId::parse("tenant-benchmark").unwrap(),
        vector: query_vector,
        limit: QUERY_LIMIT,
        snapshot: index.watermark().delta_seq,
    };
    let mut query_samples = Vec::with_capacity(SAMPLES);
    let mut result_digest = None;
    for _ in 0..SAMPLES {
        let mut budget = ResourceBudget::new(
            documents.saturating_add(1),
            artifact_bytes.saturating_mul(2),
            Deadline::after(Duration::from_secs(120)),
        );
        let started = Instant::now();
        let result = index.search(&query, &mut budget).unwrap();
        query_samples.push(elapsed_ns(started));
        let digest = Digest::blake3(&serde_json::to_vec(&result).unwrap());
        assert_eq!(*result_digest.get_or_insert_with(|| digest.clone()), digest);
    }
    let query_source_usage = usage_delta(before_queries, source_usage(&sources));
    assert_eq!(provider.query_memory_snapshot().memory.used, 0);
    drop(index);
    drop(sources);
    let process_after = process_snapshot();
    let io_after = process_io_counters();
    let runtime_peak_bytes = runtime.snapshot().memory.peak;
    drop(runtime);
    CaseResult {
        name,
        metric,
        normalization,
        compression,
        compressible,
        artifact_bytes,
        data_bytes,
        build_ns,
        publish_ns,
        open_samples,
        query_samples,
        open_source_usage,
        query_source_usage,
        source_backends,
        result_digest: result_digest.unwrap(),
        process: process_delta(process_before, process_after, io_before, io_after),
        runtime_peak_bytes,
    }
}

fn fixture(
    documents: usize,
    dimension: usize,
    compressible: bool,
    metric: VectorMetric,
) -> Vec<IndexDelta> {
    (0..documents)
        .map(|ordinal| IndexDelta {
            commit_seq: CommitSeq(ordinal as u64 + 1),
            tenant: TenantId::parse("tenant-benchmark").unwrap(),
            resource_id: ResourceId::parse(format!("vector-{ordinal:012}")).unwrap(),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::new(),
            ordered_fields: BTreeMap::new(),
            text: None,
            vector: Some(vector_values(ordinal, dimension, compressible, metric)),
            prior_vector_presence: None,
            links: Vec::new(),
            graph: None,
        })
        .collect()
}

fn vector_values(
    seed: usize,
    dimension: usize,
    compressible: bool,
    metric: VectorMetric,
) -> Vec<f32> {
    let mut values = if compressible {
        (0..dimension)
            .map(|column| ((column % 8) + 1) as f32 / 8.0)
            .collect::<Vec<_>>()
    } else {
        let mut state = (seed as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        (0..dimension)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                let mantissa = (state as u32) & 0x007f_ffff;
                f32::from_bits(0x3f00_0000 | mantissa)
            })
            .collect::<Vec<_>>()
    };
    match metric {
        VectorMetric::Cosine
        | VectorMetric::L2
        | VectorMetric::L2Squared
        | VectorMetric::InnerProduct => values,
        VectorMetric::Poincare => {
            let norm = values
                .iter()
                .map(|value| f64::from(*value) * f64::from(*value))
                .sum::<f64>()
                .sqrt();
            for value in &mut values {
                *value = (f64::from(*value) * 0.7 / norm) as f32;
            }
            values
        }
        VectorMetric::Lorentz => {
            values.truncate(dimension - 1);
            let spatial_norm = values
                .iter()
                .map(|value| f64::from(*value) * f64::from(*value))
                .sum::<f64>();
            let mut lorentz = Vec::with_capacity(dimension);
            lorentz.push((1.0 + spatial_norm).sqrt() as f32);
            lorentz.extend(values);
            lorentz
        }
    }
}

fn benchmark_descriptor(
    provider: &PagedVectorIndexProvider,
    normalized: &[u8],
    name: &str,
) -> IndexDescriptor {
    let format = provider.preferred_format();
    IndexDescriptor {
        id: IndexId::parse(format!("paged-{name}")).unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Claim,
        capabilities: provider.capabilities_for_format(format).unwrap(),
        format,
        generation: Generation(1),
        config_digest: provider.validate(normalized).unwrap(),
    }
}

fn source_usage(snapshot: &ArtifactRangeSnapshot) -> ArtifactSourceUsage {
    snapshot
        .files
        .values()
        .map(|file| file.source.usage())
        .fold(ArtifactSourceUsage::default(), |total, usage| {
            ArtifactSourceUsage {
                read_calls: total.read_calls.saturating_add(usage.read_calls),
                read_bytes: total.read_bytes.saturating_add(usage.read_bytes),
                read_errors: total.read_errors.saturating_add(usage.read_errors),
                backend_calls: total.backend_calls.saturating_add(usage.backend_calls),
                backend_interrupts: total
                    .backend_interrupts
                    .saturating_add(usage.backend_interrupts),
                backend_short_progress: total
                    .backend_short_progress
                    .saturating_add(usage.backend_short_progress),
            }
        })
}

fn usage_delta(before: ArtifactSourceUsage, after: ArtifactSourceUsage) -> ArtifactSourceUsage {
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

fn assert_persistent(root: &Path) {
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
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

fn process_snapshot() -> ProcessSnapshot {
    let stat = fs::read_to_string("/proc/self/stat").ok();
    let fields = stat
        .as_deref()
        .and_then(|text| text.rsplit_once(')'))
        .map(|(_, fields)| fields.split_whitespace().collect::<Vec<_>>())
        .unwrap_or_default();
    let field = |index: usize| {
        fields
            .get(index)
            .and_then(|value| value.parse().ok())
            .unwrap_or(0)
    };
    let high_water_kib = fs::read_to_string("/proc/self/status")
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
        .unwrap_or(0);
    ProcessSnapshot {
        minor_faults: field(7),
        major_faults: field(9),
        user_ticks: field(11),
        system_ticks: field(12),
        high_water_kib,
    }
}

fn process_delta(
    before: ProcessSnapshot,
    after: ProcessSnapshot,
    io_before: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
    io_after: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
) -> ProcessDelta {
    let mut delta = ProcessDelta {
        minor_faults: after.minor_faults.saturating_sub(before.minor_faults),
        major_faults: after.major_faults.saturating_sub(before.major_faults),
        user_ticks: after.user_ticks.saturating_sub(before.user_ticks),
        system_ticks: after.system_ticks.saturating_sub(before.system_ticks),
        high_water_kib: after.high_water_kib,
        ..ProcessDelta::default()
    };
    if let (Some(before), Some(after)) = (io_before, io_after) {
        delta.storage_read_bytes =
            Some(after.storage_bytes[0].saturating_sub(before.storage_bytes[0]));
        delta.storage_write_bytes =
            Some(after.storage_bytes[1].saturating_sub(before.storage_bytes[1]));
        delta.read_calls =
            Some(after.read_write_calls[0].saturating_sub(before.read_write_calls[0]));
        delta.write_calls =
            Some(after.read_write_calls[1].saturating_sub(before.read_write_calls[1]));
    }
    delta
}

fn case_json(result: &CaseResult) -> Value {
    json!({
        "name":result.name,
        "metric":result.metric,
        "normalization":result.normalization,
        "compression":result.compression,
        "distribution":if result.compressible { "compressible" } else { "incompressible" },
        "artifact_bytes":result.artifact_bytes,
        "data_bytes":result.data_bytes,
        "build_ns":result.build_ns,
        "streaming_publish_ns":result.publish_ns,
        "verified_range_plus_provider_open":distribution(&result.open_samples),
        "exact_query":distribution(&result.query_samples),
        "range_snapshot_source_usage":result.open_source_usage,
        "query_source_usage":result.query_source_usage,
        "source_backends":result.source_backends,
        "query_source_bytes_per_scan":result.query_source_usage.read_bytes as f64 / SAMPLES as f64,
        "query_read_amplification":result.query_source_usage.read_bytes as f64
            / SAMPLES as f64 / result.data_bytes as f64,
        "result_digest":result.result_digest,
        "runtime_peak_bytes":result.runtime_peak_bytes,
        "process":{
            "minor_faults":result.process.minor_faults,
            "major_faults":result.process.major_faults,
            "user_ticks":result.process.user_ticks,
            "system_ticks":result.process.system_ticks,
            "high_water_kib":result.process.high_water_kib,
            "storage_read_bytes":result.process.storage_read_bytes,
            "storage_write_bytes":result.process.storage_write_bytes,
            "read_calls":result.process.read_calls,
            "write_calls":result.process.write_calls,
        }
    })
}
