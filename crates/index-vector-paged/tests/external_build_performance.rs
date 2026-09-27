use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use cognivium_common::{Deadline, Digest, ResourceBudget};
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactRangeSnapshot, ArtifactSourceUsage, ArtifactStore,
    DeltaOperation, ExternalBuildReceipt, ExternalBuildSourceShape, ExternalWorkspaceUsage,
    IndexDelta, IndexDeltaSource, IndexDescriptor, IndexProvider, IndexQuery, IndexWatermark,
    VectorMetric, descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_index_vector_paged::{
    PagedVectorCompression, PagedVectorConfig, PagedVectorIndexProvider, PagedVectorResources,
};
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};
use serde_json::{Value, json};

const DEFAULT_SAMPLES: usize = 30;
const DEFAULT_DOCUMENTS: usize = 100_000;
const DEFAULT_DIMENSION: usize = 64;
const DEFAULT_PAGE_BYTES: usize = 256 * 1024;
const RUNTIME_BYTES: usize = 512 * 1024 * 1024;
const QUERY_LIMIT: usize = 25;
const RUN_MEMORY_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Debug)]
struct GeneratedSource {
    shape: ExternalBuildSourceShape,
    documents: usize,
    dimension: usize,
    compressible: bool,
    next: usize,
}

impl GeneratedSource {
    fn new(documents: usize, dimension: usize, compressible: bool) -> Self {
        let mut bytes = 0_u64;
        let mut maximum_record_bytes = 0_u64;
        for ordinal in 0..documents {
            let record_bytes =
                index_delta_memory_bytes(&delta(ordinal, dimension, compressible)).unwrap();
            maximum_record_bytes = maximum_record_bytes.max(record_bytes);
            bytes = bytes
                .checked_add(record_bytes)
                .expect("source shape byte count must fit u64");
        }
        Self {
            shape: ExternalBuildSourceShape {
                snapshot: CommitSeq(u64::try_from(documents).unwrap()),
                maximum_records: u64::try_from(documents).unwrap(),
                maximum_input_bytes: bytes,
                maximum_record_bytes,
                maximum_text_bytes: 0,
            },
            documents,
            dimension,
            compressible,
            next: 0,
        }
    }
}

impl IndexDeltaSource for GeneratedSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn next(&mut self) -> cognivium_common::Result<Option<IndexDelta>> {
        if self.next == self.documents {
            return Ok(None);
        }
        let ordinal = self.next;
        self.next += 1;
        Ok(Some(delta(ordinal, self.dimension, self.compressible)))
    }
}

#[derive(Debug)]
struct CaseResult {
    name: String,
    compression: PagedVectorCompression,
    compressible: bool,
    build_samples: Vec<u64>,
    open_samples: Vec<u64>,
    query_samples: Vec<u64>,
    artifact_bytes: Vec<u64>,
    scratch_written_bytes: Vec<u64>,
    scratch_read_bytes: Vec<u64>,
    runtime_peak_bytes: Vec<u64>,
    capacity_peak_reserved_bytes: Vec<u64>,
    process_minor_faults: Vec<u64>,
    process_major_faults: Vec<u64>,
    process_user_ticks: Vec<u64>,
    process_system_ticks: Vec<u64>,
    process_high_water_kib: Vec<u64>,
    process_storage_read_bytes: Vec<Option<u64>>,
    process_storage_write_bytes: Vec<Option<u64>>,
    process_read_calls: Vec<Option<u64>>,
    process_write_calls: Vec<Option<u64>>,
    representative_receipt: ExternalBuildReceipt,
    representative_workspace: ExternalWorkspaceUsage,
    result_digest: Digest,
}

#[test]
#[ignore = "requires COGNIVIUM_EXTERNAL_BUILD_ROOT and a new persistent-media report"]
fn persistent_external_build_profile() {
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_EXTERNAL_BUILD_ROOT")
            .expect("persistent external-build benchmark root required"),
    )
    .unwrap();
    assert_persistent(&root);
    let samples = positive_env("COGNIVIUM_EXTERNAL_BUILD_SAMPLES", DEFAULT_SAMPLES);
    let documents = positive_env("COGNIVIUM_EXTERNAL_BUILD_DOCUMENTS", DEFAULT_DOCUMENTS);
    let dimension = positive_env("COGNIVIUM_EXTERNAL_BUILD_DIMENSION", DEFAULT_DIMENSION);
    let page_bytes = positive_env("COGNIVIUM_EXTERNAL_BUILD_PAGE_BYTES", DEFAULT_PAGE_BYTES);
    let source_status = command("git", &["status", "--porcelain"]).unwrap();
    let source_dirty = source_status
        .lines()
        .any(|line| !line.trim_end().ends_with(".gitignore"));
    let (report, mut environment) = report_from_env("COGNIVIUM_EXTERNAL_BUILD_REPORT").unwrap();
    environment["benchmark_root"] = json!(root);
    environment["filesystem"] =
        json!(command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap());
    environment["cache_state"] = json!(
        "fresh namespaces and file handles; no privileged host cache eviction; cache temperature uncontrolled"
    );
    environment["crc32"] = json!(cognivium_common::checksum::process_kernel().info());

    let workspace = tempfile::Builder::new()
        .prefix("external-build-hdd-")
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
    for distribution_kind in [true, false] {
        let expected = cases
            .iter()
            .find(|case| {
                case.compressible == distribution_kind
                    && case.compression == PagedVectorCompression::Raw
            })
            .unwrap()
            .result_digest
            .clone();
        assert!(
            cases
                .iter()
                .filter(|case| case.compressible == distribution_kind)
                .all(|case| case.result_digest == expected)
        );
    }
    let comparisons = cases
        .iter()
        .filter(|case| case.compression == PagedVectorCompression::Raw)
        .flat_map(|raw| {
            cases
                .iter()
                .filter(move |candidate| {
                    candidate.compressible == raw.compressible
                        && candidate.compression != PagedVectorCompression::Raw
                })
                .map(move |candidate| {
                    json!({
                        "distribution":distribution_name(raw.compressible),
                        "candidate":candidate.name,
                        "build_relative_change_ci95":paired_change_ci95(&raw.build_samples, &candidate.build_samples),
                        "query_relative_change_ci95":paired_change_ci95(&raw.query_samples, &candidate.query_samples),
                        "artifact_byte_ratio_mean":mean(&candidate.artifact_bytes) / mean(&raw.artifact_bytes),
                    })
                })
        })
        .collect::<Vec<_>>();
    let production_shape = samples >= 30 && documents >= 100_000 && dimension >= 64;
    let input_bytes = GeneratedSource::new(documents, dimension, true)
        .shape
        .maximum_input_bytes;
    write_report(
        report,
        &json!({
            "schema":"cognivium-external-index-build-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "source_dirty":source_dirty,
            "excluded_user_worktree_paths":[".gitignore"],
            "environment":environment,
            "samples_per_case":samples,
            "documents":documents,
            "dimension":dimension,
            "decoded_page_bytes":page_bytes,
            "source_input_bytes":input_bytes,
            "run_memory_bytes":RUN_MEMORY_BYTES,
            "input_exceeds_run_memory":input_bytes > RUN_MEMORY_BYTES,
            "validation_tier":if production_shape { "persistent-regression" } else { "smoke-only" },
            "timed_scope":"external Runtime plan/admission plus Provider build and Store durable publication; verified range open and exact query timed separately; source shape pass excluded",
            "invariants":"cursor input; successful receipt and workspace usage; no scratch namespace; operation/query/capacity reservations released; same exact top-k digest across samples and codecs",
            "limitations":[
                "a persistent virtual disk is not a certified physical HDD",
                "no privileged host cache eviction; physical read counters may remain zero",
                "single build and query concurrency; rebuild/backup interference is not covered",
                "native ARM64 correctness and performance require a separate native report",
                "final data codec matrix does not change Raw scratch v1"
            ],
            "cases":cases.iter().map(case_json).collect::<Vec<_>>(),
            "paired_codec_comparisons":comparisons,
        }),
    )
    .unwrap();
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
    let name = format!("{}-{compression:?}", distribution_name(compressible)).to_ascii_lowercase();
    let case_root = root.join(&name);
    fs::create_dir(&case_root).unwrap();
    let mut build_samples = Vec::with_capacity(samples);
    let mut open_samples = Vec::with_capacity(samples);
    let mut query_samples = Vec::with_capacity(samples);
    let mut artifact_bytes = Vec::with_capacity(samples);
    let mut scratch_written_bytes = Vec::with_capacity(samples);
    let mut scratch_read_bytes = Vec::with_capacity(samples);
    let mut runtime_peak_bytes = Vec::with_capacity(samples);
    let mut capacity_peak_reserved_bytes = Vec::with_capacity(samples);
    let mut process_minor_faults = Vec::with_capacity(samples);
    let mut process_major_faults = Vec::with_capacity(samples);
    let mut process_user_ticks = Vec::with_capacity(samples);
    let mut process_system_ticks = Vec::with_capacity(samples);
    let mut process_high_water_kib = Vec::with_capacity(samples);
    let mut process_storage_read_bytes = Vec::with_capacity(samples);
    let mut process_storage_write_bytes = Vec::with_capacity(samples);
    let mut process_read_calls = Vec::with_capacity(samples);
    let mut process_write_calls = Vec::with_capacity(samples);
    let mut representative_receipt = None;
    let mut representative_workspace = None;
    let mut result_digest = None;

    for sample in 0..samples {
        let sample_root = tempfile::Builder::new()
            .prefix(&format!("sample-{sample:03}-"))
            .tempdir_in(&case_root)
            .unwrap();
        let resources = PagedVectorResources::isolated(
            page_bytes.saturating_mul(16).saturating_add(1024 * 1024),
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
        let encoded = serde_json::to_vec(&config).unwrap();
        let normalized = provider.normalize_config(&encoded).unwrap();
        let descriptor = descriptor(&provider, &normalized, &name, sample);
        let mut source = GeneratedSource::new(documents, dimension, compressible);
        let runtime = IndexMemoryRuntime::isolated(RUNTIME_BYTES);
        let device_io = DeviceIoGovernor::new(Default::default()).unwrap();
        let store = LocalArtifactStore::open_with_governor(
            sample_root.path().join("artifacts"),
            device_io.clone(),
        )
        .unwrap();
        let seed = seed(&descriptor, source.shape());
        let io_before = process_io_counters();
        let process_before = process_snapshot();
        let started = Instant::now();
        let published = runtime
            .build_external_and_publish(
                &provider,
                descriptor.clone(),
                &normalized,
                &store,
                seed,
                &mut source,
            )
            .unwrap();
        let build_ns = elapsed_ns(started);
        let process_after = process_snapshot();
        let io_after = process_io_counters();
        let receipt = published.output.receipt.clone();
        let workspace_usage = published.workspace;
        assert_eq!(workspace_usage.scratch_read_errors, 0);
        assert_eq!(
            workspace_usage.scratch_remove_calls,
            workspace_usage.scratch_write_calls
        );
        assert_eq!(workspace_usage.final_write_calls, 4);
        assert!(workspace_usage.scratch_written_bytes >= receipt.scratch_peak_bytes);
        assert_eq!(
            representative_receipt.get_or_insert_with(|| receipt.clone()),
            &receipt
        );
        assert_eq!(
            representative_workspace.get_or_insert(workspace_usage),
            &workspace_usage
        );

        let started = Instant::now();
        let snapshot = store
            .open_range(
                &published.manifest.body.seed.key,
                &published.manifest.manifest_digest,
            )
            .unwrap();
        let source_handles = snapshot.clone();
        let index = runtime
            .open_range(&provider, descriptor, &normalized, snapshot)
            .unwrap();
        index.verify().unwrap();
        let open_ns = elapsed_ns(started);
        let before_query = source_usage(&source_handles);
        let query = IndexQuery::VectorKnn {
            tenant: TenantId::parse("tenant-benchmark").unwrap(),
            vector: vector_values(37, dimension, compressible),
            limit: QUERY_LIMIT,
            snapshot: index.watermark().delta_seq,
        };
        let mut budget = ResourceBudget::new(
            documents.saturating_add(1),
            published.manifest.body.total_bytes.saturating_mul(2),
            Deadline::after(Duration::from_secs(120)),
        );
        let started = Instant::now();
        let result = index.search(&query, &mut budget).unwrap();
        let query_ns = elapsed_ns(started);
        let query_usage = usage_delta(before_query, source_usage(&source_handles));
        let digest = Digest::blake3(&serde_json::to_vec(&result).unwrap());
        assert_eq!(*result_digest.get_or_insert_with(|| digest.clone()), digest);
        drop(index);
        drop(source_handles);
        assert_eq!(runtime.snapshot().memory.used, 0);
        assert_eq!(provider.query_memory_snapshot().memory.used, 0);
        let device = device_io.snapshot().unwrap();
        assert_eq!(device.capacity.reserved_bytes, 0);
        assert_no_staging(sample_root.path());
        let runtime_snapshot = runtime.snapshot();
        let process = process_delta(process_before, process_after, io_before, io_after);

        build_samples.push(build_ns);
        open_samples.push(open_ns);
        query_samples.push(query_ns);
        artifact_bytes.push(published.manifest.body.total_bytes);
        scratch_written_bytes.push(workspace_usage.scratch_written_bytes);
        scratch_read_bytes.push(workspace_usage.scratch_read_bytes);
        runtime_peak_bytes.push(u64::try_from(runtime_snapshot.memory.peak).unwrap_or(u64::MAX));
        capacity_peak_reserved_bytes.push(device.capacity.peak_reserved_bytes);
        process_minor_faults.push(process.minor_faults);
        process_major_faults.push(process.major_faults);
        process_user_ticks.push(process.user_ticks);
        process_system_ticks.push(process.system_ticks);
        process_high_water_kib.push(process.high_water_kib);
        process_storage_read_bytes.push(process.storage_read_bytes);
        process_storage_write_bytes.push(process.storage_write_bytes);
        process_read_calls.push(process.read_calls);
        process_write_calls.push(process.write_calls);
        assert_eq!(query_usage.read_errors, 0);
    }
    CaseResult {
        name,
        compression,
        compressible,
        build_samples,
        open_samples,
        query_samples,
        artifact_bytes,
        scratch_written_bytes,
        scratch_read_bytes,
        runtime_peak_bytes,
        capacity_peak_reserved_bytes,
        process_minor_faults,
        process_major_faults,
        process_user_ticks,
        process_system_ticks,
        process_high_water_kib,
        process_storage_read_bytes,
        process_storage_write_bytes,
        process_read_calls,
        process_write_calls,
        representative_receipt: representative_receipt.unwrap(),
        representative_workspace: representative_workspace.unwrap(),
        result_digest: result_digest.unwrap(),
    }
}

fn descriptor(
    provider: &PagedVectorIndexProvider,
    normalized: &[u8],
    name: &str,
    sample: usize,
) -> IndexDescriptor {
    let format = provider.preferred_format();
    IndexDescriptor {
        id: IndexId::parse(format!("external-{name}-{sample:03}")).unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Claim,
        capabilities: provider.capabilities_for_format(format).unwrap(),
        format,
        generation: Generation(1),
        config_digest: provider.validate(normalized).unwrap(),
    }
}

fn seed(descriptor: &IndexDescriptor, source: ExternalBuildSourceShape) -> ArtifactManifestSeed {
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
            base_seq: source.snapshot,
            delta_seq: source.snapshot,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        },
    }
}

fn delta(ordinal: usize, dimension: usize, compressible: bool) -> IndexDelta {
    IndexDelta {
        commit_seq: CommitSeq(u64::try_from(ordinal).unwrap() + 1),
        tenant: TenantId::parse("tenant-benchmark").unwrap(),
        resource_id: ResourceId::parse(format!("vector-{ordinal:012}")).unwrap(),
        operation: DeltaOperation::Upsert,
        fields: BTreeMap::new(),
        ordered_fields: BTreeMap::new(),
        text: None,
        vector: Some(vector_values(ordinal, dimension, compressible)),
        prior_vector_presence: None,
        links: Vec::new(),
        graph: None,
    }
}

fn vector_values(seed: usize, dimension: usize, compressible: bool) -> Vec<f32> {
    if compressible {
        return (0..dimension)
            .map(|column| ((column % 8) + 1) as f32 / 8.0)
            .collect();
    }
    let mut state = (seed as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    (0..dimension)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let mantissa = (state as u32) & 0x007f_ffff;
            f32::from_bits(0x3f00_0000 | mantissa)
        })
        .collect()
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

fn distribution_name(compressible: bool) -> &'static str {
    if compressible {
        "compressible"
    } else {
        "incompressible"
    }
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos())
        .unwrap_or(u64::MAX)
        .max(1)
}

fn mean(values: &[u64]) -> f64 {
    values.iter().map(|value| *value as f64).sum::<f64>() / values.len() as f64
}

#[derive(Debug, Clone, Copy, Default)]
struct ProcessSnapshot {
    minor_faults: u64,
    major_faults: u64,
    user_ticks: u64,
    system_ticks: u64,
    high_water_kib: u64,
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

fn process_delta(
    before: ProcessSnapshot,
    after: ProcessSnapshot,
    io_before: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
    io_after: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
) -> ProcessDelta {
    let io = io_before.zip(io_after);
    ProcessDelta {
        minor_faults: after.minor_faults.saturating_sub(before.minor_faults),
        major_faults: after.major_faults.saturating_sub(before.major_faults),
        user_ticks: after.user_ticks.saturating_sub(before.user_ticks),
        system_ticks: after.system_ticks.saturating_sub(before.system_ticks),
        high_water_kib: after.high_water_kib,
        storage_read_bytes: io
            .map(|(before, after)| after.storage_bytes[0].saturating_sub(before.storage_bytes[0])),
        storage_write_bytes: io
            .map(|(before, after)| after.storage_bytes[1].saturating_sub(before.storage_bytes[1])),
        read_calls: io.map(|(before, after)| {
            after.read_write_calls[0].saturating_sub(before.read_write_calls[0])
        }),
        write_calls: io.map(|(before, after)| {
            after.read_write_calls[1].saturating_sub(before.read_write_calls[1])
        }),
    }
}

fn case_json(case: &CaseResult) -> Value {
    json!({
        "name":case.name,
        "compression":case.compression,
        "distribution":distribution_name(case.compressible),
        "build_and_publish":distribution(&case.build_samples),
        "verified_range_open":distribution(&case.open_samples),
        "exact_query":distribution(&case.query_samples),
        "artifact_bytes":case.artifact_bytes,
        "artifact_bytes_mean":mean(&case.artifact_bytes),
        "scratch_written_bytes":case.scratch_written_bytes,
        "scratch_written_bytes_mean":mean(&case.scratch_written_bytes),
        "scratch_read_bytes":case.scratch_read_bytes,
        "scratch_read_bytes_mean":mean(&case.scratch_read_bytes),
        "runtime_peak_bytes":distribution(&case.runtime_peak_bytes),
        "capacity_peak_reserved_bytes":distribution(&case.capacity_peak_reserved_bytes),
        "representative_receipt":case.representative_receipt,
        "representative_workspace":case.representative_workspace,
        "process":{
            "minor_faults":distribution(&case.process_minor_faults),
            "major_faults":distribution(&case.process_major_faults),
            "user_ticks":distribution(&case.process_user_ticks),
            "system_ticks":distribution(&case.process_system_ticks),
            "high_water_kib_max":case.process_high_water_kib.iter().copied().max().unwrap_or(0),
            "storage_read_bytes_total":sum_optional(&case.process_storage_read_bytes),
            "storage_write_bytes_total":sum_optional(&case.process_storage_write_bytes),
            "read_calls_total":sum_optional(&case.process_read_calls),
            "write_calls_total":sum_optional(&case.process_write_calls),
        },
        "result_digest":case.result_digest,
    })
}

fn sum_optional(values: &[Option<u64>]) -> Option<u64> {
    values.iter().try_fold(0_u64, |total, value| {
        total.checked_add(value.as_ref().copied()?)
    })
}
