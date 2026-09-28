use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cognivium_common::{Deadline, Digest, ResourceBudget};
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactSourceUsage, ArtifactStore, DeltaOperation,
    ExternalBuildProjection, ExternalBuildSourceShape, FormatVersion, IndexDelta, IndexDeltaSource,
    IndexDescriptor, IndexProvider, IndexQuery, IndexWatermark, VectorMetric, VectorNormalization,
    descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_index_vector_paged::{
    PagedVectorCandidateQuantization, PagedVectorCompression, PagedVectorConfig,
    PagedVectorIndexProvider, PagedVectorPartitioning, PagedVectorResources,
};
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_testkit::benchmark::block_device::{
    BlockStatSnapshot, KERNEL_SECTOR_BYTES, LeafBlockTopology, PhysicalHddRequirements,
};
use cognivium_testkit::benchmark::{
    ProcessIoCounters, command, current_thread_schedstat, distribution, process_io_counters,
    report_from_env, thread_schedstat_delta, write_report,
};
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};
use cognivium_vector_partition_centroid::PortableCentroidPartitioner;
use cognivium_vector_rabitq::SegmentedRaBitQ4;
use serde::Serialize;
use serde_json::{Value, json};

const TEST_NAME: &str = "format_1_3_million_scale_rss_and_persistent_media_gate";
const FORMAT: FormatVersion = FormatVersion { major: 1, minor: 3 };
const DEFAULT_DOCUMENTS: usize = 1_000_000;
const DEFAULT_DIMENSION: usize = 64;
const DEFAULT_PARTITIONS: usize = 256;
const DEFAULT_TRAINING_VECTORS: usize = 100_000;
const DEFAULT_TRAINING_ITERATIONS: usize = 12;
const DEFAULT_NPROBE: usize = 8;
const DEFAULT_QUERIES: usize = 30;
const DEFAULT_RUNTIME_BYTES: usize = 2 * 1024 * 1024 * 1024;
const DEFAULT_RSS_LIMIT_BYTES: u64 = 1024 * 1024 * 1024;
const QUERY_LIMIT: usize = 25;
const RERANK_FACTOR: u16 = 8;
const DATA_PAGE_BYTES: usize = 256 * 1024;
const DIRECTORY_NODE_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy)]
struct ScaleShape {
    documents: usize,
    dimension: usize,
    partitions: usize,
    training_vectors: usize,
    training_iterations: usize,
    nprobe: usize,
    queries: usize,
    runtime_bytes: usize,
    rss_limit_bytes: u64,
}

impl ScaleShape {
    fn from_env() -> Self {
        let value = Self {
            documents: positive_env("COGNIVIUM_FORMAT_1_3_SCALE_DOCUMENTS", DEFAULT_DOCUMENTS),
            dimension: positive_env("COGNIVIUM_FORMAT_1_3_SCALE_DIMENSION", DEFAULT_DIMENSION),
            partitions: positive_env("COGNIVIUM_FORMAT_1_3_SCALE_PARTITIONS", DEFAULT_PARTITIONS),
            training_vectors: positive_env(
                "COGNIVIUM_FORMAT_1_3_SCALE_TRAINING_VECTORS",
                DEFAULT_TRAINING_VECTORS,
            ),
            training_iterations: positive_env(
                "COGNIVIUM_FORMAT_1_3_SCALE_TRAINING_ITERATIONS",
                DEFAULT_TRAINING_ITERATIONS,
            ),
            nprobe: positive_env("COGNIVIUM_FORMAT_1_3_SCALE_NPROBE", DEFAULT_NPROBE),
            queries: positive_env("COGNIVIUM_FORMAT_1_3_SCALE_QUERIES", DEFAULT_QUERIES),
            runtime_bytes: positive_env(
                "COGNIVIUM_FORMAT_1_3_SCALE_RUNTIME_BYTES",
                DEFAULT_RUNTIME_BYTES,
            ),
            rss_limit_bytes: positive_u64_env(
                "COGNIVIUM_FORMAT_1_3_SCALE_RSS_LIMIT_BYTES",
                DEFAULT_RSS_LIMIT_BYTES,
            ),
        };
        assert!(value.documents >= QUERY_LIMIT * usize::from(RERANK_FACTOR));
        assert!(value.dimension >= 64);
        assert!(value.partitions <= value.documents);
        assert!(value.training_vectors <= value.documents);
        assert!(value.nprobe <= value.partitions);
        assert!(value.training_iterations <= usize::from(u16::MAX));
        value
    }

    fn production(self) -> bool {
        self.documents >= DEFAULT_DOCUMENTS
            && self.dimension >= DEFAULT_DIMENSION
            && self.partitions >= DEFAULT_PARTITIONS
            && self.training_vectors >= DEFAULT_TRAINING_VECTORS
            && self.training_iterations >= DEFAULT_TRAINING_ITERATIONS
            && self.nprobe >= DEFAULT_NPROBE
            && self.queries >= DEFAULT_QUERIES
    }

    fn child_env(self, command: &mut Command) {
        command
            .env(
                "COGNIVIUM_FORMAT_1_3_SCALE_DOCUMENTS",
                self.documents.to_string(),
            )
            .env(
                "COGNIVIUM_FORMAT_1_3_SCALE_DIMENSION",
                self.dimension.to_string(),
            )
            .env(
                "COGNIVIUM_FORMAT_1_3_SCALE_PARTITIONS",
                self.partitions.to_string(),
            )
            .env(
                "COGNIVIUM_FORMAT_1_3_SCALE_TRAINING_VECTORS",
                self.training_vectors.to_string(),
            )
            .env(
                "COGNIVIUM_FORMAT_1_3_SCALE_TRAINING_ITERATIONS",
                self.training_iterations.to_string(),
            )
            .env("COGNIVIUM_FORMAT_1_3_SCALE_NPROBE", self.nprobe.to_string())
            .env(
                "COGNIVIUM_FORMAT_1_3_SCALE_QUERIES",
                self.queries.to_string(),
            )
            .env(
                "COGNIVIUM_FORMAT_1_3_SCALE_RUNTIME_BYTES",
                self.runtime_bytes.to_string(),
            )
            .env(
                "COGNIVIUM_FORMAT_1_3_SCALE_RSS_LIMIT_BYTES",
                self.rss_limit_bytes.to_string(),
            );
    }
}

#[derive(Debug)]
struct GeneratedSource {
    shape: ExternalBuildSourceShape,
    projection: Option<ExternalBuildProjection>,
    documents: usize,
    dimension: usize,
    next: usize,
}

impl GeneratedSource {
    fn new(shape: ScaleShape) -> Self {
        let representative = delta(0, shape.dimension);
        let record_bytes = index_delta_memory_bytes(&representative).unwrap();
        let total_bytes = record_bytes
            .checked_mul(shape.documents as u64)
            .expect("scale input byte count must fit u64");
        Self {
            shape: ExternalBuildSourceShape {
                snapshot: CommitSeq(shape.documents as u64),
                maximum_records: shape.documents as u64,
                maximum_input_bytes: total_bytes,
                maximum_record_bytes: record_bytes,
                maximum_text_bytes: 0,
            }
            .validate()
            .unwrap(),
            projection: None,
            documents: shape.documents,
            dimension: shape.dimension,
            next: 0,
        }
    }

    fn profiled(shape: ScaleShape, fixture: &Fixture) -> Self {
        let mut pass = Self::new(shape);
        let mut profiler = fixture
            .provider
            .create_external_profiler(&fixture.descriptor, &fixture.normalized)
            .unwrap()
            .expect("format 1.3 must provide a source profiler");
        while let Some(delta) = pass.next().unwrap() {
            profiler.observe(&delta).unwrap();
        }
        let projection = profiler.finish(pass.shape).unwrap();
        let mut source = Self::new(shape);
        source.projection = Some(projection);
        source
    }
}

impl IndexDeltaSource for GeneratedSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn projection(&self) -> Option<&ExternalBuildProjection> {
        self.projection.as_ref()
    }

    fn next(&mut self) -> cognivium_common::Result<Option<IndexDelta>> {
        if self.next == self.documents {
            return Ok(None);
        }
        let ordinal = self.next;
        self.next += 1;
        Ok(Some(delta(ordinal, self.dimension)))
    }
}

struct Fixture {
    resources: PagedVectorResources,
    provider: PagedVectorIndexProvider,
    normalized: Vec<u8>,
    descriptor: IndexDescriptor,
}

impl Fixture {
    fn new(shape: ScaleShape) -> Self {
        let resources = PagedVectorResources::isolated(512 * 1024 * 1024);
        resources
            .segmented_quantizers
            .register(Arc::new(SegmentedRaBitQ4::new()))
            .unwrap();
        resources
            .partitioners
            .register(Arc::new(PortableCentroidPartitioner::new()))
            .unwrap();
        let provider = PagedVectorIndexProvider::new(
            ProviderId::parse("builtin.vector.paged-exact").unwrap(),
            resources.clone(),
        );
        let normalized = provider
            .normalize_config(&serde_json::to_vec(&config(shape)).unwrap())
            .unwrap();
        let descriptor = IndexDescriptor {
            id: IndexId::parse("claim-vector-format-1-3-scale").unwrap(),
            provider: provider.provider_id(),
            domain: Domain::Claim,
            capabilities: provider.capabilities_for_format(FORMAT).unwrap(),
            format: FORMAT,
            generation: Generation(1),
            config_digest: provider.validate(&normalized).unwrap(),
        };
        Self {
            resources,
            provider,
            normalized,
            descriptor,
        }
    }

    fn seed(&self, source: ExternalBuildSourceShape) -> ArtifactManifestSeed {
        ArtifactManifestSeed {
            format: FORMAT,
            key: ArtifactKey {
                index_id: self.descriptor.id.clone(),
                generation: self.descriptor.generation,
            },
            provider: self.descriptor.provider.clone(),
            descriptor_digest: descriptor_digest(&self.descriptor).unwrap(),
            config_digest: self.descriptor.config_digest.clone(),
            watermark: IndexWatermark {
                base_seq: source.snapshot,
                delta_seq: source.snapshot,
                schema_generation: Generation(0),
                policy_generation: Generation(0),
            },
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize)]
struct ProcessSnapshot {
    minor_faults: u64,
    major_faults: u64,
    user_ticks: u64,
    system_ticks: u64,
    vm_rss_kib: u64,
    vm_hwm_kib: u64,
    io: Option<SerializableIoCounters>,
}

#[derive(Debug, Clone, Copy, Serialize)]
struct SerializableIoCounters {
    storage_bytes: [u64; 2],
    read_write_calls: [u64; 2],
}

#[test]
#[ignore = "requires COGNIVIUM_FORMAT_1_3_SCALE_ROOT and a new persistent report"]
fn format_1_3_million_scale_rss_and_persistent_media_gate() {
    match std::env::var("COGNIVIUM_FORMAT_1_3_SCALE_CHILD").as_deref() {
        Ok("build") => return build_child(),
        Ok("query") => return query_child(),
        Ok(value) => panic!("unknown scale child mode: {value}"),
        Err(_) => {}
    }
    parent_gate();
}

fn parent_gate() {
    let shape = ScaleShape::from_env();
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_FORMAT_1_3_SCALE_ROOT")
            .expect("persistent format 1.3 scale root required"),
    )
    .unwrap();
    assert_persistent(&root);
    let source_dirty = source_dirty();
    let certify = bool_env("COGNIVIUM_FORMAT_1_3_SCALE_CERTIFY");
    let host_exclusive = bool_env("COGNIVIUM_FORMAT_1_3_SCALE_HOST_EXCLUSIVE");
    let cache_state = std::env::var("COGNIVIUM_FORMAT_1_3_SCALE_CACHE_STATE")
        .unwrap_or_else(|_| "uncontrolled".into());
    let cache_protocol = std::env::var("COGNIVIUM_FORMAT_1_3_SCALE_CACHE_PROTOCOL").ok();
    let topology_result = LeafBlockTopology::discover(&root);
    let block_before = topology_result
        .as_ref()
        .ok()
        .and_then(|topology| BlockStatSnapshot::capture(topology).ok());
    let workspace = tempfile::Builder::new()
        .prefix("format-1-3-scale-")
        .tempdir_in(&root)
        .unwrap();
    let build_part = workspace.path().join("build-evidence.json");
    let query_part = workspace.path().join("query-evidence.json");
    run_child("build", shape, workspace.path(), &build_part, None);
    run_child(
        "query",
        shape,
        workspace.path(),
        &query_part,
        Some(&build_part),
    );
    let build = read_json(&build_part);
    let query = read_json(&query_part);
    assert_eq!(build["receipt"]["source_records"], shape.documents as u64);
    assert_eq!(build["receipt"]["output_records"], shape.documents as u64);
    assert_eq!(build["receipt"]["final_file_count"], 6);
    if shape.production() {
        assert!(build["receipt"]["spill_runs"].as_u64().unwrap() >= 2);
        assert!(build["receipt"]["merge_passes"].as_u64().unwrap() >= 1);
    }
    assert_eq!(query["queries"], shape.queries as u64);

    let block_after = topology_result
        .as_ref()
        .ok()
        .and_then(|topology| BlockStatSnapshot::capture(topology).ok());
    let block_delta = block_after
        .as_ref()
        .zip(block_before.as_ref())
        .and_then(|(after, before)| after.checked_delta(before).ok());
    let mut rejections = match &topology_result {
        Ok(topology) => PhysicalHddRequirements {
            host_exclusive,
            cache_protocol: cache_protocol.as_deref(),
        }
        .rejections(topology),
        Err(error) => vec![format!("block topology unavailable: {error}")],
    };
    if source_dirty {
        rejections.push("physical certification requires a clean source tree".into());
    }
    if !shape.production() {
        rejections.push("physical certification requires the formal million-vector shape".into());
    }
    if !matches!(cache_state.as_str(), "cold" | "warm") {
        rejections.push("physical certification cache state must be cold or warm".into());
    }
    if !matches!(std::env::consts::ARCH, "x86_64" | "aarch64") {
        rejections.push("physical certification requires native x86-64 or ARM64".into());
    }
    match &block_delta {
        Some(delta)
            if delta.sectors_read().unwrap_or(0) > 0
                && delta.sectors_written().unwrap_or(0) > 0 => {}
        _ => rejections
            .push("physical certification requires non-zero leaf read/write sectors".into()),
    }
    let validation_tier = if certify && rejections.is_empty() {
        "physical-hdd-candidate"
    } else if certify {
        "physical-hdd-rejected"
    } else if shape.production() {
        "persistent-scale"
    } else {
        "smoke-only"
    };
    let (report, mut environment) = report_from_env("COGNIVIUM_FORMAT_1_3_SCALE_REPORT").unwrap();
    environment["benchmark_root"] = json!(root);
    environment["cache_state"] = json!(cache_state);
    environment["cache_protocol"] = json!(cache_protocol);
    environment["host_exclusive"] = json!(host_exclusive);
    environment["topology"] = match &topology_result {
        Ok(topology) => json!(topology),
        Err(error) => json!({"error":error.to_string()}),
    };
    write_report(
        report,
        &json!({
            "schema":"cognivium-format-1-3-scale-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "source_dirty":source_dirty,
            "excluded_user_worktree_paths":[".gitignore"],
            "environment":environment,
            "shape":{
                "documents":shape.documents,
                "dimension":shape.dimension,
                "partitions":shape.partitions,
                "training_vectors":shape.training_vectors,
                "training_iterations":shape.training_iterations,
                "nprobe":shape.nprobe,
                "queries":shape.queries,
                "runtime_bytes":shape.runtime_bytes,
                "rss_limit_bytes_per_child":shape.rss_limit_bytes,
            },
            "formal_shape":shape.production(),
            "validation_tier":validation_tier,
            "certification_requested":certify,
            "certification_rejections":rejections,
            "kernel_sector_bytes":KERNEL_SECTOR_BYTES,
            "leaf_block_delta":block_delta,
            "build":build,
            "open_and_query":query,
            "invariants":"generated O(1) source; frozen plan; real multi-run/merge; exactly six files; full range reopen; self-hit query oracle; stable digest; Runtime/query/capacity reservations released; per-child RSS gate",
            "limitations":[
                "one million-vector build closes capacity and RSS, not a build latency distribution",
                "cold/warm claims require an external cache protocol and separate reports",
                "physical certification requires an exclusive proven rotational device",
                "x86-64 and ARM64 require separate native reports",
                "synthetic self-hit correctness is not a domain Recall/NDCG gold set"
            ],
        }),
    )
    .unwrap();
    if certify {
        assert!(
            rejections.is_empty(),
            "physical HDD certification rejected: {rejections:?}"
        );
    }
}

fn build_child() {
    let shape = ScaleShape::from_env();
    let root = child_root();
    let evidence = child_evidence();
    let store_root = root.join("artifacts");
    let fixture = Fixture::new(shape);
    let profile_started = Instant::now();
    let mut source = GeneratedSource::profiled(shape, &fixture);
    let profile_ns = elapsed_ns(profile_started);
    let source_shape = source.shape();
    let plan_started = Instant::now();
    let plan = fixture
        .provider
        .external_build_plan_with_projection(
            &fixture.descriptor,
            &fixture.normalized,
            source_shape,
            source.projection(),
        )
        .unwrap();
    let plan_ns = elapsed_ns(plan_started);
    let runtime = IndexMemoryRuntime::isolated(shape.runtime_bytes);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let store = LocalArtifactStore::open_with_governor(&store_root, governor.clone()).unwrap();
    let process_before = process_snapshot();
    let sched_before = current_thread_schedstat().ok();
    let started = Instant::now();
    let published = runtime
        .build_external_and_publish(
            &fixture.provider,
            fixture.descriptor.clone(),
            &fixture.normalized,
            &store,
            fixture.seed(source_shape),
            &mut source,
        )
        .unwrap();
    let build_ns = elapsed_ns(started);
    let sched_after = current_thread_schedstat().ok();
    let process_after = process_snapshot();
    assert_eq!(
        published.output.receipt.source_records,
        shape.documents as u64
    );
    assert_eq!(
        published.output.receipt.output_records,
        shape.documents as u64
    );
    assert_eq!(published.manifest.body.files.len(), 6);
    assert_eq!(published.workspace.final_write_calls, 6);
    if shape.production() {
        assert!(published.output.receipt.spill_runs >= 2);
        assert!(published.output.receipt.merge_passes >= 1);
    }
    assert_eq!(runtime.snapshot().memory.used, 0);
    let device = governor.snapshot().unwrap();
    assert_eq!(device.capacity.reserved_bytes, 0);
    assert_staging_empty(&store_root);
    assert_rss(shape, process_before, process_after);
    write_json_new(
        &evidence,
        &json!({
            "manifest_digest":published.manifest.manifest_digest,
            "manifest_total_bytes":published.manifest.body.total_bytes,
            "files":published.manifest.body.files,
            "plan":plan,
            "profile_ns":profile_ns,
            "plan_ns":plan_ns,
            "projection":source.projection(),
            "build_ns":build_ns,
            "receipt":published.output.receipt,
            "workspace":published.workspace,
            "runtime":runtime.snapshot(),
            "device":device,
            "process":{"before":process_before,"after":process_after,"rss_growth_bytes":rss_growth(process_before, process_after)},
            "thread_schedstat":sched_before.zip(sched_after).and_then(|(before, after)| thread_schedstat_delta(before, after).ok()),
        }),
    );
}

fn query_child() {
    let shape = ScaleShape::from_env();
    let root = child_root();
    let evidence = child_evidence();
    let build = read_json(&PathBuf::from(
        std::env::var_os("COGNIVIUM_FORMAT_1_3_SCALE_BUILD_EVIDENCE")
            .expect("build evidence path required"),
    ));
    let manifest_digest: Digest = serde_json::from_value(build["manifest_digest"].clone()).unwrap();
    let fixture = Fixture::new(shape);
    let store = LocalArtifactStore::open(root.join("artifacts")).unwrap();
    let runtime = IndexMemoryRuntime::isolated(shape.runtime_bytes);
    let process_before = process_snapshot();
    let sched_before = current_thread_schedstat().ok();
    let opened = store
        .open_range(
            &ArtifactKey {
                index_id: fixture.descriptor.id.clone(),
                generation: fixture.descriptor.generation,
            },
            &manifest_digest,
        )
        .unwrap();
    let sources = opened.clone();
    let open_started = Instant::now();
    let index = runtime
        .open_range(
            &fixture.provider,
            fixture.descriptor.clone(),
            &fixture.normalized,
            opened,
        )
        .unwrap();
    index.verify().unwrap();
    let open_ns = elapsed_ns(open_started);
    let before_queries = source_usage(&sources);
    let mut query_samples = Vec::with_capacity(shape.queries);
    let mut result_hasher = blake3::Hasher::new();
    for query_ordinal in 0..shape.queries {
        let ordinal = query_ordinal.saturating_mul(104_729) % shape.documents;
        let expected = ResourceId::parse(format!("scale-vector-{ordinal:016}")).unwrap();
        let candidate_budget = shape
            .documents
            .checked_mul(3)
            .and_then(|value| value.checked_add(shape.partitions))
            .and_then(|value| value.checked_add(QUERY_LIMIT))
            .expect("scale query candidate budget must fit usize");
        let mut budget = ResourceBudget::new(
            candidate_budget,
            build["manifest_total_bytes"]
                .as_u64()
                .unwrap()
                .saturating_mul(4),
            Deadline::after(Duration::from_secs(600)),
        );
        let started = Instant::now();
        let result = index
            .search(
                &IndexQuery::VectorKnn {
                    tenant: TenantId::parse("tenant-scale").unwrap(),
                    vector: vector_values(ordinal, shape.dimension),
                    limit: QUERY_LIMIT,
                    snapshot: CommitSeq(shape.documents as u64),
                },
                &mut budget,
            )
            .unwrap();
        query_samples.push(elapsed_ns(started));
        assert_eq!(
            result.scores.first().map(|score| &score.id),
            Some(&expected)
        );
        result_hasher.update(&serde_json::to_vec(&result).unwrap());
    }
    let query_usage = usage_delta(before_queries, source_usage(&sources));
    let sched_after = current_thread_schedstat().ok();
    drop(index);
    drop(sources);
    let process_after = process_snapshot();
    assert_eq!(runtime.snapshot().memory.used, 0);
    assert_eq!(fixture.resources.query_memory.snapshot().memory.used, 0);
    assert_eq!(query_usage.read_errors, 0);
    assert_rss(shape, process_before, process_after);
    write_json_new(
        &evidence,
        &json!({
            "queries":shape.queries,
            "open_ns":open_ns,
            "query_latency":distribution(&query_samples),
            "query_source":query_usage,
            "provider_metrics":fixture.resources.metrics.snapshot(),
            "result_digest":result_hasher.finalize().to_hex().to_string(),
            "runtime":runtime.snapshot(),
            "query_memory":fixture.resources.query_memory.snapshot(),
            "process":{"before":process_before,"after":process_after,"rss_growth_bytes":rss_growth(process_before, process_after)},
            "thread_schedstat":sched_before.zip(sched_after).and_then(|(before, after)| thread_schedstat_delta(before, after).ok()),
        }),
    );
}

fn run_child(
    mode: &str,
    shape: ScaleShape,
    root: &Path,
    evidence: &Path,
    build_evidence: Option<&Path>,
) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .arg(TEST_NAME)
        .arg("--ignored")
        .arg("--exact")
        .arg("--nocapture")
        .env("COGNIVIUM_FORMAT_1_3_SCALE_CHILD", mode)
        .env("COGNIVIUM_FORMAT_1_3_SCALE_CHILD_ROOT", root)
        .env("COGNIVIUM_FORMAT_1_3_SCALE_CHILD_EVIDENCE", evidence);
    shape.child_env(&mut command);
    if let Some(path) = build_evidence {
        command.env("COGNIVIUM_FORMAT_1_3_SCALE_BUILD_EVIDENCE", path);
    }
    let status = command.status().unwrap();
    assert!(status.success(), "format 1.3 scale {mode} child failed");
    assert!(
        evidence.is_file(),
        "format 1.3 scale child omitted evidence"
    );
}

fn config(shape: ScaleShape) -> PagedVectorConfig {
    PagedVectorConfig {
        dimension: shape.dimension as u32,
        metric: VectorMetric::Cosine,
        curvature: 1.0,
        normalization: VectorNormalization::None,
        data_page_bytes: DATA_PAGE_BYTES,
        directory_leaf_bytes: DIRECTORY_NODE_BYTES,
        compression: PagedVectorCompression::AdaptiveLz4Fast,
        max_page_expansion_ratio: 128,
        max_documents: shape.documents as u64,
        max_tenants: 1,
        max_pages: shape.documents as u64,
        max_overlay_documents: 100_000,
        max_query_k: 1_000,
        max_rerank_candidates: 100_000,
        candidate_quantization: Some(PagedVectorCandidateQuantization {
            build_seed: 17,
            rerank_factor: RERANK_FACTOR,
            exact_scan_threshold: 1,
            rerank_max_gap_bytes: 32 * 1024,
            maximum_model_file_bytes: 64 * 1024 * 1024,
            maximum_model_resident_bytes: 512 * 1024 * 1024,
            ..PagedVectorCandidateQuantization::default()
        }),
        partitioning: Some(PagedVectorPartitioning {
            build_seed: 19,
            partition_count: shape.partitions as u32,
            max_training_vectors: shape.training_vectors as u64,
            training_iterations: shape.training_iterations as u16,
            nprobe: shape.nprobe as u32,
            max_partitions_per_tenant: shape.partitions as u32,
            point_route_node_bytes: DIRECTORY_NODE_BYTES,
            partition_directory_node_bytes: DIRECTORY_NODE_BYTES,
            maximum_model_file_bytes: 64 * 1024 * 1024,
            maximum_model_resident_bytes: 512 * 1024 * 1024,
            ..PagedVectorPartitioning::default()
        }),
    }
}

fn delta(ordinal: usize, dimension: usize) -> IndexDelta {
    IndexDelta {
        commit_seq: CommitSeq(ordinal as u64 + 1),
        tenant: TenantId::parse("tenant-scale").unwrap(),
        resource_id: ResourceId::parse(format!("scale-vector-{ordinal:016}")).unwrap(),
        operation: DeltaOperation::Upsert,
        fields: BTreeMap::new(),
        ordered_fields: BTreeMap::new(),
        text: None,
        vector: Some(vector_values(ordinal, dimension)),
        prior_vector_presence: Some(false),
        links: Vec::new(),
        graph: None,
    }
}

fn vector_values(ordinal: usize, dimension: usize) -> Vec<f32> {
    let mut state = (ordinal as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    (0..dimension)
        .map(|column| {
            state = state
                .wrapping_add(column as u64 ^ 0x517c_c1b7_2722_0a95)
                .rotate_left(17)
                .wrapping_mul(0xbf58_476d_1ce4_e5b9);
            state ^= state >> 29;
            let mantissa = state as u32 & 0x007f_ffff;
            f32::from_bits(0x3f00_0000 | mantissa)
        })
        .collect()
}

fn source_usage(snapshot: &cognivium_index_api::ArtifactRangeSnapshot) -> ArtifactSourceUsage {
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
    let status = fs::read_to_string("/proc/self/status").unwrap_or_default();
    ProcessSnapshot {
        minor_faults: field(7),
        major_faults: field(9),
        user_ticks: field(11),
        system_ticks: field(12),
        vm_rss_kib: status_kib(&status, "VmRSS:"),
        vm_hwm_kib: status_kib(&status, "VmHWM:"),
        io: process_io_counters().map(serializable_io),
    }
}

fn serializable_io(value: ProcessIoCounters) -> SerializableIoCounters {
    SerializableIoCounters {
        storage_bytes: value.storage_bytes,
        read_write_calls: value.read_write_calls,
    }
}

fn status_kib(status: &str, name: &str) -> u64 {
    status
        .lines()
        .find_map(|line| {
            line.strip_prefix(name)?
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        })
        .unwrap_or(0)
}

fn rss_growth(before: ProcessSnapshot, after: ProcessSnapshot) -> u64 {
    after
        .vm_hwm_kib
        .saturating_sub(before.vm_hwm_kib)
        .saturating_mul(1024)
}

fn assert_rss(shape: ScaleShape, before: ProcessSnapshot, after: ProcessSnapshot) {
    let growth = rss_growth(before, after);
    assert!(
        growth <= shape.rss_limit_bytes,
        "process RSS growth exceeded gate: growth={growth} limit={}",
        shape.rss_limit_bytes
    );
}

fn child_root() -> PathBuf {
    PathBuf::from(
        std::env::var_os("COGNIVIUM_FORMAT_1_3_SCALE_CHILD_ROOT")
            .expect("scale child root required"),
    )
}

fn child_evidence() -> PathBuf {
    PathBuf::from(
        std::env::var_os("COGNIVIUM_FORMAT_1_3_SCALE_CHILD_EVIDENCE")
            .expect("scale child evidence path required"),
    )
}

fn write_json_new(path: &Path, value: &Value) {
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)
        .unwrap();
    serde_json::to_writer_pretty(&mut file, value).unwrap();
    file.write_all(b"\n").unwrap();
    file.sync_all().unwrap();
}

fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

fn run_current_is_user_change(line: &str) -> bool {
    !line.trim_end().ends_with(".gitignore")
}

fn source_dirty() -> bool {
    command("git", &["status", "--porcelain"])
        .unwrap()
        .lines()
        .any(run_current_is_user_change)
}

fn assert_staging_empty(store_root: &Path) {
    assert!(
        fs::read_dir(store_root.join("staging"))
            .unwrap()
            .all(|entry| entry.unwrap().file_name() == ".layout-v1")
    );
}

fn assert_persistent(root: &Path) {
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(!matches!(filesystem.as_str(), "tmpfs" | "ramfs"));
}

fn positive_env(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .map(|value| value.parse::<usize>().expect("scale value must be usize"))
        .unwrap_or(default)
        .max(1)
}

fn positive_u64_env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .map(|value| value.parse::<u64>().expect("scale value must be u64"))
        .unwrap_or(default)
        .max(1)
}

fn bool_env(name: &str) -> bool {
    std::env::var(name)
        .ok()
        .is_some_and(|value| matches!(value.as_str(), "1" | "true" | "yes"))
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos())
        .unwrap_or(u64::MAX)
        .max(1)
}
