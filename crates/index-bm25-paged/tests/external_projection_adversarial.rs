use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use cognivium_analyzer_unicode::UnicodeAnalyzer;
use cognivium_common::{Deadline, Digest, ResourceBudget};
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    AnalyzerLimits, AnalyzerRegistry, ArtifactKey, ArtifactManifestSeed, ArtifactStore,
    DeltaOperation, ExternalBuildPlan, ExternalBuildProjection, ExternalBuildSourceShape,
    FormatVersion, FullTextMode, IndexDelta, IndexDeltaSource, IndexDescriptor, IndexProvider,
    IndexQuery, IndexWatermark, MutableIndex, descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_bm25_core::Bm25Config;
use cognivium_index_bm25_paged::{
    PagedFullTextCompression, PagedFullTextConfig, PagedFullTextIndexProvider,
    PagedFullTextResources,
};
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_testkit::benchmark::{command, report_from_env, write_report};
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};
use serde_json::{Value, json};

const DEFAULT_DOCUMENTS: usize = 20_000;
const DEFAULT_CONCURRENT_DOCUMENTS: usize = 10_000;
const RUNTIME_BYTES: usize = 2 * 1024 * 1024 * 1024;
const QUERY_MEMORY_BYTES: usize = 2 * 1024 * 1024 * 1024;
const MANIFEST_ENVELOPE_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Debug, Clone, Copy)]
enum Workload {
    HotPositions,
    UniqueTerms,
    MultilingualLong,
    DeleteNoop,
}

impl Workload {
    fn name(self) -> &'static str {
        match self {
            Self::HotPositions => "hot_positions",
            Self::UniqueTerms => "unique_terms",
            Self::MultilingualLong => "multilingual_long",
            Self::DeleteNoop => "delete_noop",
        }
    }
}

#[derive(Debug)]
struct GeneratedSource {
    shape: ExternalBuildSourceShape,
    projection: ExternalBuildProjection,
    documents: usize,
    next: usize,
    workload: Workload,
}

impl GeneratedSource {
    fn new(
        documents: usize,
        workload: Workload,
        provider: &PagedFullTextIndexProvider,
        descriptor: &IndexDescriptor,
        normalized: &[u8],
    ) -> Self {
        let mut profiler = provider
            .create_external_profiler(descriptor, normalized)
            .unwrap()
            .unwrap();
        let mut maximum_input_bytes = 0_u64;
        let mut maximum_record_bytes = 0_u64;
        let mut maximum_text_bytes = 0_u64;
        for ordinal in 0..documents {
            let delta = delta(ordinal, workload);
            profiler.observe(&delta).unwrap();
            let bytes = index_delta_memory_bytes(&delta).unwrap();
            maximum_input_bytes = maximum_input_bytes.checked_add(bytes).unwrap();
            maximum_record_bytes = maximum_record_bytes.max(bytes);
            maximum_text_bytes = maximum_text_bytes.max(
                delta
                    .text
                    .as_ref()
                    .map_or(0, |text| u64::try_from(text.len()).unwrap()),
            );
        }
        let shape = ExternalBuildSourceShape {
            snapshot: CommitSeq(documents as u64),
            maximum_records: documents as u64,
            maximum_input_bytes,
            maximum_record_bytes,
            maximum_text_bytes,
        }
        .validate()
        .unwrap();
        Self {
            projection: profiler.finish(shape).unwrap(),
            shape,
            documents,
            next: 0,
            workload,
        }
    }
}

impl IndexDeltaSource for GeneratedSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn projection(&self) -> Option<&ExternalBuildProjection> {
        Some(&self.projection)
    }

    fn next(&mut self) -> cognivium_common::Result<Option<IndexDelta>> {
        if self.next == self.documents {
            return Ok(None);
        }
        let value = delta(self.next, self.workload);
        self.next += 1;
        Ok(Some(value))
    }
}

#[test]
#[ignore = "requires COGNIVIUM_PAGED_FULLTEXT_PROJECTION_ROOT and a new persistent report"]
fn persistent_projection_adversarial_and_concurrent_capacity_gate() {
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_PAGED_FULLTEXT_PROJECTION_ROOT")
            .expect("persistent projection gate root required"),
    )
    .unwrap();
    assert_persistent(&root);
    let documents = positive_env(
        "COGNIVIUM_PAGED_FULLTEXT_PROJECTION_DOCUMENTS",
        DEFAULT_DOCUMENTS,
    );
    let concurrent_documents = positive_env(
        "COGNIVIUM_PAGED_FULLTEXT_PROJECTION_CONCURRENT_DOCUMENTS",
        DEFAULT_CONCURRENT_DOCUMENTS,
    );
    let source_status = command("git", &["status", "--porcelain"]).unwrap();
    let source_dirty = source_status
        .lines()
        .any(|line| !line.trim_end().ends_with(".gitignore"));
    let (report, mut environment) =
        report_from_env("COGNIVIUM_PAGED_FULLTEXT_PROJECTION_REPORT").unwrap();
    environment["benchmark_root"] = json!(root);
    environment["filesystem"] =
        json!(command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap());
    environment["crc32"] = json!(cognivium_common::checksum::process_kernel().info());

    let cases = [
        Workload::HotPositions,
        Workload::UniqueTerms,
        Workload::MultilingualLong,
        Workload::DeleteNoop,
    ]
    .into_iter()
    .enumerate()
    .map(|(ordinal, workload)| run_case(&root, documents, workload, ordinal as u64 + 1))
    .collect::<Vec<_>>();
    let concurrency = run_concurrent(&root, concurrent_documents);
    let production_shape =
        documents >= DEFAULT_DOCUMENTS && concurrent_documents >= DEFAULT_CONCURRENT_DOCUMENTS;
    write_report(
        report,
        &json!({
            "schema":"cognivium-paged-fulltext-projection-adversarial-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "source_dirty":source_dirty,
            "excluded_user_worktree_paths":[".gitignore"],
            "environment":environment,
            "documents_per_adversarial_case":documents,
            "documents_per_concurrent_side":concurrent_documents,
            "validation_tier":if production_shape { "persistent-capacity" } else { "smoke-only" },
            "timed_scope":"shape/projection pass excluded; build includes Runtime admission, Provider spill/merge/final and Store durable publication; open/query separate",
            "cases":cases,
            "concurrency":concurrency,
            "limitations":[
                "single sample per deterministic shape proves bounds, not a latency distribution",
                "persistent virtual ext4 is not a certified physical HDD",
                "no privileged cache eviction; physical read completion is not measured",
                "native ARM64 requires a separate native run"
            ]
        }),
    )
    .unwrap();
}

fn run_case(root: &Path, documents: usize, workload: Workload, generation: u64) -> Value {
    let workspace = tempfile::Builder::new()
        .prefix("paged-fulltext-projection-")
        .tempdir_in(root)
        .unwrap();
    let (provider, normalized, descriptor) = provider(documents, generation);
    let mut source = GeneratedSource::new(documents, workload, &provider, &descriptor, &normalized);
    let legacy_input_estimate = provider
        .external_build_plan(&descriptor, &normalized, source.shape())
        .unwrap();
    let plan = provider
        .external_build_plan_with_projection(
            &descriptor,
            &normalized,
            source.shape(),
            source.projection(),
        )
        .unwrap();
    let runtime = IndexMemoryRuntime::isolated(RUNTIME_BYTES);
    let device = DeviceIoGovernor::new(Default::default()).unwrap();
    let store =
        LocalArtifactStore::open_with_governor(workspace.path().join("artifacts"), device.clone())
            .unwrap();
    let started = Instant::now();
    let published = runtime
        .build_external_and_publish(
            &provider,
            descriptor.clone(),
            &normalized,
            &store,
            seed(&descriptor, source.shape()),
            &mut source,
        )
        .unwrap();
    let build_ns = elapsed_ns(started);
    assert!(published.workspace.workspace_peak_bytes <= plan.maximum_workspace_bytes);
    assert_eq!(
        published.workspace.scratch_write_calls,
        published.workspace.scratch_remove_calls
    );
    let started = Instant::now();
    let artifact = store
        .open_range(
            &published.manifest.body.seed.key,
            &published.manifest.manifest_digest,
        )
        .unwrap();
    let index = runtime
        .open_range(&provider, descriptor, &normalized, artifact)
        .unwrap();
    index.verify().unwrap();
    let open_ns = elapsed_ns(started);
    let (query_ns, query_digest, result_count) = query_case(index.as_ref(), workload, documents);
    drop(index);
    let runtime_snapshot = runtime.snapshot();
    let query_memory = provider.query_memory_snapshot();
    let device_snapshot = device.snapshot().unwrap();
    assert_eq!(runtime_snapshot.memory.used, 0);
    assert_eq!(query_memory.memory.used, 0);
    assert!(query_memory.admissions > 0);
    assert_eq!(query_memory.rejections, 0);
    assert_eq!(device_snapshot.capacity.reserved_bytes, 0);
    assert_eq!(
        published.output.receipt.output_records,
        expected_documents(workload, documents)
    );
    json!({
        "workload":workload.name(),
        "source_shape":source.shape(),
        "projection":source.projection(),
        "legacy_input_estimate_plan":legacy_input_estimate,
        "plan":plan,
        "profile_to_legacy_workspace_ratio":plan.maximum_workspace_bytes as f64
            / legacy_input_estimate.maximum_workspace_bytes as f64,
        "plan_to_actual_ratio":plan.maximum_workspace_bytes as f64
            / published.workspace.workspace_peak_bytes as f64,
        "build_ns":build_ns,
        "open_ns":open_ns,
        "query_ns":query_ns,
        "query_digest":query_digest,
        "query_result_count":result_count,
        "artifact_bytes":published.manifest.body.total_bytes,
        "receipt":published.output.receipt,
        "workspace":published.workspace,
        "runtime_memory":runtime_snapshot.memory,
        "query_memory":query_memory,
        "capacity":device_snapshot.capacity,
        "provider_metrics":provider.metrics_snapshot(),
    })
}

fn run_concurrent(root: &Path, documents: usize) -> Value {
    let device = DeviceIoGovernor::new(Default::default()).unwrap();
    let (events_tx, events_rx) = mpsc::channel();
    let (release_one_tx, release_one_rx) = mpsc::channel();
    let (release_two_tx, release_two_rx) = mpsc::channel();
    let first = spawn_concurrent_worker(
        root.to_path_buf(),
        documents,
        101,
        device.clone(),
        events_tx.clone(),
        release_one_rx,
    );
    let second = spawn_concurrent_worker(
        root.to_path_buf(),
        documents,
        102,
        device.clone(),
        events_tx,
        release_two_rx,
    );
    let mut ready = 0;
    while ready < 2 {
        match events_rx.recv_timeout(Duration::from_secs(120)).unwrap() {
            ConcurrentEvent::Ready => ready += 1,
            ConcurrentEvent::Finished(result) => {
                let _ = release_one_tx.send(());
                let _ = release_two_tx.send(());
                panic!("concurrent worker completed before both permits overlapped: {result:?}");
            }
        }
    }
    release_one_tx.send(()).unwrap();
    release_two_tx.send(()).unwrap();
    let mut results = Vec::new();
    while results.len() < 2 {
        match events_rx.recv_timeout(Duration::from_secs(120)).unwrap() {
            ConcurrentEvent::Ready => panic!("worker signalled capacity readiness twice"),
            ConcurrentEvent::Finished(result) => results.push((*result).unwrap()),
        }
    }
    first.join().unwrap();
    second.join().unwrap();
    let snapshot = device.snapshot().unwrap();
    let required = results.iter().try_fold(0_u64, |total, result| {
        total.checked_add(
            result
                .plan
                .maximum_workspace_bytes
                .checked_add(MANIFEST_ENVELOPE_BYTES)?,
        )
    });
    let required = required.expect("concurrent capacity requirement overflow");
    assert!(snapshot.capacity.peak_reserved_bytes >= required);
    assert_eq!(snapshot.capacity.reserved_bytes, 0);
    assert_eq!(snapshot.capacity.admissions, 2);
    assert_eq!(snapshot.capacity.rejections, 0);
    json!({
        "plans":results.iter().map(|result| result.plan).collect::<Vec<_>>(),
        "artifacts":results.iter().map(|result| result.artifact_bytes).collect::<Vec<_>>(),
        "receipts":results.iter().map(|result| &result.receipt).collect::<Vec<_>>(),
        "workspaces":results.iter().map(|result| result.workspace).collect::<Vec<_>>(),
        "required_overlap_bytes":required,
        "capacity":snapshot.capacity,
    })
}

#[derive(Debug)]
enum ConcurrentEvent {
    Ready,
    Finished(Box<Result<ConcurrentResult, String>>),
}

#[derive(Debug)]
struct ConcurrentResult {
    plan: ExternalBuildPlan,
    artifact_bytes: u64,
    receipt: cognivium_index_api::ExternalBuildReceipt,
    workspace: cognivium_index_api::ExternalWorkspaceUsage,
}

fn spawn_concurrent_worker(
    root: PathBuf,
    documents: usize,
    generation: u64,
    device: DeviceIoGovernor,
    events: mpsc::Sender<ConcurrentEvent>,
    release: mpsc::Receiver<()>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let result = concurrent_worker(
            &root,
            documents,
            generation,
            device,
            events.clone(),
            release,
        );
        events
            .send(ConcurrentEvent::Finished(Box::new(
                result.map_err(|error| error.to_string()),
            )))
            .unwrap();
    })
}

fn concurrent_worker(
    root: &Path,
    documents: usize,
    generation: u64,
    device: DeviceIoGovernor,
    events: mpsc::Sender<ConcurrentEvent>,
    release: mpsc::Receiver<()>,
) -> cognivium_common::Result<ConcurrentResult> {
    let workspace = tempfile::Builder::new()
        .prefix("paged-fulltext-concurrent-")
        .tempdir_in(root)
        .map_err(io_error)?;
    let (provider, normalized, descriptor) = provider(documents, generation);
    let source = GeneratedSource::new(
        documents,
        Workload::HotPositions,
        &provider,
        &descriptor,
        &normalized,
    );
    let plan = provider.external_build_plan_with_projection(
        &descriptor,
        &normalized,
        source.shape(),
        source.projection(),
    )?;
    let mut source = GatedSource {
        inner: source,
        ready: Some(events),
        release,
    };
    let store = LocalArtifactStore::open_with_governor(workspace.path().join("artifacts"), device)?;
    let runtime = IndexMemoryRuntime::isolated(RUNTIME_BYTES);
    let published = runtime.build_external_and_publish(
        &provider,
        descriptor.clone(),
        &normalized,
        &store,
        seed(&descriptor, source.shape()),
        &mut source,
    )?;
    let artifact = store.open_range(
        &published.manifest.body.seed.key,
        &published.manifest.manifest_digest,
    )?;
    let index = runtime.open_range(&provider, descriptor, &normalized, artifact)?;
    index.verify()?;
    drop(index);
    if runtime.snapshot().memory.used != 0 || provider.query_memory_snapshot().memory.used != 0 {
        return Err(cognivium_common::StableError::new(
            "PROJECTION_GATE_MEMORY",
            "concurrent worker leaked index memory",
        ));
    }
    Ok(ConcurrentResult {
        plan,
        artifact_bytes: published.manifest.body.total_bytes,
        receipt: published.output.receipt,
        workspace: published.workspace,
    })
}

struct GatedSource {
    inner: GeneratedSource,
    ready: Option<mpsc::Sender<ConcurrentEvent>>,
    release: mpsc::Receiver<()>,
}

impl std::fmt::Debug for GatedSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("GatedSource")
            .field("inner", &self.inner)
            .field("waiting", &self.ready.is_some())
            .finish()
    }
}

impl IndexDeltaSource for GatedSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.inner.shape()
    }

    fn projection(&self) -> Option<&ExternalBuildProjection> {
        self.inner.projection()
    }

    fn next(&mut self) -> cognivium_common::Result<Option<IndexDelta>> {
        if let Some(ready) = self.ready.take() {
            ready.send(ConcurrentEvent::Ready).map_err(|error| {
                cognivium_common::StableError::new("PROJECTION_GATE_CHANNEL", error.to_string())
            })?;
            self.release.recv().map_err(|error| {
                cognivium_common::StableError::new("PROJECTION_GATE_CHANNEL", error.to_string())
            })?;
        }
        self.inner.next()
    }
}

fn query_case(
    index: &dyn MutableIndex,
    workload: Workload,
    documents: usize,
) -> (u64, Digest, usize) {
    let (terms, mode, expected) = match workload {
        Workload::HotPositions => (vec!["hot"], FullTextMode::Any, documents.min(25)),
        Workload::UniqueTerms => (vec!["u00000000_000"], FullTextMode::Any, 1),
        Workload::MultilingualLong => (vec!["知识"], FullTextMode::Phrase, documents.min(25)),
        Workload::DeleteNoop => (vec!["missing"], FullTextMode::Any, 0),
    };
    let query = IndexQuery::FullText {
        tenant: TenantId::parse("tenant-adversarial").unwrap(),
        terms: terms.into_iter().map(str::to_owned).collect(),
        mode,
        limit: 25,
        snapshot: CommitSeq(documents as u64),
    };
    let mut budget = ResourceBudget::new(
        documents.saturating_mul(512).max(1),
        1024 * 1024 * 1024,
        Deadline::after(Duration::from_secs(120)),
    );
    let started = Instant::now();
    let result = index.search(&query, &mut budget).unwrap();
    let elapsed = elapsed_ns(started);
    assert_eq!(result.ids.len(), expected);
    (
        elapsed,
        Digest::blake3(&serde_json::to_vec(&result).unwrap()),
        expected,
    )
}

fn delta(ordinal: usize, workload: Workload) -> IndexDelta {
    let (operation, text) = match workload {
        Workload::HotPositions => {
            let mut text = String::with_capacity(2_048);
            for position in 0..128 {
                text.push_str("hot ");
                text.push_str(&format!("gap{position:03} "));
            }
            (DeltaOperation::Upsert, Some(text))
        }
        Workload::UniqueTerms => {
            let mut text = String::with_capacity(1_280);
            text.push_str("common ");
            for term in 0..64 {
                text.push_str(&format!("u{ordinal:08}_{term:03} "));
            }
            (DeltaOperation::Upsert, Some(text))
        }
        Workload::MultilingualLong => {
            let mut text = "知识数据库系统 证据链 Agent-Reasoning İSTANBUL_42 ".repeat(32);
            text.push_str(&format!("文档{ordinal:08}"));
            (DeltaOperation::Upsert, Some(text))
        }
        Workload::DeleteNoop if ordinal.is_multiple_of(2) => (DeltaOperation::Delete, None),
        Workload::DeleteNoop => (DeltaOperation::Noop, None),
    };
    IndexDelta {
        commit_seq: CommitSeq((ordinal + 1) as u64),
        tenant: TenantId::parse("tenant-adversarial").unwrap(),
        resource_id: ResourceId::parse(format!("document-{ordinal:08}")).unwrap(),
        operation,
        fields: BTreeMap::new(),
        ordered_fields: BTreeMap::new(),
        text,
        vector: None,
        prior_vector_presence: None,
        links: Vec::new(),
        graph: None,
    }
}

fn provider(
    documents: usize,
    generation: u64,
) -> (PagedFullTextIndexProvider, Vec<u8>, IndexDescriptor) {
    let analyzers = std::sync::Arc::new(AnalyzerRegistry::default());
    analyzers
        .register(std::sync::Arc::new(
            UnicodeAnalyzer::new(
                ProviderId::parse("builtin.analyzer.unicode").unwrap(),
                AnalyzerLimits {
                    max_input_bytes: 4 * 1024 * 1024,
                    max_tokens: 1_000_000,
                    max_term_bytes: 4_096,
                },
            )
            .unwrap(),
        ))
        .unwrap();
    let provider = PagedFullTextIndexProvider::new(
        ProviderId::parse("builtin.bm25.paged").unwrap(),
        analyzers,
        PagedFullTextResources::isolated(QUERY_MEMORY_BYTES),
    );
    let config = PagedFullTextConfig {
        bm25: Bm25Config {
            max_documents: documents as u64,
            max_positions_per_document: 1_000_000,
            max_overlay_documents: 100_000,
            max_query_terms: 128,
            ..Bm25Config::default()
        },
        compression: PagedFullTextCompression::Raw,
        max_terms: 10_000_000,
        max_tenants: 1,
        max_pages: 20_000_000,
        max_query_io_bytes: 1024 * 1024 * 1024,
        max_query_candidates: documents.saturating_mul(512) as u64,
        ..PagedFullTextConfig::default()
    };
    let normalized = provider
        .normalize_config(&serde_json::to_vec(&config).unwrap())
        .unwrap();
    let descriptor = IndexDescriptor {
        id: IndexId::parse("projection-adversarial").unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Claim,
        capabilities: provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(generation),
        config_digest: Digest::blake3(&normalized),
    };
    (provider, normalized, descriptor)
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

fn expected_documents(workload: Workload, documents: usize) -> u64 {
    if matches!(workload, Workload::DeleteNoop) {
        0
    } else {
        documents as u64
    }
}

fn positive_env(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .map(|value| value.parse::<usize>().unwrap())
        .unwrap_or(default)
        .max(1)
}

fn assert_persistent(path: &Path) {
    let canonical = fs::canonicalize(path).unwrap();
    assert!(!canonical.starts_with("/tmp"));
    assert!(!canonical.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", canonical.to_str().unwrap()]).unwrap();
    assert!(!matches!(filesystem.trim(), "tmpfs" | "ramfs"));
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn io_error(error: std::io::Error) -> cognivium_common::StableError {
    cognivium_common::StableError::new("PROJECTION_GATE_IO", error.to_string())
}
