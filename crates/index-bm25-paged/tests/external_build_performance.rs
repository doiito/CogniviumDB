use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use cognivium_analyzer_unicode::UnicodeAnalyzer;
use cognivium_common::{Deadline, Digest, ResourceBudget};
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    AnalyzerLimits, AnalyzerRegistry, ArtifactKey, ArtifactManifestSeed, ArtifactRangeSnapshot,
    ArtifactSourceUsage, ArtifactStore, DeltaOperation, ExternalBuildSourceShape, FormatVersion,
    FullTextMode, IndexDelta, IndexDeltaSource, IndexDescriptor, IndexProvider, IndexQuery,
    IndexWatermark, descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_bm25_core::Bm25Config;
use cognivium_index_bm25_paged::{
    PagedFullTextCompression, PagedFullTextConfig, PagedFullTextIndexProvider,
    PagedFullTextResources,
};
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_testkit::benchmark::{command, process_io_counters, report_from_env, write_report};
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};
use serde_json::json;

const DEFAULT_DOCUMENTS: usize = 1_000_000;
const RUNTIME_BYTES: usize = 2 * 1024 * 1024 * 1024;
const QUERY_MEMORY_BYTES: usize = 256 * 1024 * 1024;
const RUN_MEMORY_BYTES: u64 = 32 * 1024 * 1024;
const QUERY_LIMIT: usize = 25;

#[derive(Debug)]
struct GeneratedSource {
    shape: ExternalBuildSourceShape,
    documents: usize,
    next: usize,
}

impl GeneratedSource {
    fn new(documents: usize) -> Self {
        let mut maximum_input_bytes = 0_u64;
        let mut maximum_record_bytes = 0_u64;
        let mut maximum_text_bytes = 0_u64;
        for ordinal in 0..documents {
            let delta = delta(ordinal);
            let record_bytes = index_delta_memory_bytes(&delta).unwrap();
            maximum_input_bytes = maximum_input_bytes.checked_add(record_bytes).unwrap();
            maximum_record_bytes = maximum_record_bytes.max(record_bytes);
            maximum_text_bytes = maximum_text_bytes.max(delta.text.unwrap().len() as u64);
        }
        Self {
            shape: ExternalBuildSourceShape {
                snapshot: CommitSeq(documents as u64),
                maximum_records: documents as u64,
                maximum_input_bytes,
                maximum_record_bytes,
                maximum_text_bytes,
            },
            documents,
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
        let value = delta(self.next);
        self.next += 1;
        Ok(Some(value))
    }
}

#[test]
#[ignore = "requires COGNIVIUM_PAGED_FULLTEXT_SCALE_ROOT and a new persistent report"]
fn persistent_million_document_external_build() {
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_PAGED_FULLTEXT_SCALE_ROOT")
            .expect("persistent paged full-text benchmark root required"),
    )
    .unwrap();
    assert_persistent(&root);
    let documents = positive_env(
        "COGNIVIUM_PAGED_FULLTEXT_SCALE_DOCUMENTS",
        DEFAULT_DOCUMENTS,
    );
    let source_status = command("git", &["status", "--porcelain"]).unwrap();
    let source_dirty = source_status
        .lines()
        .any(|line| !line.trim_end().ends_with(".gitignore"));
    let (report, mut environment) =
        report_from_env("COGNIVIUM_PAGED_FULLTEXT_SCALE_REPORT").unwrap();
    environment["benchmark_root"] = json!(root);
    environment["filesystem"] =
        json!(command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap());
    environment["crc32"] = json!(cognivium_common::checksum::process_kernel().info());
    environment["cache_state"] = json!(
        "fresh namespace and handles; no privileged host cache eviction; cache temperature uncontrolled"
    );

    let workspace = tempfile::Builder::new()
        .prefix("paged-fulltext-scale-")
        .tempdir_in(&root)
        .unwrap();
    let provider = provider();
    let normalized = provider
        .normalize_config(&serde_json::to_vec(&config(documents)).unwrap())
        .unwrap();
    let descriptor = descriptor(&provider, &normalized);
    let mut source = GeneratedSource::new(documents);
    if documents >= DEFAULT_DOCUMENTS {
        assert!(source.shape.maximum_input_bytes > RUN_MEMORY_BYTES);
    }
    let build_plan = provider
        .external_build_plan(&descriptor, &normalized, source.shape())
        .unwrap();
    let runtime = IndexMemoryRuntime::isolated(RUNTIME_BYTES);
    let device_io = DeviceIoGovernor::new(Default::default()).unwrap();
    let store = LocalArtifactStore::open_with_governor(
        workspace.path().join("artifacts"),
        device_io.clone(),
    )
    .unwrap();
    let io_before = process_io_counters();
    let process_before = process_snapshot();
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
    let process_after = process_snapshot();
    let io_after = process_io_counters();
    let receipt = &published.output.receipt;
    assert_eq!(receipt.source_records, documents as u64);
    assert_eq!(receipt.output_records, documents as u64);
    assert!(receipt.spill_runs > u32::from(documents >= DEFAULT_DOCUMENTS));
    assert!(receipt.merge_passes > 0);
    assert_eq!(receipt.final_file_count, 3);
    assert_eq!(published.workspace.scratch_read_errors, 0);
    assert_eq!(
        published.workspace.scratch_remove_calls,
        published.workspace.scratch_write_calls
    );
    assert_eq!(published.workspace.final_write_calls, 3);
    assert!(published.workspace.workspace_peak_bytes <= build_plan.maximum_workspace_bytes);
    assert_no_staging(workspace.path());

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
    let mut query_samples = BTreeMap::new();
    let mut result_digests = BTreeMap::new();
    for (name, terms, mode) in [
        ("any", vec!["selective"], FullTextMode::Any),
        ("all", vec!["selective", "alpha"], FullTextMode::All),
        ("phrase", vec!["alpha", "beta"], FullTextMode::Phrase),
        ("missing", vec!["does-not-exist"], FullTextMode::Any),
    ] {
        let query = IndexQuery::FullText {
            tenant: TenantId::parse("tenant-benchmark").unwrap(),
            terms: terms.into_iter().map(str::to_owned).collect(),
            mode,
            limit: QUERY_LIMIT,
            snapshot: CommitSeq(documents as u64),
        };
        let mut budget = ResourceBudget::new(
            documents.saturating_mul(4),
            published.manifest.body.total_bytes.saturating_mul(2),
            Deadline::after(Duration::from_secs(120)),
        );
        let started = Instant::now();
        let result = index.search(&query, &mut budget).unwrap();
        query_samples.insert(name, elapsed_ns(started));
        if name == "missing" {
            assert!(result.ids.is_empty());
        } else {
            assert_eq!(result.ids.len(), documents.div_ceil(1_000).min(QUERY_LIMIT));
            assert!(result.ids.iter().all(|id| {
                id.as_str()
                    .strip_prefix("document-")
                    .and_then(|value| value.parse::<usize>().ok())
                    .is_some_and(|ordinal| ordinal % 1_000 == 0)
            }));
        }
        result_digests.insert(name, Digest::blake3(&serde_json::to_vec(&result).unwrap()));
    }
    let query_usage = usage_delta(before_query, source_usage(&source_handles));
    assert!(query_usage.read_calls > 0);
    assert!(query_usage.read_bytes > 0);
    assert_eq!(query_usage.read_errors, 0);
    let provider_metrics = provider.metrics_snapshot();
    assert!(provider_metrics.directory_reads > 0);
    assert!(provider_metrics.data_reads > 0);
    assert!(provider_metrics.pages_verified > 0);
    assert_eq!(provider_metrics.checksum_failures, 0);
    drop(index);
    drop(source_handles);
    let runtime_snapshot = runtime.snapshot();
    assert_eq!(runtime_snapshot.memory.used, 0);
    assert!(runtime_snapshot.memory.peak <= RUNTIME_BYTES);
    assert_eq!(provider.query_memory_snapshot().memory.used, 0);
    let device = device_io.snapshot().unwrap();
    assert_eq!(device.capacity.reserved_bytes, 0);
    let process = process_delta(process_before, process_after, io_before, io_after);

    write_report(
        report,
        &json!({
            "schema":"cognivium-paged-fulltext-scale-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "source_dirty":source_dirty,
            "excluded_user_worktree_paths":[".gitignore"],
            "environment":environment,
            "documents":documents,
            "validation_tier":if documents >= DEFAULT_DOCUMENTS { "scale-single-sample" } else { "smoke-only" },
            "timed_scope":"external Runtime plan/admission, Provider spill/merge/final and Store durable publication; shape pass excluded; verified range open and queries separate",
            "source_shape":source.shape(),
            "external_build_plan":build_plan,
            "build_and_publish_ns":build_ns,
            "verified_range_open_ns":open_ns,
            "query_ns":query_samples,
            "query_result_digests":result_digests,
            "artifact_bytes":published.manifest.body.total_bytes,
            "receipt":receipt,
            "workspace":published.workspace,
            "query_source_usage":query_usage,
            "provider_metrics":provider_metrics,
            "runtime_memory":runtime_snapshot.memory,
            "query_memory":provider.query_memory_snapshot(),
            "capacity":device.capacity,
            "process":process,
            "limitations":[
                "single scale sample is a capacity/resource gate, not a latency distribution",
                "persistent virtual ext4 is not a certified physical HDD",
                "no privileged cache eviction; physical read counters may remain zero",
                "single build concurrency; rebuild/query/backup interference is not covered",
                "native ARM64 requires a separate native run"
            ]
        }),
    )
    .unwrap();
}

fn provider() -> PagedFullTextIndexProvider {
    let analyzers = std::sync::Arc::new(AnalyzerRegistry::default());
    analyzers
        .register(std::sync::Arc::new(
            UnicodeAnalyzer::new(
                ProviderId::parse("builtin.analyzer.unicode").unwrap(),
                AnalyzerLimits {
                    max_input_bytes: 1024 * 1024,
                    max_tokens: 100_000,
                    max_term_bytes: 4_096,
                },
            )
            .unwrap(),
        ))
        .unwrap();
    PagedFullTextIndexProvider::new(
        ProviderId::parse("builtin.bm25.paged").unwrap(),
        analyzers,
        PagedFullTextResources::isolated(QUERY_MEMORY_BYTES),
    )
}

fn config(documents: usize) -> PagedFullTextConfig {
    PagedFullTextConfig {
        bm25: Bm25Config {
            max_documents: documents as u64,
            max_positions_per_document: 100_000,
            max_overlay_documents: 100_000,
            max_query_terms: 128,
            ..Bm25Config::default()
        },
        data_page_bytes: 256 * 1024,
        directory_leaf_bytes: 64 * 1024,
        max_document_metadata_bytes: 1024 * 1024,
        compression: PagedFullTextCompression::Raw,
        max_terms: 10_000_000,
        max_tenants: 1,
        max_pages: 10_000_000,
        max_query_io_bytes: 512 * 1024 * 1024,
        max_query_candidates: documents as u64,
        max_apply_io_bytes: 64 * 1024 * 1024,
        max_buffered_build_bytes: 256 * 1024 * 1024,
        ..PagedFullTextConfig::default()
    }
}

fn descriptor(provider: &PagedFullTextIndexProvider, normalized: &[u8]) -> IndexDescriptor {
    IndexDescriptor {
        id: IndexId::parse("paged-fulltext-scale").unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Claim,
        capabilities: provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: provider.validate(normalized).unwrap(),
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

fn delta(ordinal: usize) -> IndexDelta {
    let mut text = String::from("common durable knowledge database ");
    if ordinal % 1_000 == 0 {
        text.push_str("selective alpha beta ");
    }
    if ordinal % 777 == 0 {
        text.push_str("知识 证据 ");
    }
    text.push_str(match ordinal % 4 {
        0 => "shard-zero",
        1 => "shard-one",
        2 => "shard-two",
        _ => "shard-three",
    });
    IndexDelta {
        commit_seq: CommitSeq(ordinal as u64 + 1),
        tenant: TenantId::parse("tenant-benchmark").unwrap(),
        resource_id: ResourceId::parse(format!("document-{ordinal:012}")).unwrap(),
        operation: DeltaOperation::Upsert,
        fields: BTreeMap::new(),
        ordered_fields: BTreeMap::new(),
        text: Some(text),
        vector: None,
        prior_vector_presence: None,
        links: Vec::new(),
        graph: None,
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
            }
        })
}

fn usage_delta(before: ArtifactSourceUsage, after: ArtifactSourceUsage) -> ArtifactSourceUsage {
    ArtifactSourceUsage {
        read_calls: after.read_calls.saturating_sub(before.read_calls),
        read_bytes: after.read_bytes.saturating_sub(before.read_bytes),
        read_errors: after.read_errors.saturating_sub(before.read_errors),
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

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos())
        .unwrap_or(u64::MAX)
        .max(1)
}

#[derive(Debug, Clone, Copy, Default, serde::Serialize)]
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

fn process_delta(
    before: ProcessSnapshot,
    after: ProcessSnapshot,
    io_before: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
    io_after: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
) -> serde_json::Value {
    let io = io_before.zip(io_after);
    json!({
        "minor_faults":after.minor_faults.saturating_sub(before.minor_faults),
        "major_faults":after.major_faults.saturating_sub(before.major_faults),
        "user_ticks":after.user_ticks.saturating_sub(before.user_ticks),
        "system_ticks":after.system_ticks.saturating_sub(before.system_ticks),
        "high_water_kib":after.high_water_kib,
        "storage_read_bytes":io.map(|(before, after)| after.storage_bytes[0].saturating_sub(before.storage_bytes[0])),
        "storage_write_bytes":io.map(|(before, after)| after.storage_bytes[1].saturating_sub(before.storage_bytes[1])),
        "read_calls":io.map(|(before, after)| after.read_write_calls[0].saturating_sub(before.read_write_calls[0])),
        "write_calls":io.map(|(before, after)| after.read_write_calls[1].saturating_sub(before.read_write_calls[1])),
    })
}
