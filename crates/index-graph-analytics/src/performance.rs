use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use cognivium_common::{Deadline, Digest, ResourceBudget};
use cognivium_graph_analytics_api::GraphAnalyticsQuery;
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactStore, DeltaOperation, FormatVersion,
    GraphEdgeDelta, IndexDelta, IndexDescriptor, IndexProvider, descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_runtime::{GovernedBuildOutput, IndexMemoryRuntime};
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};
use serde_json::{Value, json};

use super::GraphAnalyticsIndexProvider;

const SAMPLES: usize = 30;
const DEFAULT_EDGES: usize = 100_000;
const RUNTIME_BYTES: usize = 4 * 1024 * 1024 * 1024;
const CODECS: [&str; 3] = ["raw", "lz4", "zstd"];

struct BuildCase {
    config: Vec<u8>,
    descriptor: IndexDescriptor,
    samples: Vec<u64>,
    output: Option<GovernedBuildOutput>,
}

struct ReadCase {
    codec: &'static str,
    artifact_bytes: u64,
    build_samples: Vec<u64>,
    open_samples: Vec<u64>,
    scrub_samples: Vec<u64>,
    pagerank_samples: Vec<u64>,
    community_samples: Vec<u64>,
    result_digest: Digest,
    runtime_peak_bytes: usize,
    process_io: Option<ProcessDelta>,
}

#[derive(Clone, Copy)]
struct ProcessDelta {
    read_bytes: u64,
    write_bytes: u64,
    read_calls: u64,
    write_calls: u64,
}

#[test]
#[ignore = "requires persistent COGNIVIUM_GRAPH_ANALYTICS_HDD_ROOT and a new report"]
fn persistent_graph_analytics_codec_profile() {
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_GRAPH_ANALYTICS_HDD_ROOT")
            .expect("persistent graph analytics benchmark root required"),
    )
    .unwrap();
    assert_persistent(&root);
    let edges = positive_env("COGNIVIUM_GRAPH_ANALYTICS_EDGES", DEFAULT_EDGES);
    let page_bytes = positive_env("COGNIVIUM_GRAPH_ANALYTICS_PAGE_BYTES", 64 * 1024);
    let (report, mut environment) =
        report_from_env("COGNIVIUM_GRAPH_ANALYTICS_HDD_REPORT").unwrap();
    environment["benchmark_root"] = json!(root);
    environment["filesystem"] =
        json!(command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap());
    environment["cache_state"] = json!(
        "rotating eager opens read persistent files; host page cache is not evicted, so samples are warm"
    );
    environment["crc32"] = json!(cognivium_common::checksum::process_kernel().info());

    let workspace = tempfile::Builder::new()
        .prefix("graph-analytics-hdd-")
        .tempdir_in(&root)
        .unwrap();
    let fixture = fixture(edges);
    let provider =
        GraphAnalyticsIndexProvider::new(ProviderId::parse("builtin.graph.analytics").unwrap());
    let runtime = IndexMemoryRuntime::isolated(RUNTIME_BYTES);
    let mut builds = CODECS
        .iter()
        .map(|codec| {
            let config = config(codec, edges, page_bytes);
            let descriptor = descriptor(&provider, &config, codec);
            BuildCase {
                config,
                descriptor,
                samples: Vec::with_capacity(SAMPLES),
                output: None,
            }
        })
        .collect::<Vec<_>>();

    for sample in 0..SAMPLES {
        for position in 0..CODECS.len() {
            let index = (sample + position) % CODECS.len();
            let case = &mut builds[index];
            let started = Instant::now();
            let output = runtime
                .build(&provider, case.descriptor.clone(), &case.config, &fixture)
                .unwrap();
            case.samples.push(elapsed_ns(started));
            case.output = Some(output);
        }
    }

    let reads = builds
        .into_iter()
        .zip(CODECS)
        .map(|(case, codec)| read_case(workspace.path(), &provider, &runtime, case, codec, edges))
        .collect::<Vec<_>>();
    let authority = reads[0].result_digest.clone();
    assert!(reads.iter().all(|case| case.result_digest == authority));
    let raw_build = &reads[0];
    let comparisons = reads
        .iter()
        .skip(1)
        .map(|candidate| {
            json!({
                "candidate":candidate.codec,
                "artifact_byte_ratio":candidate.artifact_bytes as f64 / raw_build.artifact_bytes as f64,
                "build_relative_change_ci95":paired_change_ci95(&raw_build.build_samples, &candidate.build_samples),
                "open_relative_change_ci95":paired_change_ci95(&raw_build.open_samples, &candidate.open_samples),
                "scrub_relative_change_ci95":paired_change_ci95(&raw_build.scrub_samples, &candidate.scrub_samples),
                "pagerank_relative_change_ci95":paired_change_ci95(&raw_build.pagerank_samples, &candidate.pagerank_samples),
                "community_relative_change_ci95":paired_change_ci95(&raw_build.community_samples, &candidate.community_samples),
            })
        })
        .collect::<Vec<_>>();
    let source_dirty = command("git", &["status", "--porcelain"])
        .unwrap()
        .lines()
        .any(|line| !line.trim_end().ends_with(".gitignore"));
    write_report(
        report,
        &json!({
            "schema":"cognivium-graph-analytics-hdd-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "source_dirty":source_dirty,
            "excluded_user_worktree_paths":[".gitignore"],
            "environment":environment,
            "edges":edges,
            "vertices":edges,
            "decoded_page_bytes":page_bytes,
            "samples_per_case":SAMPLES,
            "rotating_build_order":true,
            "validation_tier":if edges >= DEFAULT_EDGES { "persistent-regression" } else { "smoke-only" },
            "timed_scope":"30 governed eager builds, 30 persistent verified eager opens, 30 full artifact scrubs, 30 bounded PageRank pages and 30 bounded WCC pages per codec",
            "invariants":"all codecs return byte-identical canonical PageRank plus WCC response digests; every open and scrub verifies page CRC and file digest",
            "limitations":[
                "current build is eager and does not perform external disk-authority runs",
                "scrub operates on the eagerly opened artifact after the open read",
                "host page cache is not evicted and leaf-device physical I/O is not inferred from process counters",
                "a virtual ROTA=1 device is not physical HDD certification",
                "single process without rebuild, backup or foreground interference",
                "this executing architecture does not replace the separate native x86_64 and ARM64 gate"
            ],
            "cases":reads.iter().map(case_json).collect::<Vec<_>>(),
            "paired_codec_comparisons":comparisons,
        }),
    )
    .unwrap();
}

fn read_case(
    root: &Path,
    provider: &GraphAnalyticsIndexProvider,
    runtime: &IndexMemoryRuntime,
    mut case: BuildCase,
    codec: &'static str,
    edges: usize,
) -> ReadCase {
    let case_root = root.join(codec);
    fs::create_dir(&case_root).unwrap();
    let store = LocalArtifactStore::open(&case_root).unwrap();
    let output = case.output.take().unwrap();
    let seed = ArtifactManifestSeed {
        format: case.descriptor.format,
        key: ArtifactKey {
            index_id: case.descriptor.id.clone(),
            generation: case.descriptor.generation,
        },
        provider: case.descriptor.provider.clone(),
        descriptor_digest: descriptor_digest(&case.descriptor).unwrap(),
        config_digest: case.descriptor.config_digest.clone(),
        watermark: output.watermark(),
    };
    let io_before = process_io_counters();
    let published = output.publish(&store, seed).unwrap();
    let artifact_bytes = published.manifest.body.total_bytes;
    let mut open_samples = Vec::with_capacity(SAMPLES);
    let mut scrub_samples = Vec::with_capacity(SAMPLES);
    let mut pagerank_samples = Vec::with_capacity(SAMPLES);
    let mut community_samples = Vec::with_capacity(SAMPLES);
    let mut result_digest = None;
    for _ in 0..SAMPLES {
        let started = Instant::now();
        let snapshot = store
            .open(
                &published.manifest.body.seed.key,
                &published.manifest.manifest_digest,
            )
            .unwrap();
        let index = runtime
            .open(provider, case.descriptor.clone(), &case.config, snapshot)
            .unwrap();
        open_samples.push(elapsed_ns(started));

        let started = Instant::now();
        index
            .scrub(&mut ResourceBudget::new(
                1,
                artifact_bytes.saturating_mul(2),
                Deadline::after(Duration::from_secs(120)),
            ))
            .unwrap();
        scrub_samples.push(elapsed_ns(started));
        let pagerank = timed_query(index.as_ref(), "pagerank", edges, &mut pagerank_samples);
        let community = timed_query(index.as_ref(), "wcc", edges, &mut community_samples);
        let digest = Digest::blake3(
            &serde_json::to_vec(&(pagerank, community)).expect("responses serialize"),
        );
        assert_eq!(*result_digest.get_or_insert_with(|| digest.clone()), digest);
    }
    let io_after = process_io_counters();
    ReadCase {
        codec,
        artifact_bytes,
        build_samples: case.samples,
        open_samples,
        scrub_samples,
        pagerank_samples,
        community_samples,
        result_digest: result_digest.unwrap(),
        runtime_peak_bytes: runtime.snapshot().memory.peak,
        process_io: io_delta(io_before, io_after),
    }
}

fn timed_query(
    index: &dyn cognivium_index_api::MutableIndex,
    job: &str,
    edges: usize,
    samples: &mut Vec<u64>,
) -> cognivium_graph_analytics_api::GraphAnalyticsResponse {
    let limit = u32::try_from(edges.min(10_000)).unwrap();
    let started = Instant::now();
    let result = index
        .graph_analytics(
            &GraphAnalyticsQuery {
                tenant: TenantId::parse("tenant-benchmark").unwrap(),
                job_id: job.into(),
                offset: 0,
                limit,
                expected_source_snapshot: Some(CommitSeq(edges as u64)),
            },
            &mut ResourceBudget::new(limit as usize, 0, Deadline::after(Duration::from_secs(120))),
        )
        .unwrap();
    samples.push(elapsed_ns(started));
    result
}

fn config(codec: &str, edges: usize, page_bytes: usize) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "source_generation":1,
        "valid_at":0,
        "max_vertices":edges,
        "max_edges":edges,
        "max_result_rows":edges.saturating_mul(3),
        "max_query_rows":edges.min(100_000),
        "max_build_millis":86_400_000,
        "page_bytes":page_bytes,
        "codec":codec,
        "jobs":[
            {"algorithm":"page_rank","job_id":"pagerank","config":{"damping":0.85,"tolerance":1e-8,"max_iterations":256}},
            {"algorithm":"weakly_connected_components","job_id":"wcc"},
            {"algorithm":"louvain","job_id":"louvain","config":{"resolution":1.0,"tolerance":1e-8,"max_local_passes":64,"max_levels":32,"seed":17}}
        ]
    }))
    .unwrap()
}

fn descriptor(
    provider: &GraphAnalyticsIndexProvider,
    config: &[u8],
    codec: &str,
) -> IndexDescriptor {
    IndexDescriptor {
        id: IndexId::parse(format!("graph-analytics-{codec}")).unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Node,
        capabilities: provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: provider.validate(config).unwrap(),
    }
}

fn fixture(edges: usize) -> Vec<IndexDelta> {
    (0..edges)
        .map(|ordinal| IndexDelta {
            commit_seq: CommitSeq(ordinal as u64 + 1),
            tenant: TenantId::parse("tenant-benchmark").unwrap(),
            resource_id: ResourceId::parse(format!("edge-{ordinal:012}")).unwrap(),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::new(),
            ordered_fields: BTreeMap::new(),
            text: None,
            vector: None,
            prior_vector_presence: None,
            links: Vec::new(),
            graph: Some(GraphEdgeDelta {
                source: ResourceId::parse(format!("vertex-{ordinal:012}")).unwrap(),
                destination: Some(
                    ResourceId::parse(format!("vertex-{:012}", (ordinal + 1) % edges)).unwrap(),
                ),
                relationship_type: "related".into(),
                valid_from: 0,
                valid_to: None,
            }),
        })
        .collect()
}

fn case_json(case: &ReadCase) -> Value {
    json!({
        "codec":case.codec,
        "artifact_bytes":case.artifact_bytes,
        "build":distribution(&case.build_samples),
        "verified_eager_open":distribution(&case.open_samples),
        "full_artifact_scrub":distribution(&case.scrub_samples),
        "pagerank_page":distribution(&case.pagerank_samples),
        "wcc_page":distribution(&case.community_samples),
        "result_digest":case.result_digest,
        "runtime_peak_bytes":case.runtime_peak_bytes,
        "process_io":case.process_io.map(|io| json!({
            "read_bytes":io.read_bytes,
            "write_bytes":io.write_bytes,
            "read_calls":io.read_calls,
            "write_calls":io.write_calls,
        })),
    })
}

fn io_delta(
    before: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
    after: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
) -> Option<ProcessDelta> {
    let (before, after) = (before?, after?);
    Some(ProcessDelta {
        read_bytes: after.storage_bytes[0].saturating_sub(before.storage_bytes[0]),
        write_bytes: after.storage_bytes[1].saturating_sub(before.storage_bytes[1]),
        read_calls: after.read_write_calls[0].saturating_sub(before.read_write_calls[0]),
        write_calls: after.read_write_calls[1].saturating_sub(before.read_write_calls[1]),
    })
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
