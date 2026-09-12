use std::collections::BTreeMap;
use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use cognivium_analyzer_unicode::UnicodeAnalyzer;
use cognivium_common::SharedMemoryBudget;
use cognivium_index_ann::AnnIndexProvider;
use cognivium_index_api::{
    AnalyzerRegistry, ArtifactKey, ArtifactManifestSeed, ArtifactSnapshot, ArtifactStore,
    DeltaOperation, FormatVersion, GraphEdgeDelta, IndexBuildOutput, IndexDelta, IndexDescriptor,
    IndexProvider, IndexRegistry, MutableIndex, OrderedScalar, VectorAlgorithmRegistry,
    descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_bm25::Bm25IndexProvider;
use cognivium_index_graph::GraphIndexProvider;
use cognivium_index_memory::MemoryIndexProvider;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_index_scalar::ScalarIndexProvider;
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};
use cognivium_vector_graph::DeterministicLayeredGraph;
use serde_json::{Value, json};

const SAMPLES: usize = 30;
const APPLY_SAMPLES: usize = 300;
const INNER_ESTIMATES: usize = 32;
const RESERVATION_ITERATIONS: usize = 4_096;
const RUNTIME_LIMIT: usize = 1024 * 1024 * 1024;

struct Case {
    name: &'static str,
    provider: Arc<dyn IndexProvider>,
    descriptor: IndexDescriptor,
    config: Vec<u8>,
    deltas: Vec<IndexDelta>,
}

#[test]
#[ignore = "requires COGNIVIUM_INDEX_PROVIDER_MEMORY_ROOT and a new persistent report"]
fn persistent_provider_memory_governance_cost() {
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_INDEX_PROVIDER_MEMORY_ROOT")
            .expect("persistent provider-memory benchmark root required"),
    )
    .unwrap();
    assert_persistent(&root);
    let (report, mut environment) =
        report_from_env("COGNIVIUM_INDEX_PROVIDER_MEMORY_REPORT").unwrap();
    environment["data_mount"] = json!(
        command(
            "findmnt",
            &[
                "-T",
                root.to_str().unwrap(),
                "-n",
                "-o",
                "SOURCE,FSTYPE,TARGET"
            ]
        )
        .unwrap()
    );
    environment["cache_state"] =
        json!("alternating warm provider operations; no host cache eviction or physical-HDD claim");
    let directory = tempfile::Builder::new()
        .prefix("index-provider-memory-")
        .tempdir_in(&root)
        .unwrap();
    let cases = cases();
    let results = cases
        .iter()
        .map(|case| run_case(directory.path(), case))
        .collect::<Vec<_>>();
    write_report(
        report,
        &json!({
            "schema":"cognivium-index-provider-memory-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "source_dirty":!command("git", &["status", "--porcelain"]).unwrap().is_empty(),
            "environment":environment,
            "samples_per_case":SAMPLES,
            "apply_samples_per_case":APPLY_SAMPLES,
            "estimator_iterations_per_sample":INNER_ESTIMATES,
            "reservation_iterations_per_sample":RESERVATION_ITERATIONS,
            "runtime_limit_bytes":RUNTIME_LIMIT,
            "alternating_order":true,
            "timed_scope":"provider estimator, parent-child reservation, provider build/verify, decoded open/verify, or existing-document replacement apply; artifact publication and snapshot load are setup outside provider-open timing",
            "invariants":"raw and governed watermarks agree; declared retained covers actual; every governed owner releases to zero; build/open/apply admission counts are exact",
            "limitations":[
                "shared ROTA=1 virtual persistent disk is not a certified physical HDD",
                "warm page cache; fresh LocalArtifactStore objects do not establish cold-cache I/O",
                "no concurrent query/rebuild, cgroup RSS, hardware counters, power-cut or long-duration result",
                "no open measurement for providers that intentionally emit no persistent artifact"
            ],
            "cases":results,
        }),
    )
    .unwrap();
}

fn assert_persistent(root: &Path) {
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
}

fn cases() -> Vec<Case> {
    let registry = IndexRegistry::default();
    let memory = Arc::new(MemoryIndexProvider::new(provider_id(
        "builtin.memory.hybrid",
    )));
    registry.register(memory).unwrap();
    let scalar = Arc::new(ScalarIndexProvider::new(provider_id("builtin.scalar")));
    registry.register(scalar).unwrap();
    let analyzers = Arc::new(AnalyzerRegistry::default());
    analyzers
        .register(Arc::new(
            UnicodeAnalyzer::standard(provider_id("builtin.analyzer.unicode")).unwrap(),
        ))
        .unwrap();
    registry
        .register(Arc::new(Bm25IndexProvider::new(
            provider_id("builtin.bm25"),
            analyzers,
        )))
        .unwrap();
    let algorithms = Arc::new(VectorAlgorithmRegistry::default());
    algorithms
        .register(Arc::new(DeterministicLayeredGraph::new(provider_id(
            "builtin.vector.graph",
        ))))
        .unwrap();
    registry
        .register(Arc::new(AnnIndexProvider::new(
            provider_id("builtin.ann"),
            algorithms,
        )))
        .unwrap();
    registry
        .register(Arc::new(GraphIndexProvider::new(provider_id(
            "builtin.graph.csr-csc",
        ))))
        .unwrap();

    let deltas = fixture_deltas();
    [
        ("memory", "builtin.memory.hybrid", Domain::Claim, json!({})),
        ("scalar", "builtin.scalar", Domain::Resource, json!({})),
        ("bm25", "builtin.bm25", Domain::Claim, json!({})),
        (
            "ann",
            "builtin.ann",
            Domain::Claim,
            json!({"dimension":4,"min_recall":0.0}),
        ),
        ("graph", "builtin.graph.csr-csc", Domain::Claim, json!({})),
    ]
    .into_iter()
    .map(|(name, id, domain, config)| {
        let provider = registry.provider(&provider_id(id)).unwrap();
        let config = serde_json::to_vec(&config).unwrap();
        let descriptor = descriptor(name, domain, provider.as_ref(), &config);
        Case {
            name,
            provider,
            descriptor,
            config,
            deltas: deltas.clone(),
        }
    })
    .collect()
}

fn descriptor(
    name: &str,
    domain: Domain,
    provider: &dyn IndexProvider,
    config: &[u8],
) -> IndexDescriptor {
    IndexDescriptor {
        id: IndexId::parse(format!("benchmark-{name}")).unwrap(),
        provider: provider.provider_id(),
        domain,
        capabilities: provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: provider.validate(config).unwrap(),
    }
}

fn fixture_deltas() -> Vec<IndexDelta> {
    (0..256_u64)
        .map(|ordinal| {
            let resource_id = ResourceId::parse(format!("entity:benchmark-{ordinal:04}")).unwrap();
            let destination =
                ResourceId::parse(format!("entity:benchmark-{:04}", (ordinal + 1) % 256)).unwrap();
            let text = format!(
                "provider memory token-{ordinal:04} 中文索引 stable-term-{}",
                ordinal % 7
            );
            let string_value = format!("value-{ordinal:04}");
            IndexDelta {
                commit_seq: CommitSeq(ordinal + 1),
                tenant: TenantId::parse(format!("tenant-{}", ordinal % 4)).unwrap(),
                resource_id: resource_id.clone(),
                operation: DeltaOperation::Upsert,
                fields: BTreeMap::from([
                    ("kind".into(), "benchmark".into()),
                    ("ordinal".into(), string_value.clone()),
                    ("valid_from".into(), ordinal.to_string()),
                    ("valid_to".into(), (ordinal + 100).to_string()),
                ]),
                ordered_fields: BTreeMap::from([
                    ("kind".into(), OrderedScalar::String("benchmark".into())),
                    ("ordinal".into(), OrderedScalar::String(string_value)),
                ]),
                text: Some(text),
                vector: Some(vec![1.0, ordinal as f32 + 1.0, 0.5, 0.25]),
                prior_vector_presence: None,
                links: vec![destination.clone()],
                graph: Some(GraphEdgeDelta {
                    source: resource_id,
                    destination: Some(destination),
                    relationship_type: format!("relationship-{}", ordinal % 5),
                    valid_from: i64::try_from(ordinal).unwrap(),
                    valid_to: Some(i64::try_from(ordinal + 100).unwrap()),
                }),
            }
        })
        .collect()
}

fn run_case(root: &Path, case: &Case) -> Value {
    let io_before = process_io_counters();
    let plan = case
        .provider
        .build_memory(&case.descriptor, &case.config, &case.deltas)
        .unwrap();
    let estimator = estimator_samples(case);
    let reservation = reservation_samples(plan.with_owner_overhead().unwrap().peak_bytes);
    let runtime = IndexMemoryRuntime::isolated(RUNTIME_LIMIT);
    let (raw_build_samples, governed_build_samples) = build_samples(case, &runtime);
    assert_eq!(runtime.snapshot().memory.used, 0);

    let output = raw_build(case);
    let actual = output.index.resident_memory_bytes().unwrap();
    assert!(actual <= plan.retained_bytes);
    let mut open = Value::Null;
    let artifact_bytes = output.artifact_files.values().map(Vec::len).sum::<usize>();
    if !output.artifact_files.is_empty() {
        open = open_samples(root, case, output, &runtime);
    }
    let apply = apply_samples(case, &runtime);
    let final_snapshot = runtime.snapshot();
    assert_eq!(final_snapshot.memory.used, 0);
    let io_after = process_io_counters();
    json!({
        "provider":case.name,
        "documents":case.deltas.len(),
        "artifact_bytes":artifact_bytes,
        "declared_build":plan,
        "actual_build_resident_bytes":actual,
        "estimator_only":estimator,
        "parent_child_reservation_only":reservation,
        "build_raw":distribution(&raw_build_samples),
        "build_governed":distribution(&governed_build_samples),
        "build_governed_relative_change_ci95":paired_change_ci95(&raw_build_samples, &governed_build_samples),
        "open":open,
        "apply":apply,
        "runtime_final":final_snapshot,
        "process_io_delta":io_delta(io_before, io_after),
    })
}

fn estimator_samples(case: &Case) -> Value {
    let mut samples = Vec::with_capacity(SAMPLES);
    for _ in 0..SAMPLES {
        let started = Instant::now();
        for _ in 0..INNER_ESTIMATES {
            black_box(
                case.provider
                    .build_memory(&case.descriptor, &case.config, &case.deltas)
                    .unwrap(),
            );
        }
        samples.push(elapsed_ns(started));
    }
    let summary = distribution(&samples);
    json!({
        "batched":summary,
        "p95_ns_per_estimate":summary["p95_ns"].as_u64().unwrap() as f64
            / INNER_ESTIMATES as f64,
    })
}

fn reservation_samples(charge: u64) -> Value {
    let charge = usize::try_from(charge).unwrap();
    let parent = SharedMemoryBudget::new(charge * 2);
    let child = parent.child(charge);
    let mut samples = Vec::with_capacity(SAMPLES);
    for _ in 0..SAMPLES {
        let started = Instant::now();
        for _ in 0..RESERVATION_ITERATIONS {
            let reservation = child.reserve(black_box(charge)).unwrap();
            black_box(&reservation);
            drop(reservation);
        }
        samples.push(elapsed_ns(started));
    }
    assert_eq!(parent.usage().used, 0);
    let summary = distribution(&samples);
    json!({
        "batched":summary,
        "p95_ns_per_reservation":summary["p95_ns"].as_u64().unwrap() as f64
            / RESERVATION_ITERATIONS as f64,
        "parent_peak_bytes":parent.usage().peak,
    })
}

fn build_samples(case: &Case, runtime: &IndexMemoryRuntime) -> (Vec<u64>, Vec<u64>) {
    let mut raw = Vec::with_capacity(SAMPLES);
    let mut governed = Vec::with_capacity(SAMPLES);
    for sample in 0..SAMPLES {
        for mode in [sample % 2, (sample + 1) % 2] {
            let started = Instant::now();
            if mode == 0 {
                black_box(raw_build(case));
            } else {
                black_box(
                    runtime
                        .build(
                            case.provider.as_ref(),
                            case.descriptor.clone(),
                            &case.config,
                            &case.deltas,
                        )
                        .unwrap(),
                );
            }
            let elapsed = elapsed_ns(started);
            if mode == 0 {
                raw.push(elapsed);
            } else {
                governed.push(elapsed);
            }
        }
    }
    assert_eq!(runtime.snapshot().build_admissions, SAMPLES as u64);
    (raw, governed)
}

fn raw_build(case: &Case) -> IndexBuildOutput {
    let mut builder = case
        .provider
        .create(case.descriptor.clone(), &case.config)
        .unwrap();
    builder.ingest(&case.deltas).unwrap();
    let output = builder.finish().unwrap();
    output.index.verify().unwrap();
    output
}

fn open_samples(
    root: &Path,
    case: &Case,
    output: IndexBuildOutput,
    runtime: &IndexMemoryRuntime,
) -> Value {
    let store_root = root.join(case.name);
    let store = LocalArtifactStore::open(&store_root).unwrap();
    let key = ArtifactKey {
        index_id: case.descriptor.id.clone(),
        generation: case.descriptor.generation,
    };
    let seed = ArtifactManifestSeed {
        format: case.descriptor.format,
        key: key.clone(),
        provider: case.descriptor.provider.clone(),
        descriptor_digest: descriptor_digest(&case.descriptor).unwrap(),
        config_digest: case.descriptor.config_digest.clone(),
        watermark: output.index.watermark(),
    };
    let manifest = store.publish(seed, output.artifact_files).unwrap();
    let snapshot = store.open(&key, &manifest.manifest_digest).unwrap();
    let plan = case
        .provider
        .open_memory(&case.descriptor, &case.config, &snapshot)
        .unwrap();
    let estimator = open_estimator_samples(case, &snapshot);
    let mut raw = Vec::with_capacity(SAMPLES);
    let mut governed = Vec::with_capacity(SAMPLES);
    for sample in 0..SAMPLES {
        for mode in [sample % 2, (sample + 1) % 2] {
            let input = snapshot.clone();
            let started = Instant::now();
            let index: Arc<dyn MutableIndex> = if mode == 0 {
                Arc::from(
                    case.provider
                        .open(case.descriptor.clone(), &case.config, input)
                        .unwrap(),
                )
            } else {
                runtime
                    .open(
                        case.provider.as_ref(),
                        case.descriptor.clone(),
                        &case.config,
                        input,
                    )
                    .unwrap_or_else(|error| {
                        let raw = case
                            .provider
                            .open(case.descriptor.clone(), &case.config, snapshot.clone())
                            .unwrap();
                        panic!(
                            "{} governed open failed: {error:?}; plan={plan:?}; actual={}",
                            case.name,
                            raw.resident_memory_bytes().unwrap()
                        )
                    })
            };
            index.verify().unwrap();
            assert_eq!(index.watermark(), output.index.watermark());
            let elapsed = elapsed_ns(started);
            drop(index);
            if mode == 0 {
                raw.push(elapsed);
            } else {
                governed.push(elapsed);
            }
        }
    }
    assert_eq!(runtime.snapshot().open_admissions, SAMPLES as u64);
    json!({
        "declared":plan,
        "estimator_only":estimator,
        "raw":distribution(&raw),
        "governed":distribution(&governed),
        "governed_relative_change_ci95":paired_change_ci95(&raw, &governed),
        "cache_state":"one shared verified snapshot; provider decode is timed, artifact I/O is excluded",
    })
}

fn open_estimator_samples(case: &Case, snapshot: &ArtifactSnapshot) -> Value {
    let mut samples = Vec::with_capacity(SAMPLES);
    for _ in 0..SAMPLES {
        let started = Instant::now();
        for _ in 0..INNER_ESTIMATES {
            black_box(
                case.provider
                    .open_memory(&case.descriptor, &case.config, snapshot)
                    .unwrap(),
            );
        }
        samples.push(elapsed_ns(started));
    }
    let summary = distribution(&samples);
    json!({
        "batched":summary,
        "p95_ns_per_estimate":summary["p95_ns"].as_u64().unwrap() as f64
            / INNER_ESTIMATES as f64,
    })
}

fn apply_samples(case: &Case, runtime: &IndexMemoryRuntime) -> Value {
    let raw = raw_build(case).index;
    let governed = runtime
        .build(
            case.provider.as_ref(),
            case.descriptor.clone(),
            &case.config,
            &case.deltas,
        )
        .unwrap()
        .into_ephemeral()
        .unwrap()
        .0;
    let build_admissions = runtime.snapshot().build_admissions;
    let apply_admissions = runtime.snapshot().apply_admissions;
    let mut raw_samples = Vec::with_capacity(APPLY_SAMPLES);
    let mut governed_samples = Vec::with_capacity(APPLY_SAMPLES);
    for sample in 0..APPLY_SAMPLES {
        let delta = update_delta(case, sample);
        for mode in [sample % 2, (sample + 1) % 2] {
            let started = Instant::now();
            let watermark = if mode == 0 {
                raw.apply(std::slice::from_ref(&delta)).unwrap()
            } else {
                governed.apply(std::slice::from_ref(&delta)).unwrap()
            };
            assert_eq!(watermark.delta_seq, delta.commit_seq);
            let elapsed = elapsed_ns(started);
            if mode == 0 {
                raw_samples.push(elapsed);
            } else {
                governed_samples.push(elapsed);
            }
        }
    }
    assert_eq!(raw.watermark(), governed.watermark());
    drop(raw);
    drop(governed);
    assert_eq!(runtime.snapshot().build_admissions, build_admissions);
    assert_eq!(
        runtime.snapshot().apply_admissions - apply_admissions,
        APPLY_SAMPLES as u64
    );
    json!({
        "raw":distribution(&raw_samples),
        "governed":distribution(&governed_samples),
        "governed_relative_change_ci95":paired_change_ci95(&raw_samples, &governed_samples),
    })
}

fn update_delta(case: &Case, sample: usize) -> IndexDelta {
    let mut delta = case.deltas[sample % case.deltas.len()].clone();
    delta.commit_seq = CommitSeq(case.deltas.len() as u64 + sample as u64 + 1);
    let revision = format!("revision-{sample:04}");
    delta.fields.insert("revision".into(), revision.clone());
    delta
        .ordered_fields
        .insert("revision".into(), OrderedScalar::String(revision));
    if let Some(text) = &mut delta.text {
        text.push_str(" replacement");
    }
    if let Some(vector) = &mut delta.vector {
        vector[2] = sample as f32 + 0.75;
    }
    if let Some(graph) = &mut delta.graph {
        graph.relationship_type = format!("updated-relationship-{}", sample % 5);
    }
    delta
}

fn provider_id(value: &str) -> ProviderId {
    ProviderId::parse(value).unwrap()
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos())
        .unwrap_or(u64::MAX)
        .max(1)
}

fn io_delta(
    before: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
    after: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
) -> Value {
    match (before, after) {
        (Some(before), Some(after)) => json!({
            "storage_read_bytes":after.storage_bytes[0].saturating_sub(before.storage_bytes[0]),
            "storage_write_bytes":after.storage_bytes[1].saturating_sub(before.storage_bytes[1]),
            "read_calls":after.read_write_calls[0].saturating_sub(before.read_write_calls[0]),
            "write_calls":after.read_write_calls[1].saturating_sub(before.read_write_calls[1]),
        }),
        _ => Value::Null,
    }
}
