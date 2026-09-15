use std::hint::black_box;
use std::path::PathBuf;
use std::time::Instant;

use cognivium_common::{Digest, SharedMemoryBudget};
use cognivium_query::{BoundProjection, BoundQuery, EntityKind, ExplainMode};
use cognivium_testkit::benchmark::{
    command, current_thread_schedstat, distribution, paired_change_ci95, report_from_env,
    thread_schedstat_delta, thread_schedstat_report, write_report,
};
use serde::Serialize;
use serde_json::{Value, json};

use super::{QueryResultMemory, QueryRowCollector};

const SAMPLES: usize = 30;
const SOURCES: usize = 4_096;
const SKIP: usize = 128;
const LIMIT: usize = 256;
const BUDGET_BYTES: usize = 512 * 1024 * 1024;
const MAX_P95_RELATIVE: f64 = 2.0;
const MAX_P95_OVERHEAD_NS_PER_SOURCE: u64 = 250;

#[derive(Serialize)]
struct BenchSource {
    id: String,
    payload: String,
    tags: Vec<String>,
}

#[derive(Clone, Copy)]
enum Arm {
    Oracle,
    Governed,
}

#[derive(Serialize)]
struct Sample {
    wall_ns: u64,
    cpu: cognivium_testkit::benchmark::ThreadSchedstat,
    retained_bytes: usize,
    child_peak_bytes: usize,
    process_peak_bytes: usize,
    digest: String,
}

#[test]
#[ignore = "requires persistent COGNIVIUM_QUERY_RESULT_MEMORY_ROOT and a new COGNIVIUM_QUERY_RESULT_MEMORY_REPORT"]
fn persistent_query_result_memory_governance_ab() {
    let root = PathBuf::from(std::env::var("COGNIVIUM_QUERY_RESULT_MEMORY_ROOT").unwrap());
    let root = root.canonicalize().unwrap();
    let report = PathBuf::from(std::env::var("COGNIVIUM_QUERY_RESULT_MEMORY_REPORT").unwrap());
    let report_parent = report.parent().unwrap().canonicalize().unwrap();
    assert_eq!(
        root, report_parent,
        "data and report must share one directory"
    );
    let (report_file, environment) =
        report_from_env("COGNIVIUM_QUERY_RESULT_MEMORY_REPORT").unwrap();

    let sources = sources();
    let query = query();
    let oracle_warm = run(Arm::Oracle, &query, &sources);
    let governed_warm = run(Arm::Governed, &query, &sources);
    assert_eq!(oracle_warm.digest, governed_warm.digest);

    let mut oracle = Vec::with_capacity(SAMPLES);
    let mut governed = Vec::with_capacity(SAMPLES);
    for pair in 0..SAMPLES {
        let arms = if pair % 2 == 0 {
            [Arm::Oracle, Arm::Governed]
        } else {
            [Arm::Governed, Arm::Oracle]
        };
        for arm in arms {
            let sample = run(arm, &query, &sources);
            assert_eq!(sample.digest, oracle_warm.digest);
            match arm {
                Arm::Oracle => oracle.push(sample),
                Arm::Governed => governed.push(sample),
            }
        }
    }
    assert_eq!(oracle.len(), SAMPLES);
    assert_eq!(governed.len(), SAMPLES);
    assert!(governed.iter().all(|sample| {
        sample.retained_bytes > 0
            && sample.child_peak_bytes >= sample.retained_bytes
            && sample.process_peak_bytes >= sample.child_peak_bytes
    }));

    let oracle_wall = walls(&oracle);
    let governed_wall = walls(&governed);
    let oracle_p95 = percentile(&oracle_wall, 95);
    let governed_p95 = percentile(&governed_wall, 95);
    let p95_relative = governed_p95 as f64 / oracle_p95 as f64;
    let p95_overhead_per_source = governed_p95
        .saturating_sub(oracle_p95)
        .div_ceil(u64::try_from(SOURCES).unwrap());
    let performance_passed = p95_relative <= MAX_P95_RELATIVE
        && p95_overhead_per_source <= MAX_P95_OVERHEAD_NS_PER_SOURCE;
    let report = json!({
        "schema":"cognivium-engine-query-result-memory-ab-v2",
        "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
        "environment":environment,
        "configuration":{
            "sources":SOURCES,
            "skip":SKIP,
            "limit":LIMIT,
            "payload_bytes":384,
            "samples_per_arm":SAMPLES,
            "budget_bytes":BUDGET_BYTES,
        },
        "alternating_paired_order":true,
        "timed_scope":"CPU-resident global logical Top-N, projection, result collection and final SKIP/LIMIT; governed includes source-bound pre-admission, recursive owned-JSON accounting and reservation release",
        "excluded_scope":"database open, storage I/O, HTTP encoding, socket buffers, report I/O and environment collection",
        "certification":{
            "persistent_non_tmpfs_report":true,
            "result_digest_equal":true,
            "release_to_zero_checked_each_sample":true,
            "performance_status":if performance_passed {"passed"} else {"rejected"},
            "p95_relative":p95_relative,
            "p95_overhead_ns_per_source":p95_overhead_per_source,
            "maximum_p95_relative":MAX_P95_RELATIVE,
            "maximum_p95_overhead_ns_per_source":MAX_P95_OVERHEAD_NS_PER_SOURCE,
            "physical_hdd_certified":false,
            "benchmark_native_x86_64":cfg!(target_arch = "x86_64"),
            "benchmark_native_aarch64":cfg!(target_arch = "aarch64"),
        },
        "governed_relative_to_oracle_ci95":paired_change_ci95(&oracle_wall, &governed_wall),
        "arms":{
            "oracle":arm_report(&oracle),
            "governed":arm_report(&governed),
        },
    });
    write_report(report_file, &report).unwrap();
    assert!(
        performance_passed,
        "query result memory performance gate rejected"
    );
}

fn run(arm: Arm, query: &BoundQuery, sources: &[BenchSource]) -> Sample {
    let before_cpu = current_thread_schedstat().unwrap();
    let started = Instant::now();
    let (rows, retained_bytes, child_peak_bytes, process_peak_bytes) = match arm {
        Arm::Oracle => (oracle_rows(query, sources), 0, 0, 0),
        Arm::Governed => governed_rows(query, sources),
    };
    let wall_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
    let cpu = thread_schedstat_delta(before_cpu, current_thread_schedstat().unwrap()).unwrap();
    let encoded = serde_json::to_vec(black_box(&rows)).unwrap();
    let digest = Digest::blake3(&encoded).value;
    black_box(rows);
    Sample {
        wall_ns,
        cpu,
        retained_bytes,
        child_peak_bytes,
        process_peak_bytes,
        digest,
    }
}

fn governed_rows(query: &BoundQuery, sources: &[BenchSource]) -> (Vec<Value>, usize, usize, usize) {
    let parent = SharedMemoryBudget::new(BUDGET_BYTES);
    let memory = QueryResultMemory::new(parent.child(BUDGET_BYTES));
    let mut collector = QueryRowCollector::new(query, SOURCES, &memory).unwrap();
    for source in sources {
        collector
            .push_source(&source.id, source, || Ok(project(source)))
            .unwrap();
    }
    let (rows, session) = collector.finish().unwrap();
    let retained = session.bytes();
    let child = memory.snapshot().memory;
    let process = parent.usage();
    let rows = finish(rows);
    drop(session);
    assert_eq!(memory.snapshot().memory.used, 0);
    assert_eq!(parent.usage().used, 0);
    (rows, retained, child.peak, process.peak)
}

fn oracle_rows(query: &BoundQuery, sources: &[BenchSource]) -> Vec<Value> {
    let capacity = query.skip.checked_add(query.limit).unwrap();
    let mut rows = Vec::with_capacity(capacity);
    for source in sources {
        match rows.binary_search_by(|row: &(String, Value)| row.0.cmp(&source.id)) {
            Ok(_) => panic!("benchmark source identity is unique"),
            Err(index) if rows.len() < capacity => {
                rows.insert(index, (source.id.clone(), project(source)));
            }
            Err(index) if index < rows.len() => {
                rows.pop();
                rows.insert(index, (source.id.clone(), project(source)));
            }
            Err(_) => {}
        }
    }
    finish(rows)
}

fn finish(rows: Vec<(String, Value)>) -> Vec<Value> {
    rows.into_iter()
        .skip(SKIP)
        .take(LIMIT)
        .map(|(_, value)| value)
        .collect()
}

fn project(source: &BenchSource) -> Value {
    json!({
        "id":source.id,
        "payload":source.payload,
        "tags":source.tags,
    })
}

fn query() -> BoundQuery {
    BoundQuery {
        explain: ExplainMode::Execute,
        primary_alias: "r".into(),
        entity: EntityKind::Resource,
        relationship: None,
        valid_time: 0,
        snapshot: 0,
        predicates: Vec::new(),
        projections: vec!["id".into(), "payload".into(), "tags".into()],
        return_entity: false,
        output: ["id", "payload", "tags"]
            .into_iter()
            .map(|field| BoundProjection::Field {
                alias: "r".into(),
                field: field.into(),
            })
            .collect(),
        aggregate_count: false,
        order_by: Vec::new(),
        skip: SKIP,
        limit: LIMIT,
    }
}

fn sources() -> Vec<BenchSource> {
    (0..SOURCES)
        .map(|ordinal| {
            let permuted = ordinal * 4_051 % SOURCES;
            BenchSource {
                id: format!("resource-{permuted:08}"),
                payload: format!("{permuted:08}-{}", "x".repeat(375)),
                tags: (0..8)
                    .map(|tag| format!("tag-{tag:02}-{permuted:08}"))
                    .collect(),
            }
        })
        .collect()
}

fn walls(samples: &[Sample]) -> Vec<u64> {
    samples.iter().map(|sample| sample.wall_ns).collect()
}

fn arm_report(samples: &[Sample]) -> Value {
    let wall = walls(samples);
    let cpu = samples.iter().map(|sample| sample.cpu).collect::<Vec<_>>();
    json!({
        "wall":distribution(&wall),
        "thread_schedstat":thread_schedstat_report(&cpu),
        "retained_bytes":samples.iter().map(|sample| sample.retained_bytes).collect::<Vec<_>>(),
        "child_peak_bytes":samples.iter().map(|sample| sample.child_peak_bytes).collect::<Vec<_>>(),
        "process_peak_bytes":samples.iter().map(|sample| sample.process_peak_bytes).collect::<Vec<_>>(),
        "digest":samples.first().unwrap().digest,
    })
}

fn percentile(samples: &[u64], percent: usize) -> u64 {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    sorted[(sorted.len() * percent).div_ceil(100) - 1]
}
