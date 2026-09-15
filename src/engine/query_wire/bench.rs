use std::hint::black_box;
use std::path::PathBuf;
use std::time::Instant;

use cognivium_common::{Digest, SharedMemoryBudget};
use cognivium_testkit::benchmark::{
    command, current_thread_schedstat, distribution, paired_change_ci95, report_from_env,
    thread_schedstat_delta, thread_schedstat_report, write_report,
};
use serde::Serialize;
use serde_json::{Value, json};

use super::QueryWireMemory;

const SAMPLES: usize = 30;
const ROWS: usize = 4_096;
const PAYLOAD_BYTES: usize = 384;
const BUDGET_BYTES: usize = 512 * 1024 * 1024;
const MAX_P95_RELATIVE: f64 = 2.75;
const MAX_P95_OVERHEAD_NS_PER_ENCODED_BYTE: u64 = 10;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BenchResponse {
    mode: &'static str,
    snapshot_seq: u64,
    valid_time: i64,
    rows: Vec<BenchRow>,
    plan: BenchPlan,
}

#[derive(Serialize)]
struct BenchRow {
    id: String,
    payload: String,
    tags: Vec<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BenchPlan {
    plan_digest: &'static str,
    physical_plan_digest: &'static str,
    operators: [&'static str; 3],
    estimated_rows: usize,
    actual_rows: usize,
    degraded: bool,
}

#[derive(Clone, Copy)]
enum Arm {
    Direct,
    Governed,
}

#[derive(Serialize)]
struct Sample {
    wall_ns: u64,
    cpu: cognivium_testkit::benchmark::ThreadSchedstat,
    encoded_bytes: usize,
    retained_bytes: usize,
    child_peak_bytes: usize,
    process_peak_bytes: usize,
    digest: String,
}

#[test]
#[ignore = "requires persistent COGNIVIUM_QUERY_WIRE_MEMORY_ROOT and a new COGNIVIUM_QUERY_WIRE_MEMORY_REPORT"]
fn persistent_query_wire_memory_governance_ab() {
    let root = PathBuf::from(std::env::var("COGNIVIUM_QUERY_WIRE_MEMORY_ROOT").unwrap());
    let root = root.canonicalize().unwrap();
    let report = PathBuf::from(std::env::var("COGNIVIUM_QUERY_WIRE_MEMORY_REPORT").unwrap());
    let report_parent = report.parent().unwrap().canonicalize().unwrap();
    assert_eq!(
        root, report_parent,
        "data and report must share one directory"
    );
    let (report_file, environment) = report_from_env("COGNIVIUM_QUERY_WIRE_MEMORY_REPORT").unwrap();

    let response = response();
    let parent = SharedMemoryBudget::new(BUDGET_BYTES);
    let memory = QueryWireMemory::new(parent.child(BUDGET_BYTES));
    let direct_warm = run(Arm::Direct, &response, &memory, &parent);
    let governed_warm = run(Arm::Governed, &response, &memory, &parent);
    assert_eq!(direct_warm.digest, governed_warm.digest);

    let mut direct = Vec::with_capacity(SAMPLES);
    let mut governed = Vec::with_capacity(SAMPLES);
    for pair in 0..SAMPLES {
        let arms = if pair % 2 == 0 {
            [Arm::Direct, Arm::Governed]
        } else {
            [Arm::Governed, Arm::Direct]
        };
        for arm in arms {
            let sample = run(arm, &response, &memory, &parent);
            assert_eq!(sample.digest, direct_warm.digest);
            match arm {
                Arm::Direct => direct.push(sample),
                Arm::Governed => governed.push(sample),
            }
        }
    }
    assert_eq!(direct.len(), SAMPLES);
    assert_eq!(governed.len(), SAMPLES);
    assert!(governed.iter().all(|sample| {
        sample.retained_bytes >= sample.encoded_bytes
            && sample.child_peak_bytes >= sample.retained_bytes
            && sample.process_peak_bytes >= sample.child_peak_bytes
    }));

    let direct_wall = walls(&direct);
    let governed_wall = walls(&governed);
    let direct_p95 = percentile(&direct_wall, 95);
    let governed_p95 = percentile(&governed_wall, 95);
    let encoded_bytes = governed[0].encoded_bytes;
    let p95_relative = governed_p95 as f64 / direct_p95 as f64;
    let p95_overhead_per_encoded_byte = governed_p95
        .saturating_sub(direct_p95)
        .div_ceil(u64::try_from(encoded_bytes).unwrap());
    let performance_passed = p95_relative <= MAX_P95_RELATIVE
        && p95_overhead_per_encoded_byte <= MAX_P95_OVERHEAD_NS_PER_ENCODED_BYTE;
    let report = json!({
        "schema":"cognivium-query-wire-memory-ab-v1",
        "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
        "environment":environment,
        "configuration":{
            "rows":ROWS,
            "payload_bytes_per_row":PAYLOAD_BYTES,
            "samples_per_arm":SAMPLES,
            "budget_bytes":BUDGET_BYTES,
            "allocation_multiplier":2,
            "owner_policy_bytes":256,
        },
        "alternating_paired_order":true,
        "timed_scope":"CPU-resident JSON serialization and contiguous output allocation; governed includes exact counting pass, checked upper-bound admission, fixed-buffer encoding and reservation shrink",
        "excluded_scope":"database query execution, storage I/O, HTTP framing, socket/TLS buffers, response transfer, digest, owner drop, report I/O and environment collection",
        "certification":{
            "persistent_non_tmpfs_report":true,
            "wire_digest_equal":true,
            "release_to_zero_checked_each_sample":true,
            "performance_status":if performance_passed {"passed"} else {"rejected"},
            "p95_relative":p95_relative,
            "p95_overhead_ns_per_encoded_byte":p95_overhead_per_encoded_byte,
            "maximum_p95_relative":MAX_P95_RELATIVE,
            "maximum_p95_overhead_ns_per_encoded_byte":MAX_P95_OVERHEAD_NS_PER_ENCODED_BYTE,
            "physical_hdd_certified":false,
            "benchmark_native_x86_64":cfg!(target_arch = "x86_64"),
            "benchmark_native_aarch64":cfg!(target_arch = "aarch64"),
        },
        "governed_relative_to_direct_ci95":paired_change_ci95(&direct_wall, &governed_wall),
        "arms":{
            "direct":arm_report(&direct),
            "governed":arm_report(&governed),
        },
    });
    write_report(report_file, &report).unwrap();
    assert!(
        performance_passed,
        "query wire memory performance gate rejected"
    );
}

fn run(
    arm: Arm,
    response: &BenchResponse,
    memory: &QueryWireMemory,
    parent: &SharedMemoryBudget,
) -> Sample {
    assert_eq!(memory.snapshot().memory.used, 0);
    assert_eq!(parent.usage().used, 0);
    let before_cpu = current_thread_schedstat().unwrap();
    let started = Instant::now();
    let bytes = match arm {
        Arm::Direct => bytes::Bytes::from(serde_json::to_vec(black_box(response)).unwrap()),
        Arm::Governed => memory.encode(black_box(response)).unwrap(),
    };
    let wall_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
    let cpu = thread_schedstat_delta(before_cpu, current_thread_schedstat().unwrap()).unwrap();
    let encoded_bytes = bytes.len();
    let digest = Digest::blake3(black_box(bytes.as_ref())).value;
    let (retained_bytes, child_peak_bytes, process_peak_bytes) = match arm {
        Arm::Direct => (0, 0, 0),
        Arm::Governed => {
            let child = memory.snapshot().memory;
            let process = parent.usage();
            (child.used, child.peak, process.peak)
        }
    };
    drop(bytes);
    assert_eq!(memory.snapshot().memory.used, 0);
    assert_eq!(parent.usage().used, 0);
    Sample {
        wall_ns,
        cpu,
        encoded_bytes,
        retained_bytes,
        child_peak_bytes,
        process_peak_bytes,
        digest,
    }
}

fn response() -> BenchResponse {
    BenchResponse {
        mode: "execute",
        snapshot_seq: 42,
        valid_time: 1_789_000_000_000,
        rows: (0..ROWS)
            .map(|ordinal| BenchRow {
                id: format!("resource-{ordinal:08}"),
                payload: format!("{ordinal:08}-{}", "x".repeat(PAYLOAD_BYTES - 9)),
                tags: (0..8)
                    .map(|tag| format!("tag-{tag:02}-{ordinal:08}"))
                    .collect(),
            })
            .collect(),
        plan: BenchPlan {
            plan_digest: "blake3:logical",
            physical_plan_digest: "blake3:physical",
            operators: ["scan", "project", "limit"],
            estimated_rows: ROWS,
            actual_rows: ROWS,
            degraded: false,
        },
    }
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
        "encoded_bytes":samples.iter().map(|sample| sample.encoded_bytes).collect::<Vec<_>>(),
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
