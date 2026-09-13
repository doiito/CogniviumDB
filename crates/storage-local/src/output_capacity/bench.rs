use super::*;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, IoGovernorConfig};
use cognivium_testkit::benchmark::{
    self, ThreadSchedstat, command, current_thread_schedstat, distribution, paired_change_ci95,
    report_from_env, thread_schedstat_delta, thread_schedstat_report, write_report,
};
use serde_json::{Value, json};
use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::time::Instant;

const SAMPLES: usize = 30;
const ITERATIONS: usize = 128;
const FILE_MAXIMUM_BYTES: u64 = 1024 * 1024;
const MANIFEST_MAXIMUM_BYTES: u64 = 1024 * 1024;

#[derive(Debug)]
struct Sample {
    wall_ns: u64,
    cpu: ThreadSchedstat,
}

fn persistent_root() -> PathBuf {
    let root = PathBuf::from(
        std::env::var_os("COGNIVIUM_STORAGE_OUTPUT_CAPACITY_ROOT")
            .expect("persistent storage output capacity root required"),
    )
    .canonicalize()
    .expect("canonical storage output capacity root");
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()])
        .expect("storage output capacity root filesystem");
    assert!(!matches!(filesystem.as_str(), "tmpfs" | "ramfs"));
    root
}

fn measure(
    root: &Path,
    governor: &DeviceIoGovernor,
    output_files: usize,
    iterations: usize,
    governed: bool,
) -> Sample {
    let _context = IoContext::maintenance()
        .enter()
        .expect("maintenance context");
    std::thread::yield_now();
    let cpu_before = current_thread_schedstat().expect("schedstat before storage capacity batch");
    let started = Instant::now();
    for _ in 0..iterations {
        if governed {
            let counters = OutputCapacityCounters::default();
            let manifest = reserve_manifest(root, MANIFEST_MAXIMUM_BYTES, 1, governor, &counters)
                .expect("manifest capacity guard");
            for _ in 0..output_files {
                let file = reserve_file(root, FILE_MAXIMUM_BYTES, 1, governor, &counters)
                    .expect("file capacity permit");
                black_box(file.maximum_bytes());
                drop(file);
            }
            black_box(manifest.plan.requested_bytes);
            drop(manifest);
        } else {
            let filesystem = filesystem_capacity(root).expect("raw Manifest observation");
            let manifest = StorageOutputCapacityPlan::manifest(
                MANIFEST_MAXIMUM_BYTES,
                filesystem.allocation_unit_bytes,
            )
            .expect("raw Manifest plan");
            for _ in 0..output_files {
                let filesystem = filesystem_capacity(root).expect("raw file observation");
                let file = StorageOutputCapacityPlan::file(
                    FILE_MAXIMUM_BYTES,
                    filesystem.allocation_unit_bytes,
                )
                .expect("raw file plan");
                black_box(file.requested_bytes);
            }
            black_box(manifest.requested_bytes);
        }
    }
    let wall_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
    std::thread::yield_now();
    let cpu = thread_schedstat_delta(
        cpu_before,
        current_thread_schedstat().expect("schedstat after storage capacity batch"),
    )
    .expect("monotonic storage capacity schedstat");
    Sample { wall_ns, cpu }
}

fn normalize(sample: Sample, iterations: usize, outputs: usize) -> Sample {
    let observations = iterations
        .checked_mul(outputs + 1)
        .and_then(|value| u64::try_from(value).ok())
        .expect("normalization divisor");
    Sample {
        wall_ns: sample.wall_ns.div_ceil(observations).max(1),
        cpu: ThreadSchedstat {
            execution_ns: sample.cpu.execution_ns.div_ceil(observations).max(1),
            run_delay_ns: sample.cpu.run_delay_ns.div_ceil(observations),
            timeslices: sample.cpu.timeslices.div_ceil(observations),
        },
    }
}

fn percentile(values: &[u64], percentile: usize) -> u64 {
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    sorted[(sorted.len() * percentile).div_ceil(100) - 1]
}

#[test]
#[ignore = "requires persistent COGNIVIUM_STORAGE_OUTPUT_CAPACITY_ROOT and a new COGNIVIUM_STORAGE_OUTPUT_CAPACITY_REPORT"]
fn persistent_storage_output_capacity_admission_ab() {
    let root = persistent_root();
    let samples = std::env::var("COGNIVIUM_STORAGE_OUTPUT_CAPACITY_SAMPLES")
        .ok()
        .map(|value| value.parse::<usize>().expect("sample count"))
        .unwrap_or(SAMPLES);
    let iterations = std::env::var("COGNIVIUM_STORAGE_OUTPUT_CAPACITY_ITERATIONS")
        .ok()
        .map(|value| value.parse::<usize>().expect("iteration count"))
        .unwrap_or(ITERATIONS);
    assert!((2..=100).contains(&samples));
    assert!((16..=1_000_000).contains(&iterations));
    let source_status = command("git", &["status", "--porcelain"]).unwrap();
    let source_dirty = source_status
        .lines()
        .any(|line| !line.trim_end().ends_with(".gitignore"));
    let (file, mut environment) =
        report_from_env("COGNIVIUM_STORAGE_OUTPUT_CAPACITY_REPORT").unwrap();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    for _ in 0..128 {
        black_box(filesystem_capacity(&root).unwrap());
    }
    let io_before = benchmark::process_io_counters();
    let mut cases = Vec::new();
    let mut passed = true;
    for output_files in [1, 16, 128] {
        let mut raw_wall = Vec::with_capacity(samples);
        let mut governed_wall = Vec::with_capacity(samples);
        let mut raw_cpu = Vec::with_capacity(samples);
        let mut governed_cpu = Vec::with_capacity(samples);
        for ordinal in 0..samples {
            for governed in if ordinal % 2 == 0 {
                [true, false]
            } else {
                [false, true]
            } {
                let sample = normalize(
                    measure(&root, &governor, output_files, iterations, governed),
                    iterations,
                    output_files,
                );
                if governed {
                    governed_wall.push(sample.wall_ns);
                    governed_cpu.push(sample.cpu);
                } else {
                    raw_wall.push(sample.wall_ns);
                    raw_cpu.push(sample.cpu);
                }
            }
        }
        let raw_cpu_ns = raw_cpu
            .iter()
            .map(|sample| sample.execution_ns)
            .collect::<Vec<_>>();
        let governed_cpu_ns = governed_cpu
            .iter()
            .map(|sample| sample.execution_ns)
            .collect::<Vec<_>>();
        let wall_ratio = percentile(&governed_wall, 95) as f64 / percentile(&raw_wall, 95) as f64;
        let cpu_ratio =
            percentile(&governed_cpu_ns, 95) as f64 / percentile(&raw_cpu_ns, 95) as f64;
        let wall_pass = wall_ratio <= 4.0 && percentile(&governed_wall, 95) <= 50_000;
        let cpu_pass = cpu_ratio <= 4.0 && percentile(&governed_cpu_ns, 95) <= 50_000;
        passed &= wall_pass && cpu_pass;
        let filesystem = filesystem_capacity(&root).unwrap();
        cases.push(json!({
            "output_files":output_files,
            "observations_per_operation":output_files + 1,
            "manifest_plan":StorageOutputCapacityPlan::manifest(MANIFEST_MAXIMUM_BYTES, filesystem.allocation_unit_bytes).unwrap(),
            "file_plan":StorageOutputCapacityPlan::file(FILE_MAXIMUM_BYTES, filesystem.allocation_unit_bytes).unwrap(),
            "raw_plan_and_observation":{"wall":distribution(&raw_wall),"thread_cpu":thread_schedstat_report(&raw_cpu)},
            "governed_shared_reservation":{"wall":distribution(&governed_wall),"thread_cpu":thread_schedstat_report(&governed_cpu)},
            "relative_to_raw":{
                "wall_ci95":paired_change_ci95(&raw_wall,&governed_wall),
                "cpu_ci95":paired_change_ci95(&raw_cpu_ns,&governed_cpu_ns),
                "wall_p95_ratio":wall_ratio,
                "cpu_p95_ratio":cpu_ratio,
            },
            "gate":{"wall_pass":wall_pass,"cpu_pass":cpu_pass}
        }));
    }
    let io_after = benchmark::process_io_counters();
    let production_shape = samples >= SAMPLES && iterations >= ITERATIONS;
    let snapshot = governor.snapshot().unwrap();
    let admissions_per_iteration = (1 + 1) + (16 + 1) + (128 + 1);
    assert_eq!(snapshot.capacity.reserved_bytes, 0);
    assert_eq!(snapshot.capacity.rejections, 0);
    assert_eq!(
        snapshot.capacity.admissions,
        u64::try_from(samples * iterations * admissions_per_iteration).unwrap()
    );
    environment["benchmark_root"] = json!(root);
    environment["filesystem_capacity"] = json!(filesystem_capacity(&root).unwrap());
    environment["source_revision"] = json!(command("git", &["rev-parse", "HEAD"]).unwrap());
    environment["source_dirty_excluding_user_gitignore"] = json!(source_dirty);
    environment["excluded_user_worktree_paths"] = json!([".gitignore"]);
    environment["cpu_clock"] =
        json!("Linux /proc/thread-self/schedstat; synchronous calls run on measured thread");
    let process_io = match (io_before, io_after) {
        (Some(before), Some(after)) => json!({
            "physical_read_bytes":after.storage_bytes[0].saturating_sub(before.storage_bytes[0]),
            "physical_write_bytes":after.storage_bytes[1].saturating_sub(before.storage_bytes[1]),
            "read_calls":after.read_write_calls[0].saturating_sub(before.read_write_calls[0]),
            "write_calls":after.read_write_calls[1].saturating_sub(before.read_write_calls[1]),
        }),
        _ => Value::Null,
    };
    write_report(
        file,
        &json!({
            "schema":"cognivium.storage-output-capacity-admission-ab.v1",
            "environment":environment,
            "samples":samples,
            "iterations_per_sample":iterations,
            "reported_unit":"normalized nanoseconds per filesystem observation and capacity plan",
            "cases":cases,
            "device_snapshot":snapshot,
            "process_io":process_io,
            "gate":{"maximum_p95_ratio":4.0,"maximum_governed_p95_ns":50_000,"production_shape":production_shape,"passed":production_shape && passed},
            "scope":"one operation-long Manifest guard plus sequential per-file fresh observations and immediately released file permits; no payload files are written",
            "limitations":[
                "The persistent virtual ext4 device is not a certified physical HDD",
                "No Base or Run encoding, payload write, fsync, reopen, near-full state or foreground interference",
                "Process I/O counters do not expose statvfs device service or filesystem journal traffic",
                "Thirty adjacent pairs on one shared host are not independent host replication"
            ]
        }),
    )
    .unwrap();
    assert!(production_shape && passed);
}
