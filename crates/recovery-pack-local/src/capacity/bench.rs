use super::*;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, IoGovernorConfig};
use cognivium_testkit::benchmark::{
    self, ThreadSchedstat, command, current_thread_schedstat, distribution, paired_change_ci95,
    report_from_env, thread_schedstat_delta, thread_schedstat_report, write_report,
};
use serde_json::{Value, json};
use std::{hint::black_box, path::PathBuf, time::Instant};

const SAMPLES: usize = 30;
const ITERATIONS: usize = 128;
const GROWTHS_PER_OPERATION: usize = 1024;

#[derive(Debug, Clone, Copy)]
struct Shape {
    total_bytes: u64,
    write_bytes: u64,
}

impl Shape {
    const fn name(self) -> &'static str {
        match self.total_bytes {
            4_194_304 => "4mib-by-4kib",
            67_108_864 => "64mib-by-64kib",
            _ => "1gib-by-1mib",
        }
    }
}

const SHAPES: [Shape; 3] = [
    Shape {
        total_bytes: 4 * 1024 * 1024,
        write_bytes: 4 * 1024,
    },
    Shape {
        total_bytes: 64 * 1024 * 1024,
        write_bytes: 64 * 1024,
    },
    Shape {
        total_bytes: 1024 * 1024 * 1024,
        write_bytes: 1024 * 1024,
    },
];

#[derive(Debug)]
struct Sample {
    wall_ns: u64,
    cpu: ThreadSchedstat,
}

fn persistent_root() -> PathBuf {
    let root = PathBuf::from(
        std::env::var_os("COGNIVIUM_RECOVERY_PACK_CAPACITY_ROOT")
            .expect("persistent recovery pack capacity root required"),
    )
    .canonicalize()
    .expect("canonical recovery pack capacity root");
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()])
        .expect("recovery pack capacity root filesystem");
    assert!(!matches!(filesystem.as_str(), "tmpfs" | "ramfs"));
    root
}

fn measure(
    root: &std::path::Path,
    governor: &DeviceIoGovernor,
    counters: &RecoveryPackCapacityCounters,
    shape: Shape,
    iterations: usize,
    governed: bool,
) -> Sample {
    assert_eq!(shape.total_bytes / shape.write_bytes, 1024);
    let context = IoContext::maintenance();
    let _scope = context.enter().expect("maintenance context");
    std::thread::yield_now();
    let cpu_before = current_thread_schedstat().expect("schedstat before recovery capacity batch");
    let started = Instant::now();
    for _ in 0..iterations {
        let allocation_unit = if governed {
            let guard = reserve_namespace(
                root,
                1,
                RecoveryPackIo::unbounded(governor, context, None),
                Some(counters),
            )
            .expect("namespace capacity guard");
            let unit = guard.allocation_unit_bytes();
            black_box(&guard);
            unit
        } else {
            let filesystem = filesystem_capacity(root).expect("raw namespace observation");
            black_box(RecoveryPackNamespaceCapacityPlan::new().unwrap());
            filesystem.allocation_unit_bytes
        };
        let mut logical = 0_u64;
        for _ in 0..GROWTHS_PER_OPERATION {
            let plan =
                RecoveryPackGrowthCapacityPlan::new(logical, shape.write_bytes, allocation_unit)
                    .unwrap();
            if governed {
                let permit = reserve_growth(
                    root,
                    plan,
                    1,
                    RecoveryPackIo::unbounded(governor, context, None),
                    Some(counters),
                )
                .expect("governed growth capacity");
                black_box(permit.reserved_bytes());
                drop(permit);
            } else {
                let filesystem = filesystem_capacity(root).expect("raw growth observation");
                assert_eq!(filesystem.allocation_unit_bytes, allocation_unit);
                black_box(plan);
            }
            logical = logical.checked_add(shape.write_bytes).unwrap();
        }
        assert_eq!(logical, shape.total_bytes);
    }
    let wall_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
    std::thread::yield_now();
    let cpu = thread_schedstat_delta(
        cpu_before,
        current_thread_schedstat().expect("schedstat after recovery capacity batch"),
    )
    .expect("monotonic recovery capacity schedstat");
    Sample { wall_ns, cpu }
}

fn normalize(sample: Sample, iterations: usize) -> Sample {
    let observations = u64::try_from(iterations * (GROWTHS_PER_OPERATION + 1)).unwrap();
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
#[ignore = "requires persistent COGNIVIUM_RECOVERY_PACK_CAPACITY_ROOT and a new COGNIVIUM_RECOVERY_PACK_CAPACITY_REPORT"]
fn persistent_recovery_pack_output_capacity_admission_ab() {
    let root = persistent_root();
    let samples = std::env::var("COGNIVIUM_RECOVERY_PACK_CAPACITY_SAMPLES")
        .ok()
        .map(|value| value.parse::<usize>().expect("sample count"))
        .unwrap_or(SAMPLES);
    let iterations = std::env::var("COGNIVIUM_RECOVERY_PACK_CAPACITY_ITERATIONS")
        .ok()
        .map(|value| value.parse::<usize>().expect("iteration count"))
        .unwrap_or(ITERATIONS);
    assert!((2..=100).contains(&samples));
    assert!((16..=1_000_000).contains(&iterations));
    let source_status = command("git", &["status", "--porcelain"]).unwrap();
    let source_dirty = source_status
        .lines()
        .any(|line| !line.trim_end().ends_with(".gitignore"));
    assert!(
        !source_dirty,
        "benchmark implementation source must be clean"
    );
    let (file, mut environment) =
        report_from_env("COGNIVIUM_RECOVERY_PACK_CAPACITY_REPORT").unwrap();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let counters = RecoveryPackCapacityCounters::default();
    for _ in 0..128 {
        black_box(filesystem_capacity(&root).unwrap());
    }
    let io_before = benchmark::process_io_counters();
    let mut cases = Vec::new();
    let mut passed = true;
    for shape in SHAPES {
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
                    measure(&root, &governor, &counters, shape, iterations, governed),
                    iterations,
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
            "shape":shape.name(),
            "logical_total_bytes":shape.total_bytes,
            "write_bytes":shape.write_bytes,
            "growths_per_operation":GROWTHS_PER_OPERATION,
            "namespace_plan":RecoveryPackNamespaceCapacityPlan::new().unwrap(),
            "growth_plan_at_zero":RecoveryPackGrowthCapacityPlan::new(0, shape.write_bytes, filesystem.allocation_unit_bytes).unwrap(),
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
    let capacity_snapshot = counters.snapshot();
    let operations = u64::try_from(samples * iterations * SHAPES.len()).unwrap();
    assert_eq!(snapshot.capacity.reserved_bytes, 0);
    assert_eq!(snapshot.capacity.rejections, 0);
    assert_eq!(capacity_snapshot.namespace_admissions, operations);
    assert_eq!(
        capacity_snapshot.growth_admissions,
        operations * GROWTHS_PER_OPERATION as u64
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
            "schema":"cognivium.recovery-pack-output-capacity-admission-ab.v1",
            "environment":environment,
            "samples":samples,
            "iterations_per_sample":iterations,
            "reported_unit":"normalized nanoseconds per fresh filesystem observation and capacity plan; governed arm adds shared permit",
            "cases":cases,
            "recovery_pack_capacity_snapshot":capacity_snapshot,
            "device_snapshot":snapshot,
            "process_io":process_io,
            "gate":{"maximum_p95_ratio":4.0,"maximum_governed_p95_ns":50_000,"production_shape":production_shape,"passed":production_shape && passed},
            "scope":"one namespace guard and 1,024 sequential allocation-growth admissions per operation on a persistent filesystem; no payload files are written",
            "limitations":[
                "The persistent virtual ext4 device is not a certified physical HDD",
                "No recovery-pack encode, payload write, delayed-allocation visibility, fsync, reopen, near-full state or foreground interference",
                "Process I/O counters do not expose statvfs device service or filesystem journal traffic",
                "Thirty adjacent pairs on one shared host are not independent host replication"
            ]
        }),
    )
    .unwrap();
    assert!(production_shape && passed);
}
