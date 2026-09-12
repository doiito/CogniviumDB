#![cfg(not(feature = "fault-injection"))]
//! Opt-in actual default-library I/O, not the unit-test split-write fault encoder.
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, IoGovernorConfig, filesystem_available_bytes,
    stream_io::metadata_result_operation,
};
use cognivium_testkit::benchmark::{
    self, ThreadSchedstat, current_thread_schedstat, distribution, paired_change_ci95,
    thread_schedstat_delta, thread_schedstat_report,
};
use cognivium_testkit::wal_fixture::legacy_database;
use cognivium_wal::{OpenMode, SegmentedWal, WalConfig, inspect};
use serde_json::{Value, json};
use std::{
    fs::{self, File, OpenOptions},
    hint::black_box,
    io::Write,
    path::{Path, PathBuf},
    time::Instant,
};

const SAMPLES: usize = 30;
const APPENDS: u64 = 16;
const CAPACITY_ITERATIONS: usize = 2_048;

#[derive(Default)]
struct Measurements {
    ns: Vec<u64>,
    storage_bytes: Vec<Option<[u64; 2]>>,
    read_write_calls: Vec<Option<[u64; 2]>>,
}
impl Measurements {
    fn measure<T>(&mut self, operation: impl FnOnce() -> T) -> T {
        let before = benchmark::process_io_counters();
        let start = Instant::now();
        let result = operation();
        self.ns.push(start.elapsed().as_nanos().try_into().unwrap());
        let after = benchmark::process_io_counters();
        self.storage_bytes
            .push(before.zip(after).map(|(before, after)| {
                [
                    after.storage_bytes[0] - before.storage_bytes[0],
                    after.storage_bytes[1] - before.storage_bytes[1],
                ]
            }));
        self.read_write_calls
            .push(before.zip(after).map(|(before, after)| {
                [
                    after.read_write_calls[0] - before.read_write_calls[0],
                    after.read_write_calls[1] - before.read_write_calls[1],
                ]
            }));
        result
    }
    fn report(&self) -> Value {
        json!({"latency":distribution(&self.ns), "proc_io_storage_bytes_read_write":self.storage_bytes,
            "proc_io_read_write_calls":self.read_write_calls})
    }
}

fn three_write_append(file: &mut File, sequence: u64, payload: &[u8]) {
    // Independent v2 three-write baseline; same checksum policy, sequence and strict sync.
    let mut header = [0_u8; 32];
    header[..4].copy_from_slice(b"CGWL");
    header[4..6].copy_from_slice(&2_u16.to_le_bytes());
    header[8..16].copy_from_slice(&(payload.len() as u64).to_le_bytes());
    header[16..20].copy_from_slice(&cognivium_common::checksum::hash(payload).to_le_bytes());
    header[20..28].copy_from_slice(&sequence.to_le_bytes());
    let crc = cognivium_common::checksum::hash(&header[..28]);
    header[28..32].copy_from_slice(&crc.to_le_bytes());
    file.write_all(&header).unwrap();
    file.write_all(payload).unwrap();
    file.write_all(b"COMMIT!!").unwrap();
    file.sync_data().unwrap();
}

fn append_case(parent: &Path, length: usize) -> Value {
    let payload: Vec<_> = (0..length).map(|i| (i * 37) as u8).collect();
    let mut old = Measurements::default();
    let mut new = Measurements::default();
    for sample in 0..SAMPLES {
        let directory = tempfile::tempdir_in(parent).unwrap();
        let old_path = directory.path().join("old.log");
        let mut old_file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&old_path)
            .unwrap();
        old_file.sync_all().unwrap();
        File::open(directory.path()).unwrap().sync_all().unwrap();
        let db_path = directory.path().join("new");
        let (mut wal, _) = SegmentedWal::open(&db_path, 64 * 1024 * 1024).unwrap();
        for new_first in [sample % 2 == 0, sample % 2 != 0] {
            if new_first {
                new.measure(|| {
                    for seq in 1..=APPENDS {
                        wal.append(seq, &payload).unwrap();
                    }
                });
            } else {
                old.measure(|| {
                    for seq in 1..=APPENDS {
                        three_write_append(&mut old_file, seq, &payload);
                    }
                });
            }
        }
        assert_eq!(wal.head(), APPENDS);
        assert_eq!(
            fs::read(old_path).unwrap(),
            fs::read(wal.current_path()).unwrap()
        );
        assert!(
            inspect(&db_path, &WalConfig::default())
                .unwrap()
                .frames
                .iter()
                .all(|frame| frame.payload == payload)
        );
    }
    json!({"payload_bytes":length, "appends_per_sample":APPENDS,
        "v2_three_write_and_sync":old.report(), "v2_vectored_fenced_append":new.report(),
        "paired_relative_change_ci95":paired_change_ci95(&old.ns, &new.ns),
        "frame_version":2, "encoded_frame_bytes":length+40, "extra_bytes_vs_v1_per_frame":12,
        "scope":"v2 baseline excludes admission and health bookkeeping; identical bytes and one sync_data per frame; file initialization and verification outside timing; not the historical v1 report"})
}

fn rotation_case(parent: &Path, length: usize, legacy: bool) -> Value {
    let payload = vec![7; length];
    let mut rotation = Measurements::default();
    let mut open = Measurements::default();
    let mut verify = Measurements::default();
    for sample in 0..SAMPLES {
        let directory = tempfile::tempdir_in(parent).unwrap();
        let config = WalConfig {
            segment_bytes: length as u64,
            ..Default::default()
        };
        if legacy {
            legacy_database(directory.path(), &[], &[&payload]).unwrap();
        }
        let (mut wal, _) = SegmentedWal::open_with_config(
            directory.path(),
            config.clone(),
            if legacy {
                OpenMode::Existing
            } else {
                OpenMode::InitializeEmpty
            },
        )
        .unwrap();
        if !legacy {
            wal.append(1, &payload).unwrap();
        }
        assert!(wal.manifest().sealed.is_empty());
        rotation.measure(|| wal.append(2, &[3; 4096]).unwrap());
        assert_eq!(wal.manifest().sealed.len(), 1);
        drop(wal);
        for open_first in [sample % 2 == 0, sample % 2 != 0] {
            if open_first {
                let (wal, frames) = open.measure(|| {
                    SegmentedWal::open_with_config(
                        directory.path(),
                        config.clone(),
                        OpenMode::Existing,
                    )
                    .unwrap()
                });
                assert_eq!(wal.head(), 2);
                assert_eq!(frames[0].payload, payload);
                assert_eq!(frames[1].payload, vec![3; 4096]);
                drop(wal);
            } else {
                let inspection = verify.measure(|| inspect(directory.path(), &config).unwrap());
                assert_eq!(inspection.recovered_head, 2);
                assert_eq!(inspection.frames[0].payload, payload);
                assert_eq!(inspection.frames[1].payload, vec![3; 4096]);
            }
        }
    }
    json!({"sealed_frame_payload_bytes":length, "segment_target_bytes":length,
        "sealed_frame_version":if legacy {1} else {2}, "current_frame_version":2,
        "operation":if legacy {"legacy_cutover_and_append"} else {"v2_rotation_and_append"},
        "tail_frame_payload_bytes":4096, "operations_per_sample":1,
        "rotation_and_next_append":rotation.report(), "reopen_with_recovery_sync":open.report(),
        "readonly_verify":verify.report(),
        "scope":"one sealed frame plus one current frame; open and verify have different durability contracts, not an A/B speedup; legacy fixture construction (independent scalar CRC) is outside timing; no tail repair; warmed OS cache"})
}

#[test]
#[ignore = "requires a new COGNIVIUM_WAL_BENCH_REPORT on persistent media"]
fn wal_durable_io_cost() {
    let (file, mut environment) = benchmark::report_from_env("COGNIVIUM_WAL_BENCH_REPORT").unwrap();
    let path = std::path::PathBuf::from(std::env::var("COGNIVIUM_WAL_BENCH_REPORT").unwrap());
    let parent = path.parent().unwrap().canonicalize().unwrap();
    environment["cache_state"] = json!(
        "OS warmed by creation/verification; each pair uses newly initialized files; no cache eviction"
    );
    let source = benchmark::command("git", &["rev-parse", "HEAD"]).unwrap();
    let dirty = !benchmark::command("git", &["status", "--porcelain"])
        .unwrap()
        .is_empty();
    let append: Vec<_> = [128, 4096, 65536]
        .into_iter()
        .map(|length| append_case(&parent, length))
        .collect();
    let rotation: Vec<_> = [65536, 1024 * 1024]
        .into_iter()
        .flat_map(|length| {
            [false, true]
                .into_iter()
                .map(move |legacy| (length, legacy))
        })
        .map(|(length, legacy)| rotation_case(&parent, length, legacy))
        .collect();
    benchmark::write_report(file, &json!({"schema":"cognivium.wal-durable-io-cost.v2",
        "source_commit":source, "source_dirty":dirty, "environment":environment, "samples":SAMPLES,
        "build":"production-profile integration test, actual default-feature WAL library; no fault hooks; test harness unwind, deployed binaries abort",
        "checksum":cognivium_common::checksum::process_kernel().info(),
        "syscall_scope":"Linux process syscr/syscw include observation reads and any test-harness I/O; not fsync counts, per-device requests or exclusive per-function accounting",
        "append":append, "maintenance":rotation,
        "limitations":["Virtual persistent disk is not certified physical HDD", "No concurrent maintenance, cold-cache or power-cut result", "proc_io is process accounting, not per-device I/O or physical write amplification", "30 adjacent samples on one shared host are not independent host replication"]})).unwrap();
}

#[derive(Debug)]
struct CapacitySample {
    wall_ns: u64,
    cpu: ThreadSchedstat,
}

fn measure_capacity_arm(
    root: &Path,
    governor: &DeviceIoGovernor,
    iterations: usize,
    governed: bool,
) -> CapacitySample {
    std::thread::yield_now();
    let cpu_before = current_thread_schedstat().expect("schedstat before capacity batch");
    let started = Instant::now();
    for _ in 0..iterations {
        let available = if governed {
            metadata_result_operation(governor, IoContext::commit_recovery(), || {
                filesystem_available_bytes(root)
            })
            .expect("governed filesystem observation")
        } else {
            filesystem_available_bytes(root).expect("raw filesystem observation")
        };
        if governed {
            let permit = governor
                .reserve_capacity(available, 4096, 1)
                .expect("capacity reservation");
            black_box(permit.reserved_bytes());
            drop(permit);
        } else {
            black_box(available);
        }
    }
    let wall_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
    std::thread::yield_now();
    let cpu = thread_schedstat_delta(
        cpu_before,
        current_thread_schedstat().expect("schedstat after capacity batch"),
    )
    .expect("monotonic schedstat");
    CapacitySample { wall_ns, cpu }
}

fn normalized_capacity_sample(sample: CapacitySample, iterations: usize) -> CapacitySample {
    let divisor = iterations as u64;
    CapacitySample {
        wall_ns: sample.wall_ns.div_ceil(divisor).max(1),
        cpu: ThreadSchedstat {
            execution_ns: sample.cpu.execution_ns.div_ceil(divisor).max(1),
            run_delay_ns: sample.cpu.run_delay_ns.div_ceil(divisor),
            timeslices: sample.cpu.timeslices.div_ceil(divisor),
        },
    }
}

fn percentile(samples: &[u64], percent: usize) -> u64 {
    let mut values = samples.to_vec();
    values.sort_unstable();
    values[(values.len() * percent).div_ceil(100) - 1]
}

fn capacity_root() -> PathBuf {
    let root = PathBuf::from(
        std::env::var_os("COGNIVIUM_WAL_CAPACITY_ROOT")
            .expect("persistent capacity benchmark root required"),
    )
    .canonicalize()
    .expect("canonical capacity root");
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = benchmark::command("stat", &["-f", "--format=%T", root.to_str().unwrap()])
        .expect("capacity root filesystem");
    assert!(!matches!(filesystem.as_str(), "tmpfs" | "ramfs"));
    root
}

#[test]
#[ignore = "requires persistent COGNIVIUM_WAL_CAPACITY_ROOT and a new COGNIVIUM_WAL_CAPACITY_REPORT"]
fn wal_capacity_admission_cost() {
    let root = capacity_root();
    let samples = std::env::var("COGNIVIUM_WAL_CAPACITY_SAMPLES")
        .ok()
        .map(|value| value.parse::<usize>().expect("sample count is usize"))
        .unwrap_or(SAMPLES);
    let iterations = std::env::var("COGNIVIUM_WAL_CAPACITY_ITERATIONS")
        .ok()
        .map(|value| value.parse::<usize>().expect("iteration count is usize"))
        .unwrap_or(CAPACITY_ITERATIONS);
    assert!((2..=100).contains(&samples));
    assert!((64..=1_000_000).contains(&iterations));
    let source_status = benchmark::command("git", &["status", "--porcelain"]).unwrap();
    let source_dirty = source_status
        .lines()
        .any(|line| !line.trim_end().ends_with(".gitignore"));
    let (file, mut environment) =
        benchmark::report_from_env("COGNIVIUM_WAL_CAPACITY_REPORT").unwrap();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    for _ in 0..128 {
        black_box(filesystem_available_bytes(&root).unwrap());
    }
    let io_before = benchmark::process_io_counters();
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
            let sample = normalized_capacity_sample(
                measure_capacity_arm(&root, &governor, iterations, governed),
                iterations,
            );
            assert!(sample.cpu.execution_ns > 0);
            if governed {
                governed_wall.push(sample.wall_ns);
                governed_cpu.push(sample.cpu);
            } else {
                raw_wall.push(sample.wall_ns);
                raw_cpu.push(sample.cpu);
            }
        }
    }
    let io_after = benchmark::process_io_counters();
    let raw_cpu_ns = raw_cpu
        .iter()
        .map(|sample| sample.execution_ns)
        .collect::<Vec<_>>();
    let governed_cpu_ns = governed_cpu
        .iter()
        .map(|sample| sample.execution_ns)
        .collect::<Vec<_>>();
    let production_shape = samples >= SAMPLES && iterations >= CAPACITY_ITERATIONS;
    let wall_ratio = percentile(&governed_wall, 95) as f64 / percentile(&raw_wall, 95) as f64;
    let cpu_ratio = percentile(&governed_cpu_ns, 95) as f64 / percentile(&raw_cpu_ns, 95) as f64;
    let wall_pass = wall_ratio <= 4.0 && percentile(&governed_wall, 95) <= 50_000;
    let cpu_pass = cpu_ratio <= 4.0 && percentile(&governed_cpu_ns, 95) <= 50_000;
    let snapshot = governor.snapshot().unwrap();
    assert_eq!(snapshot.capacity.reserved_bytes, 0);
    assert_eq!(snapshot.capacity.rejections, 0);
    assert_eq!(
        snapshot.capacity.admissions,
        u64::try_from(samples.checked_mul(iterations).unwrap()).unwrap()
    );
    environment["benchmark_root"] = json!(root);
    environment["source_revision"] =
        json!(benchmark::command("git", &["rev-parse", "HEAD"]).unwrap());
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
    benchmark::write_report(
        file,
        &json!({
            "schema":"cognivium.wal-capacity-admission-ab.v1",
            "environment":environment,
            "samples":samples,
            "iterations_per_sample":iterations,
            "reported_unit":"normalized nanoseconds per observation/admission",
            "raw_statvfs_observation":{
                "wall":distribution(&raw_wall),
                "thread_cpu":thread_schedstat_report(&raw_cpu),
            },
            "governed_observation_and_raii_reservation":{
                "wall":distribution(&governed_wall),
                "thread_cpu":thread_schedstat_report(&governed_cpu),
                "device_snapshot":snapshot,
            },
            "relative_to_raw_observation":{
                "wall_ci95":paired_change_ci95(&raw_wall,&governed_wall),
                "cpu_ci95":paired_change_ci95(&raw_cpu_ns,&governed_cpu_ns),
                "wall_p95_ratio":wall_ratio,
                "cpu_p95_ratio":cpu_ratio,
            },
            "process_io":process_io,
            "gate":{
                "maximum_p95_ratio":4.0,
                "maximum_governed_p95_ns":50_000,
                "production_shape":production_shape,
                "wall_pass":wall_pass,
                "cpu_pass":cpu_pass,
                "passed":production_shape && wall_pass && cpu_pass,
            },
            "scope":"warm filesystem capacity metadata observation plus shared governor metadata accounting and immediately released 4096-byte RAII reservation; no WAL write or fsync",
            "limitations":[
                "The persistent virtual ext4 device is not a certified physical HDD",
                "No cache eviction, near-full filesystem, concurrent ungoverned writer or front-end workload",
                "Process I/O counters do not expose statvfs device service or filesystem journal traffic",
                "Thirty adjacent pairs on one shared host are not independent host replication"
            ]
        }),
    )
    .unwrap();
    assert!(production_shape && wall_pass && cpu_pass);
}
