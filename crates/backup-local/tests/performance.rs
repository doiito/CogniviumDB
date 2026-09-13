//! Opt-in component costs, not a database RTO or physical-HDD certification.
use cognivium_backup_local::{
    BackupCapacityPlan, BackupLimits, BackupPlan, BackupSource, publish, verify,
};
use cognivium_common::{
    Digest,
    stream_io::{blake3_copy_exact, blake3_read_exact},
};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, IoGovernorConfig, filesystem_capacity,
    stream_io::metadata_result_operation,
};
use cognivium_testkit::benchmark::{
    self, ThreadSchedstat, command, current_thread_schedstat, distribution, paired_change_ci95,
    process_io_counters, report_from_env, thread_schedstat_delta, thread_schedstat_report,
    write_report,
};
use serde_json::{Value, json};
use std::{
    fs::{self, File, OpenOptions},
    hint::black_box,
    io::{Seek, SeekFrom},
    path::{Path, PathBuf},
    time::Instant,
};

const CAPACITY_SAMPLES: usize = 30;
const CAPACITY_ITERATIONS: usize = 256;

fn measured(work: impl FnOnce()) -> (u64, Value) {
    let before = process_io_counters();
    let start = Instant::now();
    work();
    let elapsed = start.elapsed().as_nanos().try_into().unwrap();
    let counters = before.zip(process_io_counters()).map(|(a,b)| json!({
        "storage_bytes":[b.storage_bytes[0].saturating_sub(a.storage_bytes[0]),b.storage_bytes[1].saturating_sub(a.storage_bytes[1])],
        "read_write_calls":[b.read_write_calls[0].saturating_sub(a.read_write_calls[0]),b.read_write_calls[1].saturating_sub(a.read_write_calls[1])]
    }));
    (elapsed, json!(counters))
}

fn copy_files(
    source: &Path,
    destination: &Path,
    count: usize,
    bytes: u64,
    expected: &Digest,
    streaming: bool,
) {
    for index in 0..count {
        let target = destination.join(format!("file-{index}"));
        if streaming {
            let mut input = File::open(source).unwrap();
            let mut output = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(target)
                .unwrap();
            let copied = blake3_copy_exact(&mut input, &mut output, bytes).unwrap();
            assert_eq!(&copied.digest, expected);
            output.sync_all().unwrap();
            output.seek(SeekFrom::Start(0)).unwrap();
            assert_eq!(blake3_read_exact(&mut output, bytes).unwrap(), *expected);
        } else {
            assert_eq!(fs::copy(source, &target).unwrap(), bytes);
            OpenOptions::new()
                .write(true)
                .open(&target)
                .unwrap()
                .sync_all()
                .unwrap();
            let target_bytes = fs::read(target).unwrap();
            assert_eq!(target_bytes.len() as u64, bytes);
            assert_eq!(Digest::blake3(&target_bytes), *expected);
        }
    }
}

#[test]
#[ignore = "requires COGNIVIUM_BACKUP_REPORT and persistent storage; 30 paired samples"]
fn backup_bounded_copy_and_durable_publication_cost() {
    let (report, mut environment) = report_from_env("COGNIVIUM_BACKUP_REPORT").unwrap();
    let source_commit = command("git", &["rev-parse", "HEAD"]).unwrap();
    let source_dirty = !command("git", &["status", "--porcelain"])
        .unwrap()
        .is_empty();
    environment["cache_state"] =
        json!("warm OS cache, no eviction; not physical HDD certification");
    let report_path = std::path::PathBuf::from(std::env::var("COGNIVIUM_BACKUP_REPORT").unwrap());
    let root = tempfile::tempdir_in(report_path.parent().unwrap()).unwrap();
    let mut cases = Vec::new();
    for (name, count, length) in [
        ("one-1m", 1, 1024 * 1024),
        ("many-4k", 16, 4096),
        ("one-16m", 1, 16 * 1024 * 1024),
    ] {
        let data: Vec<_> = (0..length).map(|i| (i * 17) as u8).collect();
        let digest = Digest::blake3(&data);
        let source = root.path().join(format!("source-{name}"));
        fs::write(&source, &data).unwrap();
        File::open(&source).unwrap().sync_all().unwrap();
        File::open(root.path()).unwrap().sync_all().unwrap();
        drop(data);
        let mut old = Vec::new();
        let mut new = Vec::new();
        let mut old_io = Vec::new();
        let mut new_io = Vec::new();
        let mut publication = Vec::new();
        let mut publication_io = Vec::new();
        let mut verification = Vec::new();
        let mut verification_io = Vec::new();
        for sample in 0..30 {
            for streaming in if sample % 2 == 0 {
                [false, true]
            } else {
                [true, false]
            } {
                let output = root.path().join(format!("{name}-{sample}-{streaming}"));
                fs::create_dir(&output).unwrap();
                let (elapsed, io) = measured(|| {
                    copy_files(&source, &output, count, length as u64, &digest, streaming)
                });
                if streaming {
                    new.push(elapsed);
                    new_io.push(io);
                } else {
                    old.push(elapsed);
                    old_io.push(io);
                }
            }
            let output = root.path().join(format!("{name}-{sample}-published"));
            let mut plan = BackupPlan::new(BackupLimits::default()).unwrap();
            for index in 0..count {
                plan.add(
                    format!("data/file-{index}"),
                    BackupSource {
                        source: source.clone(),
                        bytes: length as u64,
                        expected_digest: Some(digest.clone()),
                    },
                )
                .unwrap();
            }
            let (elapsed, io) = measured(|| {
                publish(plan, &output, 7, 1, |_| Ok(())).unwrap();
            });
            publication.push(elapsed);
            publication_io.push(io);
            let (elapsed, io) = measured(|| {
                let result = verify(&output, &BackupLimits::default()).unwrap();
                assert_eq!(result.bytes, (count * length) as u64);
            });
            verification.push(elapsed);
            verification_io.push(io);
        }
        cases.push(json!({"name":name,"files":count,"bytes_per_file":length,
            "baseline_copy_sync_readback":distribution(&old),"stream_copy_sync_readback":distribution(&new),
            "paired_mean_change_ci95":paired_change_ci95(&old,&new),"baseline_io":old_io,"stream_io":new_io,
            "publication":distribution(&publication),"publication_io":publication_io,
            "file_integrity_verify":distribution(&verification),"verification_io":verification_io,
            "baseline_payload_buffer_bytes":length,"stream_scratch_bytes":65536}));
    }
    write_report(report, &json!({"schema":"cognivium.backup-bounded-cost.v1","source_commit":source_commit,
        "source_dirty":source_dirty,"environment":environment,"cases":cases,
        "contract":"component baseline copy+sync+whole-file target hash; streaming adds source proof and bounded target readback; same file bytes and sync calls, different copy paths. Full publisher measured separately including namespace barriers but no Engine/WAL validator. Not an end-to-end backup RTO; no per-device IO or process peak RSS claim."})).unwrap();
}

#[derive(Debug)]
struct CapacitySample {
    wall_ns: u64,
    cpu: ThreadSchedstat,
}

fn capacity_root() -> PathBuf {
    let root = PathBuf::from(
        std::env::var_os("COGNIVIUM_BACKUP_CAPACITY_ROOT")
            .expect("persistent backup capacity root required"),
    )
    .canonicalize()
    .expect("canonical backup capacity root");
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()])
        .expect("backup capacity root filesystem");
    assert!(!matches!(filesystem.as_str(), "tmpfs" | "ramfs"));
    root
}

fn measure_capacity_arm(
    root: &Path,
    governor: &DeviceIoGovernor,
    source_bytes: &[u64],
    directory_count: usize,
    manifest_bytes: usize,
    iterations: usize,
    governed: bool,
) -> CapacitySample {
    std::thread::yield_now();
    let cpu_before = current_thread_schedstat().expect("schedstat before backup capacity batch");
    let started = Instant::now();
    for _ in 0..iterations {
        let filesystem = if governed {
            metadata_result_operation(governor, IoContext::bulk(), || filesystem_capacity(root))
                .expect("governed backup filesystem observation")
        } else {
            filesystem_capacity(root).expect("raw backup filesystem observation")
        };
        let plan = BackupCapacityPlan::new(
            source_bytes.iter().copied(),
            directory_count,
            manifest_bytes,
            filesystem.allocation_unit_bytes,
        )
        .expect("backup capacity plan");
        if governed {
            let permit = governor
                .reserve_capacity(filesystem.available_bytes, plan.requested_bytes, 1)
                .expect("backup capacity reservation");
            black_box(permit.reserved_bytes());
            drop(permit);
        } else {
            black_box(plan.requested_bytes);
        }
    }
    let wall_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
    std::thread::yield_now();
    let cpu = thread_schedstat_delta(
        cpu_before,
        current_thread_schedstat().expect("schedstat after backup capacity batch"),
    )
    .expect("monotonic backup capacity schedstat");
    CapacitySample { wall_ns, cpu }
}

fn normalize_capacity(sample: CapacitySample, iterations: usize) -> CapacitySample {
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

#[test]
#[ignore = "requires persistent COGNIVIUM_BACKUP_CAPACITY_ROOT and a new COGNIVIUM_BACKUP_CAPACITY_REPORT"]
fn backup_capacity_admission_cost() {
    let root = capacity_root();
    let samples = std::env::var("COGNIVIUM_BACKUP_CAPACITY_SAMPLES")
        .ok()
        .map(|value| value.parse::<usize>().expect("sample count is usize"))
        .unwrap_or(CAPACITY_SAMPLES);
    let iterations = std::env::var("COGNIVIUM_BACKUP_CAPACITY_ITERATIONS")
        .ok()
        .map(|value| value.parse::<usize>().expect("iteration count is usize"))
        .unwrap_or(CAPACITY_ITERATIONS);
    assert!((2..=100).contains(&samples));
    assert!((16..=1_000_000).contains(&iterations));
    let source_status = command("git", &["status", "--porcelain"]).unwrap();
    let source_dirty = source_status
        .lines()
        .any(|line| !line.trim_end().ends_with(".gitignore"));
    let (file, mut environment) = report_from_env("COGNIVIUM_BACKUP_CAPACITY_REPORT").unwrap();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    for _ in 0..128 {
        black_box(filesystem_capacity(&root).unwrap());
    }
    let io_before = benchmark::process_io_counters();
    let mut cases = Vec::new();
    let mut passed = true;
    for (name, source_bytes, directory_count, manifest_bytes) in [
        ("one-1m", vec![1024 * 1024], 1, 512),
        ("sixteen-4k", vec![4096; 16], 4, 4096),
        ("thousand-tiny", vec![256; 1024], 64, 256 * 1024),
    ] {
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
                let sample = normalize_capacity(
                    measure_capacity_arm(
                        &root,
                        &governor,
                        &source_bytes,
                        directory_count,
                        manifest_bytes,
                        iterations,
                        governed,
                    ),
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
        let plan = BackupCapacityPlan::new(
            source_bytes.iter().copied(),
            directory_count,
            manifest_bytes,
            filesystem.allocation_unit_bytes,
        )
        .unwrap();
        cases.push(json!({
            "name":name,
            "source_files":source_bytes.len(),
            "source_bytes":source_bytes.iter().sum::<u64>(),
            "directory_count":directory_count,
            "manifest_bytes":manifest_bytes,
            "capacity_plan":plan,
            "raw_shape_preflight":{"wall":distribution(&raw_wall),"thread_cpu":thread_schedstat_report(&raw_cpu)},
            "governed_preflight_and_raii":{"wall":distribution(&governed_wall),"thread_cpu":thread_schedstat_report(&governed_cpu)},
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
    let production_shape = samples >= CAPACITY_SAMPLES && iterations >= CAPACITY_ITERATIONS;
    let snapshot = governor.snapshot().unwrap();
    assert_eq!(snapshot.capacity.reserved_bytes, 0);
    assert_eq!(snapshot.capacity.rejections, 0);
    assert_eq!(
        snapshot.capacity.admissions,
        u64::try_from(3_usize * samples * iterations).unwrap()
    );
    let filesystem = filesystem_capacity(&root).unwrap();
    environment["benchmark_root"] = json!(root);
    environment["filesystem_capacity"] = json!(filesystem);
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
            "schema":"cognivium.backup-capacity-admission-ab.v1",
            "environment":environment,
            "samples":samples,
            "iterations_per_sample":iterations,
            "reported_unit":"normalized nanoseconds per capacity plan and observation",
            "cases":cases,
            "device_snapshot":snapshot,
            "process_io":process_io,
            "gate":{
                "maximum_p95_ratio":4.0,
                "maximum_governed_p95_ns":50_000,
                "production_shape":production_shape,
                "passed":production_shape && passed,
            },
            "scope":"backup destination allocation-unit plan plus warm filesystem observation; governed arm adds Bulk metadata accounting and immediately released shared capacity permit",
            "limitations":[
                "The persistent virtual ext4 device is not a certified physical HDD",
                "No backup payload copy, fsync, readback, near-full state or foreground interference",
                "Process I/O counters do not expose statvfs device service or filesystem journal traffic",
                "Thirty adjacent pairs on one shared host are not independent host replication"
            ]
        }),
    )
    .unwrap();
    assert!(production_shape && passed);
}
