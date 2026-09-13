use super::*;
use crate::{
    DEFAULT_RECOVERY_MEMORY_HARD_BYTES,
    frame::{self, FrameContext, FrameVersion, MARKER},
};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, IoGovernorConfig, stream_io::GovernedReader,
};
use cognivium_testkit::benchmark::{
    self, ThreadSchedstat, command, current_thread_schedstat, distribution, paired_change_ci95,
    report_from_env, thread_schedstat_delta, thread_schedstat_report, write_report,
};
use serde_json::{Value, json};
use std::{
    fs::{self, File},
    hint::black_box,
    io::{BufReader, Write},
    path::{Path, PathBuf},
    time::Instant,
};

const SAMPLES: usize = 30;

#[derive(Debug)]
struct Sample {
    wall_ns: u64,
    cpu: ThreadSchedstat,
}

fn persistent_root() -> PathBuf {
    let root = PathBuf::from(
        std::env::var_os("COGNIVIUM_WAL_RECOVERY_MEMORY_ROOT")
            .expect("persistent WAL recovery-memory root required"),
    )
    .canonicalize()
    .expect("canonical WAL recovery-memory root");
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()])
        .expect("WAL recovery-memory filesystem");
    assert!(!matches!(filesystem.as_str(), "tmpfs" | "ramfs"));
    assert_eq!(
        fs::read_dir(&root).unwrap().count(),
        0,
        "root must be empty"
    );
    root
}

fn prepare(root: &Path, payload_bytes: usize, frames: u64) -> (PathBuf, u64) {
    let path = root.join(format!("payload-{payload_bytes}.wal"));
    let mut file = File::create(&path).unwrap();
    let payload = vec![0x5a; payload_bytes];
    for sequence in 1..=frames {
        file.write_all(&frame::header(sequence, &payload).unwrap())
            .unwrap();
        file.write_all(&payload).unwrap();
        file.write_all(&MARKER).unwrap();
    }
    file.sync_all().unwrap();
    let bytes = file.metadata().unwrap().len();
    (path, bytes)
}

fn measure(
    path: &Path,
    file_bytes: u64,
    frames: u64,
    governor: &DeviceIoGovernor,
    memory: &WalRecoveryMemory,
    governed: bool,
) -> Sample {
    let context = IoContext::maintenance();
    let _scope = context.enter().unwrap();
    std::thread::yield_now();
    let cpu_before = current_thread_schedstat().unwrap();
    let started = Instant::now();
    let file = File::open(path).unwrap();
    let reader = GovernedReader::new(file, governor.clone(), context);
    let _reader_memory = governed.then(|| memory.reserve_reader_buffer().unwrap());
    let mut reader = BufReader::with_capacity(READER_BUFFER_BYTES, reader);
    let mut observed = 0_u64;
    let mut visitor = |frame: crate::RecoveredFrame| {
        observed = observed.checked_add(1).unwrap();
        black_box((
            frame.commit_seq,
            frame.payload.first(),
            frame.payload.last(),
        ));
        Ok(())
    };
    let (recovered, valid_bytes) = if governed {
        frame::visit(
            &mut reader,
            FrameContext {
                segment_id: 1,
                version: FrameVersion::Checksummed,
                first_commit_seq: 1,
            },
            file_bytes,
            false,
            memory,
            &mut visitor,
        )
    } else {
        frame::visit_unaccounted(
            &mut reader,
            FrameContext {
                segment_id: 1,
                version: FrameVersion::Checksummed,
                first_commit_seq: 1,
            },
            file_bytes,
            false,
            &mut visitor,
        )
    }
    .unwrap();
    assert_eq!(
        (recovered, observed, valid_bytes),
        (frames, frames, file_bytes)
    );
    let wall_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
    std::thread::yield_now();
    let cpu = thread_schedstat_delta(cpu_before, current_thread_schedstat().unwrap()).unwrap();
    Sample { wall_ns, cpu }
}

fn percentile(values: &[u64], percentile: usize) -> u64 {
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    sorted[(sorted.len() * percentile).div_ceil(100) - 1]
}

#[test]
#[ignore = "requires persistent empty COGNIVIUM_WAL_RECOVERY_MEMORY_ROOT and a new COGNIVIUM_WAL_RECOVERY_MEMORY_REPORT"]
fn persistent_wal_recovery_memory_ab() {
    let root = persistent_root();
    let samples = std::env::var("COGNIVIUM_WAL_RECOVERY_MEMORY_SAMPLES")
        .ok()
        .map(|value| value.parse::<usize>().unwrap())
        .unwrap_or(SAMPLES);
    assert!((30..=100).contains(&samples));
    let source_status = command("git", &["status", "--porcelain"]).unwrap();
    let source_dirty = source_status
        .lines()
        .any(|line| !line.trim_end().ends_with(".gitignore"));
    assert!(
        !source_dirty,
        "benchmark implementation source must be clean"
    );
    let (file, mut environment) = report_from_env("COGNIVIUM_WAL_RECOVERY_MEMORY_REPORT").unwrap();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let mut cases = Vec::new();
    let mut passed = true;
    for (payload_bytes, frames, ratio_limit) in [
        (128_usize, 8_192_u64, 1.5_f64),
        (4_096, 4_096, 1.2),
        (65_536, 256, 1.1),
        (1_048_576, 16, 1.1),
    ] {
        let (path, file_bytes) = prepare(&root, payload_bytes, frames);
        let memory = WalRecoveryMemory::standalone(DEFAULT_RECOVERY_MEMORY_HARD_BYTES);
        for _ in 0..2 {
            black_box(measure(
                &path, file_bytes, frames, &governor, &memory, false,
            ));
            black_box(measure(&path, file_bytes, frames, &governor, &memory, true));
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
                let sample = measure(&path, file_bytes, frames, &governor, &memory, governed);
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
            .map(|value| value.execution_ns)
            .collect::<Vec<_>>();
        let governed_cpu_ns = governed_cpu
            .iter()
            .map(|value| value.execution_ns)
            .collect::<Vec<_>>();
        let wall_ratio = percentile(&governed_wall, 95) as f64 / percentile(&raw_wall, 95) as f64;
        let cpu_ratio =
            percentile(&governed_cpu_ns, 95) as f64 / percentile(&raw_cpu_ns, 95) as f64;
        let snapshot = memory.snapshot();
        let expected_frame_request = frame_charge_bytes(payload_bytes).unwrap();
        let expected_peak = reader_charge_bytes()
            .unwrap()
            .checked_add(expected_frame_request)
            .unwrap();
        let accounting_pass = snapshot.memory.used == 0
            && snapshot.memory.peak == expected_peak
            && snapshot.maximum_frame_request_bytes == expected_frame_request
            && snapshot.frame_admissions_total == frames * (samples as u64 + 2)
            && snapshot.frames_delivered_total == snapshot.frame_admissions_total
            && snapshot.reader_admissions_total == samples as u64 + 2
            && snapshot.rejections_total == 0
            && snapshot.allocation_failures_total == 0;
        let wall_pass = wall_ratio <= ratio_limit;
        let cpu_pass = cpu_ratio <= ratio_limit;
        passed &= accounting_pass && wall_pass && cpu_pass;
        let process_io = match (io_before, benchmark::process_io_counters()) {
            (Some(before), Some(after)) => json!({
                "physical_read_bytes":after.storage_bytes[0].saturating_sub(before.storage_bytes[0]),
                "physical_write_bytes":after.storage_bytes[1].saturating_sub(before.storage_bytes[1]),
                "read_calls":after.read_write_calls[0].saturating_sub(before.read_write_calls[0]),
                "write_calls":after.read_write_calls[1].saturating_sub(before.read_write_calls[1]),
            }),
            _ => Value::Null,
        };
        cases.push(json!({
            "payload_bytes":payload_bytes,
            "frames_per_traversal":frames,
            "file_bytes":file_bytes,
            "process_io":process_io,
            "raw":{"wall":distribution(&raw_wall),"thread_cpu":thread_schedstat_report(&raw_cpu)},
            "governed":{"wall":distribution(&governed_wall),"thread_cpu":thread_schedstat_report(&governed_cpu)},
            "recovery_memory":snapshot,
            "relative_to_raw":{
                "wall_ci95":paired_change_ci95(&raw_wall,&governed_wall),
                "cpu_ci95":paired_change_ci95(&raw_cpu_ns,&governed_cpu_ns),
                "wall_p95_ratio":wall_ratio,
                "cpu_p95_ratio":cpu_ratio,
            },
            "gate":{"ratio_limit":ratio_limit,"accounting_pass":accounting_pass,"wall_pass":wall_pass,"cpu_pass":cpu_pass}
        }));
    }
    let production_shape = samples >= SAMPLES;
    let device = governor.snapshot().unwrap();
    assert_eq!(device.inflight_operations, 0);
    assert_eq!(device.inflight_bytes, 0);
    environment["benchmark_root"] = json!(root);
    environment["source_revision"] = json!(command("git", &["rev-parse", "HEAD"]).unwrap());
    environment["source_dirty_excluding_user_gitignore"] = json!(source_dirty);
    environment["excluded_user_worktree_paths"] = json!([".gitignore"]);
    write_report(file, &json!({
        "schema":"cognivium.wal-recovery-memory-ab.v1",
        "environment":environment,
        "samples":samples,
        "cases":cases,
        "device_snapshot":device,
        "gate":{"production_shape":production_shape,"passed":production_shape && passed},
        "scope":"warm persistent-file WAL v2 frame traversal; governed arm adds one parented reader reservation per traversal and one ownership reservation per delivered frame",
        "limitations":[
            "The unaccounted arm is test-only and uses the same decoder, CRC, buffered reader and device governor",
            "The persistent virtual ext4 device is not a certified physical HDD",
            "Modeled allocation ownership is not allocator RSS or cgroup memory telemetry",
            "Buffered reads may prefetch later frame bytes before that frame's reservation decision",
            "No cold-cache, tail repair, multi-segment, Engine State decode, foreground interference or host replication"
        ]
    })).unwrap();
    assert!(production_shape && passed);
}
