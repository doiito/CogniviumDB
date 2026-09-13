use super::*;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, IoGovernorConfig};
use cognivium_testkit::benchmark::{
    self, ThreadSchedstat, command, current_thread_schedstat, distribution, paired_change_ci95,
    report_from_env, thread_schedstat_delta, thread_schedstat_report, write_report,
};
use serde_json::{Value, json};
use std::{collections::BTreeSet, hint::black_box, path::PathBuf, time::Instant};

const SAMPLES: usize = 30;

#[derive(Debug)]
struct Sample {
    wall_ns: u64,
    cpu: ThreadSchedstat,
}

fn persistent_root() -> PathBuf {
    let root = PathBuf::from(
        std::env::var_os("COGNIVIUM_WAL_NAMESPACE_ROOT")
            .expect("persistent WAL namespace root required"),
    )
    .canonicalize()
    .expect("canonical WAL namespace root");
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()])
        .expect("WAL namespace filesystem");
    assert!(!matches!(filesystem.as_str(), "tmpfs" | "ramfs"));
    assert_eq!(
        fs::read_dir(&root).unwrap().count(),
        0,
        "root must be empty"
    );
    root
}

fn prepare(root: &Path, entries: usize) -> PathBuf {
    let directory = root.join(format!("entries-{entries}"));
    fs::create_dir(&directory).unwrap();
    for id in 1..=entries {
        fs::write(files::segment_path(&directory, id as u64), []).unwrap();
    }
    File::open(&directory).unwrap().sync_all().unwrap();
    directory
}

fn raw_inventory(directory: &Path, maximum: usize) -> Inventory {
    let mut entries = 0_usize;
    let mut ids = BTreeSet::new();
    let mut initialization_only = true;
    for entry in fs::read_dir(directory).unwrap() {
        let entry = entry.unwrap();
        entries = entries.checked_add(1).unwrap();
        assert!(entries <= maximum);
        validate_regular_name(&entry).unwrap();
        let name = entry_name(&entry).unwrap();
        match classify(&name).unwrap() {
            EntryKind::Segment(id) => {
                ids.insert(id);
                if id != 1 || entry.metadata().unwrap().len() != 0 {
                    initialization_only = false;
                }
            }
            EntryKind::Manifest | EntryKind::Temporary => {}
            EntryKind::Unknown => panic!("unexpected fixture entry"),
        }
    }
    Inventory {
        entries,
        segment_count: ids.len(),
        maximum_segment_id: ids.last().copied().unwrap_or(0),
        initialization_only,
    }
}

fn measure(
    directory: &Path,
    config: &WalConfig,
    governor: &DeviceIoGovernor,
    counters: &WalNamespaceCounters,
    governed: bool,
) -> Sample {
    let context = IoContext::maintenance();
    let _scope = context.enter().unwrap();
    std::thread::yield_now();
    let cpu_before = current_thread_schedstat().unwrap();
    let started = Instant::now();
    let found = if governed {
        inventory(
            directory,
            config,
            InventoryMode::Strict,
            governor,
            context,
            counters,
        )
        .unwrap()
    } else {
        raw_inventory(directory, config.max_directory_entries)
    };
    black_box((found.entries, found.segment_count, found.maximum_segment_id));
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
#[ignore = "requires persistent empty COGNIVIUM_WAL_NAMESPACE_ROOT and a new COGNIVIUM_WAL_NAMESPACE_REPORT"]
fn persistent_wal_namespace_streaming_ab() {
    let root = persistent_root();
    let samples = std::env::var("COGNIVIUM_WAL_NAMESPACE_SAMPLES")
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
    let (file, mut environment) = report_from_env("COGNIVIUM_WAL_NAMESPACE_REPORT").unwrap();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let counters = WalNamespaceCounters::default();
    let mut cases = Vec::new();
    let mut passed = true;
    for entries in [64_usize, 4096, 65_536] {
        let directory = prepare(&root, entries);
        let config = WalConfig {
            max_directory_entries: entries,
            max_sealed_segments: entries.saturating_sub(3).max(1),
            ..Default::default()
        };
        config.validate().unwrap();
        for _ in 0..2 {
            black_box(raw_inventory(&directory, config.max_directory_entries));
            black_box(
                inventory(
                    &directory,
                    &config,
                    InventoryMode::Strict,
                    &governor,
                    IoContext::maintenance(),
                    &counters,
                )
                .unwrap(),
            );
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
                let sample = measure(&directory, &config, &governor, &counters, governed);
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
        let ratio_limit = if entries == 64 { 5.0 } else { 2.0 };
        let raw_state_upper_bytes = entries.checked_mul(64).unwrap();
        let governed_state_upper_bytes = 4096_usize;
        let memory_reduction =
            1.0 - governed_state_upper_bytes as f64 / raw_state_upper_bytes as f64;
        let wall_pass = wall_ratio <= ratio_limit;
        let cpu_pass = cpu_ratio <= ratio_limit;
        let memory_pass = entries < 4096 || memory_reduction >= 0.95;
        passed &= wall_pass && cpu_pass && memory_pass;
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
            "entries":entries,
            "expected_next_id":entries + 1,
            "raw_btree_state_upper_bytes":raw_state_upper_bytes,
            "governed_streaming_state_upper_bytes":governed_state_upper_bytes,
            "modeled_memory_reduction":memory_reduction,
            "process_io":process_io,
            "raw":{"wall":distribution(&raw_wall),"thread_cpu":thread_schedstat_report(&raw_cpu)},
            "governed":{"wall":distribution(&governed_wall),"thread_cpu":thread_schedstat_report(&governed_cpu)},
            "relative_to_raw":{
                "wall_ci95":paired_change_ci95(&raw_wall,&governed_wall),
                "cpu_ci95":paired_change_ci95(&raw_cpu_ns,&governed_cpu_ns),
                "wall_p95_ratio":wall_ratio,
                "cpu_p95_ratio":cpu_ratio,
            },
            "gate":{"ratio_limit":ratio_limit,"wall_pass":wall_pass,"cpu_pass":cpu_pass,"memory_pass":memory_pass}
        }));
    }
    let production_shape = samples >= SAMPLES;
    let snapshot = governor.snapshot().unwrap();
    let namespace = counters.snapshot();
    assert_eq!(snapshot.inflight_operations, 0);
    assert_eq!(snapshot.inflight_bytes, 0);
    assert_eq!(namespace.inventory_scan_passes, ((samples + 2) * 3) as u64);
    environment["benchmark_root"] = json!(root);
    environment["source_revision"] = json!(command("git", &["rev-parse", "HEAD"]).unwrap());
    environment["source_dirty_excluding_user_gitignore"] = json!(source_dirty);
    environment["excluded_user_worktree_paths"] = json!([".gitignore"]);
    write_report(file, &json!({
        "schema":"cognivium.wal-namespace-streaming-ab.v1",
        "environment":environment,
        "samples":samples,
        "cases":cases,
        "namespace_snapshot":namespace,
        "device_snapshot":snapshot,
        "gate":{"production_shape":production_shape,"passed":production_shape && passed},
        "scope":"warm persistent-directory WAL inventory; governed arm replaces the retained B-tree with an O(1) fold and 64-entry metadata scheduling quanta",
        "limitations":[
            "Modeled algorithm-state bounds are conservative formulas, not process RSS or allocator telemetry",
            "The persistent virtual ext4 device is not a certified physical HDD",
            "No cold-cache, WAL payload, reconcile mutation, rotation, retention, fsync or foreground interference",
            "Thirty adjacent pairs on one shared host are not independent host replication"
        ]
    })).unwrap();
    assert!(production_shape && passed);
}
