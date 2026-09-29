//! Opt-in resident TTL-directory selection A/B with a persistent report path.
use std::hint::black_box;

use cognivium_testkit::benchmark::{
    ThreadSchedstat, command, current_thread_schedstat, distribution, paired_change_ci95,
    process_io_counters, report_from_env, thread_schedstat_delta, thread_schedstat_report,
    write_report,
};
use serde_json::json;

use super::*;

const TENANT: &str = "memory-ttl-benchmark";
const DEFAULT_RECORDS: usize = 100_000;
const DEFAULT_SAMPLES: usize = 30;
const DEFAULT_SCAN_ITERATIONS: usize = 4;
const DEFAULT_DIRECTORY_WORK: usize = 4_096;
const BATCH_SIZES: [usize; 4] = [1, 16, 128, 1_000];
const CUTOFF: i64 = 106;

#[derive(Debug, Clone, PartialEq, Eq)]
struct SelectionIdentity {
    candidates: Vec<(i64, String, u64)>,
    has_more: bool,
}

#[derive(Debug)]
struct TimedSelection {
    wall_ns: u64,
    cpu: ThreadSchedstat,
    identity: SelectionIdentity,
}

#[test]
#[ignore = "requires persistent COGNIVIUM_MEMORY_TTL_ROOT and a new COGNIVIUM_MEMORY_TTL_REPORT"]
fn persistent_memory_ttl_directory_scan_ab() {
    let root = persistent_root();
    let source_status = command("git", &["status", "--porcelain"]).unwrap();
    let source_dirty = source_status
        .lines()
        .any(|line| !line.trim_end().ends_with(".gitignore"));
    let (report_file, mut environment) =
        report_from_env("COGNIVIUM_MEMORY_TTL_REPORT").expect("new report path required");
    let records = bounded_env(
        "COGNIVIUM_MEMORY_TTL_RECORDS",
        DEFAULT_RECORDS,
        10_000,
        1_000_000,
    );
    let samples = bounded_env("COGNIVIUM_MEMORY_TTL_SAMPLES", DEFAULT_SAMPLES, 2, 100);
    let scan_iterations = bounded_env(
        "COGNIVIUM_MEMORY_TTL_SCAN_ITERATIONS",
        DEFAULT_SCAN_ITERATIONS,
        1,
        1_000,
    );
    let directory_work = bounded_env(
        "COGNIVIUM_MEMORY_TTL_DIRECTORY_WORK",
        DEFAULT_DIRECTORY_WORK,
        1,
        1_000_000,
    );
    let directory = tempfile::tempdir_in(&root).expect("create persistent benchmark database");
    let db =
        Database::open(DatabaseConfig::new(directory.path())).expect("open benchmark database");
    let fixture_started = Instant::now();
    install_fixture(&db, records);
    let fixture_ns = elapsed_ns(fixture_started);
    let expected_expired = records.div_ceil(10);
    assert_eq!(
        db.state.read().unwrap().resource.memory_expirations.len(),
        records
    );

    let io_before = process_io_counters();
    let mut cases = Vec::with_capacity(BATCH_SIZES.len());
    for batch_size in BATCH_SIZES {
        let directory_iterations = directory_work.div_ceil(batch_size).max(4);
        let directory_oracle = select_directory(&db, batch_size);
        let scan_oracle = select_scan(&db, batch_size);
        assert_eq!(directory_oracle, scan_oracle);
        assert_eq!(
            directory_oracle.candidates.len(),
            batch_size.min(expected_expired)
        );
        for _ in 0..3 {
            assert_eq!(select_directory(&db, batch_size), directory_oracle);
            assert_eq!(select_scan(&db, batch_size), directory_oracle);
        }

        let mut scan_wall = Vec::with_capacity(samples);
        let mut directory_wall = Vec::with_capacity(samples);
        let mut scan_cpu = Vec::with_capacity(samples);
        let mut directory_cpu = Vec::with_capacity(samples);
        for ordinal in 0..samples {
            for directory_first in if ordinal % 2 == 0 {
                [true, false]
            } else {
                [false, true]
            } {
                let arm_iterations = if directory_first {
                    directory_iterations
                } else {
                    scan_iterations
                };
                let sample = timed_selection(&db, batch_size, arm_iterations, directory_first);
                assert_eq!(sample.identity, directory_oracle);
                assert!(
                    sample.cpu.execution_ns > 0,
                    "selection timing batch did not cross schedstat resolution"
                );
                let normalized_wall = sample.wall_ns.div_ceil(arm_iterations as u64).max(1);
                let normalized_cpu = normalize_schedstat(sample.cpu, arm_iterations);
                if directory_first {
                    directory_wall.push(normalized_wall);
                    directory_cpu.push(normalized_cpu);
                } else {
                    scan_wall.push(normalized_wall);
                    scan_cpu.push(normalized_cpu);
                }
            }
        }
        assert!(scan_cpu.iter().all(|sample| sample.execution_ns > 0));
        assert!(directory_cpu.iter().all(|sample| sample.execution_ns > 0));
        let scan_cpu_ns = scan_cpu
            .iter()
            .map(|sample| sample.execution_ns)
            .collect::<Vec<_>>();
        let directory_cpu_ns = directory_cpu
            .iter()
            .map(|sample| sample.execution_ns)
            .collect::<Vec<_>>();
        let production_shape = records >= DEFAULT_RECORDS
            && samples >= DEFAULT_SAMPLES
            && scan_iterations >= DEFAULT_SCAN_ITERATIONS
            && directory_work >= DEFAULT_DIRECTORY_WORK;
        let wall_pass =
            percentile(&directory_wall, 95).saturating_mul(5) <= percentile(&scan_wall, 95);
        let cpu_pass =
            percentile(&directory_cpu_ns, 95).saturating_mul(5) <= percentile(&scan_cpu_ns, 95);
        cases.push(json!({
            "batch_size":batch_size,
            "scan_iterations_per_sample":scan_iterations,
            "directory_iterations_per_sample":directory_iterations,
            "reported_unit":"normalized nanoseconds per selection; each arm uses a clock-resolution batch",
            "materialized_candidates_per_iteration":directory_oracle.candidates.len(),
            "has_more":directory_oracle.has_more,
            "result_digest":selection_digest(&directory_oracle),
            "full_scan":{
                "wall":distribution(&scan_wall),
                "thread_cpu":thread_schedstat_report(&scan_cpu),
            },
            "expiry_directory":{
                "wall":distribution(&directory_wall),
                "thread_cpu":thread_schedstat_report(&directory_cpu),
            },
            "directory_relative_to_scan":{
                "wall_ci95":paired_change_ci95(&scan_wall,&directory_wall),
                "cpu_ci95":paired_change_ci95(&scan_cpu_ns,&directory_cpu_ns),
                "wall_p95_ratio":percentile(&directory_wall,95) as f64 / percentile(&scan_wall,95) as f64,
                "cpu_p95_ratio":percentile(&directory_cpu_ns,95) as f64 / percentile(&scan_cpu_ns,95) as f64,
            },
            "gate":{
                "required_minimum_p95_speedup":5.0,
                "production_shape":production_shape,
                "wall_pass":wall_pass,
                "cpu_pass":cpu_pass,
                "criteria_pass":wall_pass && cpu_pass,
                "passed":production_shape && wall_pass && cpu_pass,
            },
        }));
    }
    let io_after = process_io_counters();
    let process_io = io_delta(io_before, io_after);
    environment["benchmark_root"] = json!(root);
    environment["source_revision"] =
        json!(command("git", &["rev-parse", "HEAD"]).unwrap_or_else(|_| "unknown".into()));
    environment["source_dirty_excluding_user_gitignore"] = json!(source_dirty);
    environment["excluded_user_worktree_paths"] = json!([".gitignore"]);
    environment["crc32"] = json!(cognivium_common::checksum::process_kernel().info());
    environment["cpu_clock"] = json!(
        "Linux /proc/thread-self/schedstat; synchronous selection executes on the measured thread"
    );
    environment["cache_state"] =
        json!("warm resident authority and expiry directory; no privileged cache eviction");
    let all_cases_criteria_pass = cases
        .iter()
        .all(|case| case["gate"]["criteria_pass"].as_bool() == Some(true));
    let production_shape = records >= DEFAULT_RECORDS
        && samples >= DEFAULT_SAMPLES
        && scan_iterations >= DEFAULT_SCAN_ITERATIONS
        && directory_work >= DEFAULT_DIRECTORY_WORK;
    let report = json!({
        "schema":"cognivium-memory-ttl-selection-ab-v1",
        "environment":environment,
        "fixture":{
            "records":records,
            "expired_records":expected_expired,
            "expired_fraction":expected_expired as f64 / records as f64,
            "tenants":1,
            "expiry_pattern":"10% expired across seven expiry timestamps; 90% future",
            "fixture_install_ns":fixture_ns,
            "fixture_install":"test-only resident authority load; WAL and ingestion fsync deliberately excluded",
        },
        "paired_samples":samples,
        "measurement_batching":{
            "scan_iterations_per_sample":scan_iterations,
            "directory_work_target":directory_work,
            "normalization":"ceil(total wall or CPU nanoseconds / arm iterations)",
            "reason":"both arms must exceed Linux schedstat update resolution; scheduler yields bracket the CPU snapshots but are outside wall scope; differing batches introduce amortization and are reported explicitly",
        },
        "cases":cases,
        "process_io_during_timed_matrix":process_io,
        "gate":{
            "production_shape":production_shape,
            "all_cases_criteria_pass":all_cases_criteria_pass,
            "passed":production_shape && all_cases_criteria_pass,
        },
        "oracle":"every warm-up and timed result exactly matches full HashMap scan, sort and truncation",
        "scope":"candidate selection only; durable per-item WAL sync is intentionally not mixed into the algorithm A/B",
        "limitations":[
            "persistent virtual storage hosts the report and database namespace but timed candidate selection is resident CPU work",
            "this is not physical HDD latency, cold-cache, durable tombstone throughput or frontend interference evidence",
            "single tenant and 10% expiry shape; 0/1/90%, 1000-tenant and one-million-record matrices remain open",
            "native ARM64 and physical HDD cold/warm gates remain open",
        ],
    });
    write_report(report_file, &report).expect("write TTL benchmark report");
    assert!(
        all_cases_criteria_pass,
        "TTL directory selection performance criteria failed"
    );
    println!("MEMORY TTL SELECTION BENCH PASS: {records} records, {samples} paired samples");
}

fn install_fixture(db: &Database, records: usize) {
    let mut state = db.state.write().expect("write benchmark fixture");
    for ordinal in 0..records {
        let expired = ordinal % 10 == 0;
        let expires_at = if expired {
            100 + i64::try_from(ordinal % 7).unwrap()
        } else {
            i64::MAX
        };
        let record = MemoryRecord {
            id: format!("memory-{ordinal:08}"),
            tenant_id: TENANT.into(),
            kind: MemoryKind::Working,
            agent_id: "agent-benchmark".into(),
            content: json!({"ordinal":ordinal}),
            text: String::new(),
            source_digest: None,
            provenance_ids: Vec::new(),
            event_time: None,
            expires_at: Some(expires_at),
            version: 1,
            system_from: u64::try_from(ordinal).unwrap().saturating_add(1),
            system_to: None,
            deleted: false,
            derivation: None,
        };
        memory_ttl::apply_expiration_transition(&mut state, &record);
        state.resource.memories.insert(record.id.clone(), record);
    }
    state.commit_seq = u64::try_from(records).unwrap();
    memory_ttl::verify_expiration_projection(&state).expect("fixture projection equivalence");
}

fn timed_selection(
    db: &Database,
    batch_size: usize,
    iterations: usize,
    directory: bool,
) -> TimedSelection {
    std::thread::yield_now();
    let cpu_before = current_thread_schedstat().expect("read schedstat before selection");
    let started = Instant::now();
    let mut identity = None;
    for _ in 0..iterations {
        let selected = if directory {
            select_directory(db, batch_size)
        } else {
            select_scan(db, batch_size)
        };
        black_box(&selected);
        identity = Some(selected);
    }
    let wall_ns = elapsed_ns(started).max(1);
    std::thread::yield_now();
    let cpu = thread_schedstat_delta(
        cpu_before,
        current_thread_schedstat().expect("read schedstat after selection"),
    )
    .expect("schedstat counters are monotonic");
    TimedSelection {
        wall_ns,
        cpu,
        identity: identity.expect("positive benchmark iterations"),
    }
}

fn normalize_schedstat(sample: ThreadSchedstat, iterations: usize) -> ThreadSchedstat {
    let iterations = iterations as u64;
    ThreadSchedstat {
        execution_ns: sample.execution_ns.div_ceil(iterations).max(1),
        run_delay_ns: sample.run_delay_ns.div_ceil(iterations),
        timeslices: sample.timeslices.div_ceil(iterations),
    }
}

fn select_directory(db: &Database, batch_size: usize) -> SelectionIdentity {
    let (candidates, has_more) = db
        .select_expired_memory_candidates(TENANT, CUTOFF, None, batch_size)
        .expect("select expiry directory");
    SelectionIdentity {
        candidates: candidates
            .into_iter()
            .map(|candidate| (candidate.expires_at, candidate.memory_id, candidate.version))
            .collect(),
        has_more,
    }
}

fn select_scan(db: &Database, batch_size: usize) -> SelectionIdentity {
    let state = db.state.read().expect("scan benchmark authority");
    let mut candidates = state
        .resource
        .memories
        .values()
        .filter(|memory| {
            memory.tenant_id == TENANT
                && memory.kind == MemoryKind::Working
                && !memory.deleted
                && memory.expires_at.is_some_and(|expiry| expiry <= CUTOFF)
        })
        .map(|memory| {
            (
                memory.expires_at.unwrap(),
                memory.id.clone(),
                memory.version,
            )
        })
        .collect::<Vec<_>>();
    candidates.sort_unstable();
    let has_more = candidates.len() > batch_size;
    candidates.truncate(batch_size);
    SelectionIdentity {
        candidates,
        has_more,
    }
}

fn selection_digest(identity: &SelectionIdentity) -> String {
    let mut hasher = blake3::Hasher::new();
    for (expiry, id, version) in &identity.candidates {
        hasher.update(&expiry.to_le_bytes());
        hasher.update(&(id.len() as u64).to_le_bytes());
        hasher.update(id.as_bytes());
        hasher.update(&version.to_le_bytes());
    }
    hasher.update(&[u8::from(identity.has_more)]);
    hasher.finalize().to_hex().to_string()
}

fn persistent_root() -> PathBuf {
    let root = PathBuf::from(
        std::env::var_os("COGNIVIUM_MEMORY_TTL_ROOT").expect("persistent benchmark root required"),
    )
    .canonicalize()
    .expect("canonical benchmark root");
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(!matches!(filesystem.as_str(), "tmpfs" | "ramfs"));
    root
}

fn bounded_env(name: &str, default: usize, minimum: usize, maximum: usize) -> usize {
    let value = std::env::var(name)
        .ok()
        .map(|value| value.parse::<usize>().expect("benchmark value is usize"))
        .unwrap_or(default);
    assert!((minimum..=maximum).contains(&value));
    value
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn percentile(samples: &[u64], percent: usize) -> u64 {
    let mut values = samples.to_vec();
    values.sort_unstable();
    values[(values.len() * percent).div_ceil(100) - 1]
}

fn io_delta(
    before: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
    after: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
) -> serde_json::Value {
    match (before, after) {
        (Some(before), Some(after)) => json!({
            "physical_read_bytes":after.storage_bytes[0].saturating_sub(before.storage_bytes[0]),
            "physical_write_bytes":after.storage_bytes[1].saturating_sub(before.storage_bytes[1]),
            "read_calls":after.read_write_calls[0].saturating_sub(before.read_write_calls[0]),
            "write_calls":after.read_write_calls[1].saturating_sub(before.read_write_calls[1]),
        }),
        _ => serde_json::Value::Null,
    }
}
