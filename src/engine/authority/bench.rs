//! Explicit manual file-backed Engine API diagnostic; not a cold HDD SLA.
use super::*;
use cognivium_storage_columnar::PayloadCompression;
use serde_json::json;
use std::io::Write;
use std::process::Command;

fn command(program: &str, args: &[&str]) -> String {
    let output = Command::new(program).args(args).output().unwrap();
    assert!(
        output.status.success(),
        "environment probe failed: {program}"
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn physical_reads() -> u64 {
    fs::read_to_string("/proc/self/io")
        .unwrap()
        .lines()
        .find_map(|line| {
            line.strip_prefix("read_bytes:")
                .map(|n| n.trim().parse().unwrap())
        })
        .unwrap()
}

fn percentile(values: &[u64], fraction: f64) -> u64 {
    let mut values = values.to_vec();
    values.sort_unstable();
    values[((values.len() as f64 * fraction).ceil() as usize).saturating_sub(1)]
}

#[test]
#[ignore = "requires persistent COGNIVIUM_AUTHORITY_BENCH_ROOT and new COGNIVIUM_AUTHORITY_BENCH_REPORT"]
fn persistent_engine_authority() {
    let root = PathBuf::from(std::env::var("COGNIVIUM_AUTHORITY_BENCH_ROOT").unwrap())
        .canonicalize()
        .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let mount = command(
        "findmnt",
        &[
            "-T",
            root.to_str().unwrap(),
            "-n",
            "-o",
            "SOURCE,FSTYPE,TARGET",
        ],
    );
    assert!(!mount.contains("tmpfs") && !mount.contains("ramfs"));
    let report_path = PathBuf::from(std::env::var("COGNIVIUM_AUTHORITY_BENCH_REPORT").unwrap());
    assert!(
        report_path
            .parent()
            .unwrap()
            .canonicalize()
            .unwrap()
            .starts_with(&root)
    );
    let mut report = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(report_path)
        .unwrap();
    let mut cases = Vec::new();
    const RECORDS: usize = 1_000;
    const BATCHES: usize = 30;
    const QUERIES: usize = 64;
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        for cache_bytes in [1, 64 * 1024 * 1024] {
            let directory = tempfile::tempdir_in(&root).unwrap();
            let mut config = DatabaseConfig::new(directory.path());
            config.storage.columnar.payload_compression = compression;
            config.storage.columnar.max_cached_row_group_bytes = cache_bytes;
            config.storage.columnar.max_cached_row_groups = 1_024;
            config.storage.columnar.row_group_rows = 128;
            let db = Database::open(config.clone()).unwrap();
            let started = Instant::now();
            for version in 1..=2 {
                for id in 0..RECORDS {
                    let request: ResourceWriteRequest = serde_json::from_value(json!({
                        "id":format!("r-{id:08}"), "expected_version": if version == 1 {None} else {Some(1)},
                        "payload":{"kind":"resource","iri":format!("urn:record:{id}:{version}"),"scope":"bench"},
                        "attributes":{"body":format!("{id:08}:{version}:{}", "a".repeat(4096))}
                    })).unwrap();
                    db.upsert_resource("bench", &format!("{id}-{version}"), &request)
                        .unwrap();
                }
            }
            let write_ns = started.elapsed().as_nanos();
            let started = Instant::now();
            db.checkpoint().unwrap();
            let checkpoint_ns = started.elapsed().as_nanos();
            let checkpoint = db.storage.maintenance_snapshot().unwrap();
            drop(db);
            let started = Instant::now();
            let db = Database::open(config).unwrap();
            let reopen_ns = started.elapsed().as_nanos();
            let cases_start = physical_reads();
            let mut snapshots = Vec::new();
            for requested in [RECORDS as u64, 2 * RECORDS as u64] {
                let ids: Vec<_> = (0..BATCHES * QUERIES)
                    .map(|n| format!("r-{:08}", (n * 73 + 11) % RECORDS))
                    .collect();
                let expected: Vec<_> = {
                    let state = db.state.read().unwrap();
                    ids.iter()
                        .map(|id| {
                            state
                                .resource
                                .resource_versions
                                .iter()
                                .rev()
                                .find(|r| {
                                    r.id == *id
                                        && r.system_from <= requested
                                        && r.system_to.is_none_or(|end| requested < end)
                                })
                                .unwrap()
                                .clone()
                        })
                        .collect()
                };
                for id in &ids {
                    db.resource("bench", id, Some(requested)).unwrap();
                }
                let before = db.storage.maintenance_snapshot().unwrap();
                let mut memory_times = Vec::new();
                let mut file_times = Vec::new();
                let mut file_batches = Vec::new();
                let mut memory_batches = Vec::new();
                for batch in 0..BATCHES {
                    for file_path in if batch % 2 == 0 {
                        [false, true]
                    } else {
                        [true, false]
                    } {
                        let mut batch_ns = 0;
                        for n in batch * QUERIES..(batch + 1) * QUERIES {
                            let started = Instant::now();
                            let value = if file_path {
                                db.resource("bench", &ids[n], Some(requested)).unwrap()
                            } else {
                                let state = db.state.read().unwrap();
                                state
                                    .resource
                                    .resource_versions
                                    .iter()
                                    .rev()
                                    .find(|r| {
                                        r.id == ids[n]
                                            && r.tenant_id == "bench"
                                            && r.system_from <= requested
                                            && r.system_to.is_none_or(|end| requested < end)
                                            && !r.deleted
                                    })
                                    .unwrap()
                                    .clone()
                            };
                            let ns = u64::try_from(started.elapsed().as_nanos()).unwrap();
                            batch_ns += ns;
                            assert_eq!(value, expected[n]);
                            if file_path {
                                file_times.push(ns);
                            } else {
                                memory_times.push(ns);
                            }
                        }
                        if file_path {
                            file_batches.push(batch_ns);
                        } else {
                            memory_batches.push(batch_ns);
                        }
                    }
                }
                let after = db.storage.maintenance_snapshot().unwrap();
                snapshots.push(json!({
                    "snapshot":requested, "queries_per_path":ids.len(), "file_p50_ns":percentile(&file_times,0.5),
                    "file_p95_ns":percentile(&file_times,0.95), "file_p99_ns":percentile(&file_times,0.99),
                    "previous_memory_p50_ns":percentile(&memory_times,0.5), "previous_memory_p95_ns":percentile(&memory_times,0.95),
                    "previous_memory_p99_ns":percentile(&memory_times,0.99),
                    "file_batch_total_ns":file_batches,"previous_memory_batch_total_ns":memory_batches,
                    "point_gets":after.point_gets_total-before.point_gets_total,
                    "source_calls":after.source_read_calls-before.source_read_calls,"source_bytes":after.source_read_bytes-before.source_read_bytes,
                    "payload_materializations":after.lazy_payload_materializations-before.lazy_payload_materializations,
                    "payload_encoded_bytes":after.lazy_payload_read_bytes-before.lazy_payload_read_bytes,
                    "payload_decoded_bytes":after.lazy_payload_decoded_bytes-before.lazy_payload_decoded_bytes,
                    "result_digest":Digest::blake3(&serde_json::to_vec(&expected).unwrap()),
                }));
            }
            let final_usage = db.storage.maintenance_snapshot().unwrap();
            cases.push(json!({"compression":format!("{compression:?}"),"cache_byte_budget":cache_bytes,
                "logical_objects":RECORDS,"commits":2*RECORDS,"body_bytes":4096,"write_ns":write_ns,
                "checkpoint_ns":checkpoint_ns,"reopen_ns":reopen_ns,"base_rows":checkpoint.base_rows,
                "base_bytes":checkpoint.base_bytes,"physical_read_bytes":physical_reads()-cases_start,
                "cache_resident_bytes":final_usage.row_group_cache_estimated_bytes,"snapshots":snapshots}));
        }
    }
    let result = json!({"version":1,"kind":"engine_authority_file_api_diagnostic","mount":mount,
        "architecture":std::env::consts::ARCH,"kernel":command("uname",&["-r"]),
        "devices":command("lsblk",&["-o","NAME,ROTA,TYPE,MODEL"]),
        "batches":BATCHES,"queries_per_batch":QUERIES,
        "scope":"warm cache; same-process paired batches; API not HTTP latency; all Engine history still resident; not cold HDD or global memory certification",
        "cases":cases});
    serde_json::to_writer_pretty(&mut report, &result).unwrap();
    report.write_all(b"\n").unwrap();
    report.sync_all().unwrap();
    println!(
        "AUTHORITY BENCH PASS: 4 configurations, current/historical, every result matches original memory history"
    );
}
