//! Active memtable CPU/allocation A/B. No disk throughput claims.
use std::fs::OpenOptions;
use std::hint::black_box;
use std::io::Write;
use std::path::PathBuf;
use std::process::Command;
use std::time::Instant;

use serde_json::{Value, json};

use super::tests::row;
use super::*;

const BATCHES: usize = 30;
const SNAPSHOTS: usize = 128;
const WRITES: usize = 16;

fn command(program: &str, args: &[&str]) -> String {
    let output = Command::new(program).args(args).output().unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn distribution(samples: &[u64]) -> Value {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    json!({"unit":"ns/op", "samples":samples,
        "min":sorted[0], "p50":sorted[sorted.len()/2],
        "p95":sorted[(sorted.len()*95).div_ceil(100)-1], "max":sorted[sorted.len()-1]})
}

fn elapsed(start: Instant, operations: usize) -> u64 {
    (start.elapsed().as_nanos() / operations as u128) as u64
}

#[test]
#[ignore = "requires new COGNIVIUM_MEMTABLE_BENCH_REPORT on persistent storage"]
fn active_memtable_ab() {
    let report = PathBuf::from(std::env::var("COGNIVIUM_MEMTABLE_BENCH_REPORT").unwrap());
    let parent = report.parent().unwrap().canonicalize().unwrap();
    assert!(!parent.starts_with("/tmp") && !parent.starts_with("/dev/shm"));
    let mount = command(
        "findmnt",
        &[
            "-T",
            parent.to_str().unwrap(),
            "-n",
            "-o",
            "SOURCE,FSTYPE,TARGET",
        ],
    );
    assert!(!mount.contains("tmpfs") && !mount.contains("ramfs"));
    let mut report = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(report)
        .unwrap();
    let mut cases = Vec::new();
    for count in [1_000, 10_000] {
        for payload in [128, 4096] {
            let mut table = DeltaMemTable::new(DeltaLimits::default()).unwrap();
            let rows: Vec<_> = (0..count).map(|id| row(id, 1, payload)).collect();
            let mut old = BTreeMap::new();
            let start = Instant::now();
            for value in &rows {
                old.insert((value.resource_id.clone(), value.commit_seq), value.clone());
            }
            let old_load = elapsed(start, count);
            let start = Instant::now();
            table.apply(&rows).unwrap();
            let shared_load = elapsed(start, count);
            let id = rows[count / 2].resource_id.clone();
            let key = (id.clone(), CommitSeq(1));
            let mut measures: BTreeMap<&str, Vec<u64>> = BTreeMap::new();
            let mut old_pins = Vec::new();
            let mut shared_pins = Vec::new();
            for batch in 0..BATCHES {
                for shared in if batch % 2 == 0 {
                    [true, false]
                } else {
                    [false, true]
                } {
                    if shared {
                        let before = table.retained_usage();
                        let start = Instant::now();
                        for _ in 0..SNAPSHOTS {
                            black_box(table.snapshot());
                        }
                        measures
                            .entry("shared_snapshot")
                            .or_default()
                            .push(elapsed(start, SNAPSHOTS));
                        assert_eq!(table.retained_usage(), before);
                        let start = Instant::now();
                        for _ in 0..SNAPSHOTS {
                            black_box(table.snapshot().visible(&id, CommitSeq(1)).unwrap());
                        }
                        measures
                            .entry("shared_snapshot_point")
                            .or_default()
                            .push(elapsed(start, SNAPSHOTS));
                        let start = Instant::now();
                        let first = table
                            .snapshot()
                            .cursor()
                            .take(16)
                            .map(|r| (**r).clone())
                            .collect::<Vec<_>>();
                        measures
                            .entry("shared_scan_first16")
                            .or_default()
                            .push(elapsed(start, 1));
                        assert_eq!(first, rows[..16]);
                        shared_pins.push(table.snapshot());
                    } else {
                        // One legacy clone per sample; 128 repetitions allocate
                        // GB without improving its millisecond-scale signal.
                        let start = Instant::now();
                        black_box(old.clone());
                        measures
                            .entry("legacy_snapshot")
                            .or_default()
                            .push(elapsed(start, 1));
                        let start = Instant::now();
                        let copied = old.clone();
                        black_box(
                            copied
                                .range((id.clone(), CommitSeq(0))..=key.clone())
                                .next_back()
                                .unwrap(),
                        );
                        drop(copied);
                        measures
                            .entry("legacy_snapshot_point")
                            .or_default()
                            .push(elapsed(start, 1));
                        let start = Instant::now();
                        let copied = old.clone();
                        let all: Vec<_> = copied.values().cloned().collect();
                        black_box(&all[..16]);
                        drop(all);
                        drop(copied);
                        measures
                            .entry("legacy_scan_first16")
                            .or_default()
                            .push(elapsed(start, 1));
                        if old_pins.is_empty() {
                            old_pins.push(old.clone());
                        }
                    }
                }
            }
            assert_eq!(table.snapshot().all_rows(), rows);
            let pinned_bytes = table.retained_usage().used;
            shared_pins.truncate(1);
            for batch in 0..BATCHES {
                let additions: Vec<_> = (0..WRITES)
                    .map(|n| row(batch * WRITES + n, 2, payload))
                    .collect();
                for shared in if batch % 2 == 0 {
                    [true, false]
                } else {
                    [false, true]
                } {
                    let start = Instant::now();
                    if shared {
                        for value in &additions {
                            table.apply(std::slice::from_ref(value)).unwrap();
                        }
                    } else {
                        for value in &additions {
                            old.insert(
                                (value.resource_id.clone(), value.commit_seq),
                                value.clone(),
                            );
                        }
                    }
                    measures
                        .entry(if shared {
                            "shared_pinned_write"
                        } else {
                            "legacy_pinned_write"
                        })
                        .or_default()
                        .push(elapsed(start, WRITES));
                }
            }
            assert_eq!(
                table.snapshot().all_rows(),
                old.values().cloned().collect::<Vec<_>>()
            );
            assert_eq!(
                shared_pins[0].all_rows(),
                old_pins[0].values().cloned().collect::<Vec<_>>()
            );
            let with_pins = table.retained_usage();
            drop(shared_pins);
            let after_pins = table.retained_usage();
            let distributions: BTreeMap<_, _> = measures
                .iter()
                .map(|(name, values)| (*name, distribution(values)))
                .collect();
            cases.push(json!({"rows":count,"payload_bytes":payload,"batches":BATCHES,
                "shared_snapshot_operations_per_batch":SNAPSHOTS,"legacy_operations_per_batch":1,
                "writes_per_batch":WRITES,"initial_load_ns_per_row":{"legacy":old_load,"shared":shared_load},
                "retained_estimate":{"before_writes":pinned_bytes,"with_old_root":with_pins.used,"after_old_root_drop":after_pins.used,"peak":after_pins.peak,"limit":after_pins.limit},
                "measurements":distributions}));
        }
    }
    let output = json!({"schema":1,"kind":"active-memtable-cpu-allocation-ab","timestamp":command("date", &["-u","+%FT%TZ"]),
        "architecture":std::env::consts::ARCH,"kernel":command("uname", &["-sr"]),"cpu":command("lscpu", &[]),
        "compiler":command("rustc", &["-Vv"]),"mount":mount,
        "scope":"CPU/memory only. No WAL, fsync, HDD throughput or whole-process RSS claim. Legacy is former BTreeMap deep clone; write baseline is container insertion, excluding common admission validation. Shared snapshots amortize timer overhead over 128 operations; legacy includes clone and drop. All outputs checked outside timings.","cases":cases});
    serde_json::to_writer_pretty(&mut report, &output).unwrap();
    report.write_all(b"\n").unwrap();
    report.sync_all().unwrap();
}
