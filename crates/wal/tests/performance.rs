#![cfg(not(feature = "fault-injection"))]
//! Opt-in actual default-library I/O, not the unit-test split-write fault encoder.
use cognivium_testkit::benchmark::{self, distribution, paired_change_ci95};
use cognivium_testkit::wal_fixture::legacy_database;
use cognivium_wal::{OpenMode, SegmentedWal, WalConfig, inspect};
use serde_json::{Value, json};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::Path,
    time::Instant,
};

const SAMPLES: usize = 30;
const APPENDS: u64 = 16;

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
