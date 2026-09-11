//! Opt-in persistent-directory A/B for bounded metadata scheduling quanta.
use std::fs::{self, File};
use std::path::Path;
use std::time::Instant;

use cognivium_common::SharedMemoryBudget;
use cognivium_resource_governor::{DeviceIoGovernor, IoClass, IoContext, IoGovernorConfig};
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use serde_json::json;

use super::{
    MetadataEntries, MetadataEntry, MetadataMemoryPool, collect_directory_bounded,
    required_collection_memory_bytes, try_fold_directory_bounded,
};

const SAMPLES: usize = 30;
const PRODUCTION_DIRECTORY_BOUND: usize = 100_000;

#[test]
#[ignore = "requires new COGNIVIUM_METADATA_BENCH_REPORT and persistent COGNIVIUM_METADATA_BENCH_ROOT"]
fn persistent_directory_metadata_governor_ab() {
    let root =
        fs::canonicalize(std::env::var_os("COGNIVIUM_METADATA_BENCH_ROOT").expect("root required"))
            .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) = report_from_env("COGNIVIUM_METADATA_BENCH_REPORT").unwrap();
    environment["cache_state"] = json!(
        "repeated warm directory scans after setup sync; no cache drop or physical-HDD claim"
    );
    environment["data_mount"] = json!(
        command(
            "findmnt",
            &[
                "-T",
                root.to_str().unwrap(),
                "-n",
                "-o",
                "SOURCE,FSTYPE,TARGET"
            ]
        )
        .unwrap()
    );
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let context = IoContext::maintenance();
    let _scope = context.enter().unwrap();
    let mut cases = Vec::new();
    for entry_count in [0usize, 64, 4_096] {
        let directory = tempfile::Builder::new()
            .prefix(&format!("metadata-{entry_count}-"))
            .tempdir_in(&root)
            .unwrap();
        populate(directory.path(), entry_count);
        File::open(directory.path()).unwrap().sync_all().unwrap();
        let expected = signature(Observed::Raw(raw_scan(directory.path(), entry_count)));
        let memory = MetadataMemoryPool::new(SharedMemoryBudget::new(
            required_collection_memory_bytes(entry_count).unwrap(),
        ));
        let mut elapsed = [Vec::new(), Vec::new()];
        let mut read_calls = [0u64; 2];
        let mut write_calls = [0u64; 2];
        let mut physical_read_bytes = [0u64; 2];
        let mut physical_write_bytes = [0u64; 2];
        let before_governor = governor.snapshot().unwrap();
        for sample in 0..SAMPLES {
            for mode in [sample % 2, (sample + 1) % 2] {
                let before = process_io_counters();
                let started = Instant::now();
                let observed = if mode == 0 {
                    Observed::Raw(raw_scan(directory.path(), entry_count))
                } else {
                    Observed::Governed(
                        collect_directory_bounded(
                            directory.path(),
                            entry_count,
                            &governor,
                            context,
                            &memory,
                        )
                        .unwrap(),
                    )
                };
                elapsed[mode].push(u64::try_from(started.elapsed().as_nanos()).unwrap());
                if let (Some(before), Some(after)) = (before, process_io_counters()) {
                    read_calls[mode] = read_calls[mode].saturating_add(
                        after.read_write_calls[0].saturating_sub(before.read_write_calls[0]),
                    );
                    write_calls[mode] = write_calls[mode].saturating_add(
                        after.read_write_calls[1].saturating_sub(before.read_write_calls[1]),
                    );
                    physical_read_bytes[mode] = physical_read_bytes[mode].saturating_add(
                        after.storage_bytes[0].saturating_sub(before.storage_bytes[0]),
                    );
                    physical_write_bytes[mode] = physical_write_bytes[mode].saturating_add(
                        after.storage_bytes[1].saturating_sub(before.storage_bytes[1]),
                    );
                }
                assert_eq!(signature(observed), expected);
                assert_eq!(memory.usage().used, 0);
            }
        }
        let after_governor = governor.snapshot().unwrap();
        let before_maintenance = &before_governor.classes[&IoClass::Maintenance];
        let after_maintenance = &after_governor.classes[&IoClass::Maintenance];
        let operations_per_scan = 1 + entry_count / super::DIRECTORY_ENTRY_QUANTUM + 1;
        assert_eq!(
            after_maintenance.metadata_admitted_total - before_maintenance.metadata_admitted_total,
            (operations_per_scan * SAMPLES) as u64
        );
        assert_eq!(
            after_maintenance.data_admitted_total - before_maintenance.data_admitted_total,
            0
        );
        assert_eq!(after_governor.inflight_operations, 0);
        assert_eq!(after_governor.inflight_bytes, 0);
        cases.push(json!({
            "entries":entry_count,
            "samples_per_mode":SAMPLES,
            "governed_metadata_operations_per_scan":operations_per_scan,
            "raw":{"latency":distribution(&elapsed[0]),"process_read_calls":read_calls[0],
                "process_write_calls":write_calls[0],"process_physical_read_bytes":physical_read_bytes[0],
                "process_physical_write_bytes":physical_write_bytes[0]},
            "governed":{"latency":distribution(&elapsed[1]),"process_read_calls":read_calls[1],
                "process_write_calls":write_calls[1],"process_physical_read_bytes":physical_read_bytes[1],
                "process_physical_write_bytes":physical_write_bytes[1]},
            "governed_relative_change_ci95":paired_change_ci95(&elapsed[0],&elapsed[1]),
            "governed_metadata_memory_peak_bytes":memory.usage().peak,
            "governed_metadata_memory_limit_bytes":memory.usage().limit,
        }));
    }
    write_report(
        report,
        &json!({
            "schema":"cognivium-storage-metadata-governor-ab-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "environment":environment,
            "alternating_paired_order":true,
            "directory_entry_quantum":super::DIRECTORY_ENTRY_QUANTUM,
            "timed_scope":"directory open, bounded iteration, filename/file-type capture and governed memory reservation; excludes setup, sorting and correctness oracle",
            "counter_scope":"Linux process counters and software governor completions; directory syscalls are not inferred from syscr",
            "invariants":"identical sorted names and file types; identical entry limit; no writes in timed scope; governed memory returns to zero after every sample",
            "cases":cases,
        }),
    )
    .unwrap();
}

#[test]
#[ignore = "requires new COGNIVIUM_METADATA_MEMORY_BENCH_REPORT and persistent COGNIVIUM_METADATA_BENCH_ROOT"]
fn persistent_directory_collect_stream_memory_ab() {
    let root =
        fs::canonicalize(std::env::var_os("COGNIVIUM_METADATA_BENCH_ROOT").expect("root required"))
            .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) =
        report_from_env("COGNIVIUM_METADATA_MEMORY_BENCH_REPORT").unwrap();
    environment["cache_state"] = json!(
        "repeated warm directory scans after setup sync; no cache drop or physical-HDD claim"
    );
    environment["data_mount"] = json!(
        command(
            "findmnt",
            &[
                "-T",
                root.to_str().unwrap(),
                "-n",
                "-o",
                "SOURCE,FSTYPE,TARGET"
            ]
        )
        .unwrap()
    );
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let context = IoContext::maintenance();
    let _scope = context.enter().unwrap();
    let memory_limit = required_collection_memory_bytes(PRODUCTION_DIRECTORY_BOUND).unwrap();
    let mut cases = Vec::new();
    for entry_count in [0usize, 64, 4_096] {
        let directory = tempfile::Builder::new()
            .prefix(&format!("metadata-memory-{entry_count}-"))
            .tempdir_in(&root)
            .unwrap();
        populate(directory.path(), entry_count);
        File::open(directory.path()).unwrap().sync_all().unwrap();
        let expected = fingerprint(raw_scan(directory.path(), PRODUCTION_DIRECTORY_BOUND));
        let memories = [
            MetadataMemoryPool::new(SharedMemoryBudget::new(memory_limit)),
            MetadataMemoryPool::new(SharedMemoryBudget::new(memory_limit)),
        ];
        let mut elapsed = [Vec::new(), Vec::new()];
        let mut read_calls = [0u64; 2];
        let mut write_calls = [0u64; 2];
        let mut physical_read_bytes = [0u64; 2];
        let mut physical_write_bytes = [0u64; 2];
        let before_governor = governor.snapshot().unwrap();
        for sample in 0..SAMPLES {
            for mode in [sample % 2, (sample + 1) % 2] {
                let before = process_io_counters();
                let started = Instant::now();
                let observed = if mode == 0 {
                    let entries = collect_directory_bounded(
                        directory.path(),
                        PRODUCTION_DIRECTORY_BOUND,
                        &governor,
                        context,
                        &memories[mode],
                    )
                    .unwrap();
                    fingerprint(entries)
                } else {
                    let mut observed = EntryFingerprint::default();
                    try_fold_directory_bounded(
                        directory.path(),
                        PRODUCTION_DIRECTORY_BOUND,
                        &governor,
                        context,
                        &memories[mode],
                        |entry| {
                            observed.observe(entry);
                            Ok(())
                        },
                    )
                    .unwrap();
                    observed
                };
                elapsed[mode].push(u64::try_from(started.elapsed().as_nanos()).unwrap());
                if let (Some(before), Some(after)) = (before, process_io_counters()) {
                    read_calls[mode] = read_calls[mode].saturating_add(
                        after.read_write_calls[0].saturating_sub(before.read_write_calls[0]),
                    );
                    write_calls[mode] = write_calls[mode].saturating_add(
                        after.read_write_calls[1].saturating_sub(before.read_write_calls[1]),
                    );
                    physical_read_bytes[mode] = physical_read_bytes[mode].saturating_add(
                        after.storage_bytes[0].saturating_sub(before.storage_bytes[0]),
                    );
                    physical_write_bytes[mode] = physical_write_bytes[mode].saturating_add(
                        after.storage_bytes[1].saturating_sub(before.storage_bytes[1]),
                    );
                }
                assert_eq!(observed, expected);
                assert_eq!(memories[mode].usage().used, 0);
            }
        }
        let after_governor = governor.snapshot().unwrap();
        let before_maintenance = &before_governor.classes[&IoClass::Maintenance];
        let after_maintenance = &after_governor.classes[&IoClass::Maintenance];
        let operations_per_scan = 1 + entry_count / super::DIRECTORY_ENTRY_QUANTUM + 1;
        assert_eq!(
            after_maintenance.metadata_admitted_total - before_maintenance.metadata_admitted_total,
            (operations_per_scan * SAMPLES * 2) as u64
        );
        assert_eq!(
            after_maintenance.data_admitted_total - before_maintenance.data_admitted_total,
            0
        );
        assert_eq!(after_governor.inflight_operations, 0);
        assert_eq!(after_governor.inflight_bytes, 0);
        assert_eq!(memories[0].usage().peak, memory_limit);
        assert_eq!(
            memories[1].usage().peak,
            super::chunk_memory_bytes(super::DIRECTORY_ENTRY_QUANTUM).unwrap()
        );
        cases.push(json!({
            "entries":entry_count,
            "configured_maximum_entries":PRODUCTION_DIRECTORY_BOUND,
            "samples_per_mode":SAMPLES,
            "governed_metadata_operations_per_scan":operations_per_scan,
            "collect":{"latency":distribution(&elapsed[0]),"process_read_calls":read_calls[0],
                "process_write_calls":write_calls[0],"process_physical_read_bytes":physical_read_bytes[0],
                "process_physical_write_bytes":physical_write_bytes[0],
                "metadata_memory_peak_bytes":memories[0].usage().peak},
            "stream":{"latency":distribution(&elapsed[1]),"process_read_calls":read_calls[1],
                "process_write_calls":write_calls[1],"process_physical_read_bytes":physical_read_bytes[1],
                "process_physical_write_bytes":physical_write_bytes[1],
                "metadata_memory_peak_bytes":memories[1].usage().peak},
            "stream_relative_change_ci95":paired_change_ci95(&elapsed[0],&elapsed[1]),
            "peak_memory_reduction_ratio":memories[0].usage().peak as f64
                / memories[1].usage().peak as f64,
        }));
    }
    write_report(
        report,
        &json!({
            "schema":"cognivium-storage-directory-stream-memory-ab-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "environment":environment,
            "alternating_paired_order":true,
            "directory_entry_quantum":super::DIRECTORY_ENTRY_QUANTUM,
            "configured_maximum_entries":PRODUCTION_DIRECTORY_BOUND,
            "timed_scope":"governed directory open and bounded scan plus identical order-independent fingerprint; collect retains entries, stream folds one quantum",
            "counter_scope":"Linux process counters and software governor completions; directory syscalls are not inferred from syscr",
            "invariants":"identical entry multiset fingerprint and metadata operation count; no writes; both memory accounts return to zero after every sample",
            "cases":cases,
        }),
    )
    .unwrap();
}

fn populate(directory: &Path, entries: usize) {
    for ordinal in 0..entries {
        File::create(directory.join(format!("ENTRY-{ordinal:08}"))).unwrap();
    }
}

fn raw_scan(directory: &Path, maximum: usize) -> Vec<MetadataEntry> {
    let mut entries = Vec::new();
    for entry in fs::read_dir(directory).unwrap() {
        assert!(entries.len() < maximum);
        let entry = entry.unwrap();
        entries.push(MetadataEntry {
            name: entry.file_name(),
            file_type: entry.file_type().unwrap(),
        });
    }
    entries
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct EntryFingerprint {
    count: u64,
    xor: u64,
    sum: u64,
}

impl EntryFingerprint {
    fn observe(&mut self, entry: MetadataEntry) {
        let mut hash = 0xcbf2_9ce4_8422_2325u64;
        for byte in entry.name.as_encoded_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        for flag in [
            entry.file_type.is_file(),
            entry.file_type.is_dir(),
            entry.file_type.is_symlink(),
        ] {
            hash ^= u64::from(flag);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        self.count = self.count.saturating_add(1);
        self.xor ^= hash;
        self.sum = self.sum.wrapping_add(hash);
    }
}

fn fingerprint(entries: impl IntoIterator<Item = MetadataEntry>) -> EntryFingerprint {
    let mut fingerprint = EntryFingerprint::default();
    for entry in entries {
        fingerprint.observe(entry);
    }
    fingerprint
}

enum Observed {
    Raw(Vec<MetadataEntry>),
    Governed(MetadataEntries),
}

fn signature(entries: Observed) -> Vec<(String, bool, bool, bool)> {
    let entries: Box<dyn Iterator<Item = MetadataEntry>> = match entries {
        Observed::Raw(entries) => Box::new(entries.into_iter()),
        Observed::Governed(entries) => Box::new(entries.into_iter()),
    };
    let mut signature = entries
        .into_iter()
        .map(|entry| {
            (
                entry.name.into_string().unwrap(),
                entry.file_type.is_file(),
                entry.file_type.is_dir(),
                entry.file_type.is_symlink(),
            )
        })
        .collect::<Vec<_>>();
    signature.sort();
    signature
}
