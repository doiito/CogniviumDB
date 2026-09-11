//! Opt-in persistent-directory A/B for bounded metadata scheduling quanta.
use std::fs::{self, File};
use std::path::Path;
use std::time::Instant;

use cognivium_resource_governor::{DeviceIoGovernor, IoClass, IoContext, IoGovernorConfig};
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use serde_json::json;

use super::{MetadataEntry, read_directory_bounded};

const SAMPLES: usize = 30;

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
        let expected = signature(raw_scan(directory.path(), entry_count));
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
                    raw_scan(directory.path(), entry_count)
                } else {
                    read_directory_bounded(directory.path(), entry_count, &governor, context)
                        .unwrap()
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
            "timed_scope":"directory open, bounded iteration, filename/path/file-type capture; excludes setup, sorting and correctness oracle",
            "counter_scope":"Linux process counters and software governor completions; directory syscalls are not inferred from syscr",
            "invariants":"identical sorted names, paths and file types; identical entry limit; no writes in timed scope",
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
            path: entry.path(),
            file_type: entry.file_type().unwrap(),
        });
    }
    entries
}

fn signature(mut entries: Vec<MetadataEntry>) -> Vec<(String, String, bool, bool, bool)> {
    let mut signature = entries
        .drain(..)
        .map(|entry| {
            (
                entry.name.into_string().unwrap(),
                entry.path.to_string_lossy().into_owned(),
                entry.file_type.is_file(),
                entry.file_type.is_dir(),
                entry.file_type.is_symlink(),
            )
        })
        .collect::<Vec<_>>();
    signature.sort();
    signature
}
