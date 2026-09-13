//! Opt-in persistent-filesystem A/B for operation-scoped output capacity inventory.
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use cognivium_common::SharedMemoryBudget;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, IoGovernorConfig};
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use serde_json::json;

use super::*;

const SAMPLES: usize = 30;
const PRODUCTION_DIRECTORY_BOUND: usize = 100_000;

#[test]
#[ignore = "requires new COGNIVIUM_CAPACITY_INVENTORY_REPORT and persistent COGNIVIUM_CAPACITY_INVENTORY_ROOT"]
fn persistent_operation_capacity_inventory_ab() {
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_CAPACITY_INVENTORY_ROOT").expect("root required"),
    )
    .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) = report_from_env("COGNIVIUM_CAPACITY_INVENTORY_REPORT").unwrap();
    environment["cache_state"] = json!(
        "alternating warm directory operations after setup sync; no cache drop or physical-HDD claim"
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
    let context = IoContext::maintenance();
    let _scope = context.enter().unwrap();
    let counters = Arc::new(OutputInventoryCounters::default());
    let mut cases = Vec::new();
    for initial_entries in [0usize, 64, 4_096] {
        for admissions in [1usize, 16, 128] {
            let directories = [0, 1].map(|mode| {
                tempfile::Builder::new()
                    .prefix(&format!("capacity-{initial_entries}-{admissions}-{mode}-"))
                    .tempdir_in(&root)
                    .unwrap()
            });
            for directory in &directories {
                populate(directory.path(), initial_entries);
                File::open(directory.path()).unwrap().sync_all().unwrap();
            }
            let config = LocalStorageConfig {
                max_directory_entries: PRODUCTION_DIRECTORY_BOUND,
                max_storage_directory_bytes: u64::MAX,
                ..LocalStorageConfig::default()
            };
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let memory = metadata_io::MetadataMemoryPool::new(SharedMemoryBudget::new(
                config.metadata_scan_memory_hard_bytes,
            ));
            let mut elapsed = [Vec::new(), Vec::new()];
            let mut process_reads = [0u64; 2];
            let mut physical_reads = [0u64; 2];
            let mut metadata_operations = [0u64; 2];
            for sample in 0..SAMPLES {
                for mode in [sample % 2, (sample + 1) % 2] {
                    let directory = directories[mode].path();
                    let before_process = process_io_counters();
                    let before_governor = governor.snapshot().unwrap();
                    let started = Instant::now();
                    if mode == 0 {
                        repeated_scan_outputs(directory, admissions, &config, &governor, &memory);
                    } else {
                        inventory_outputs(
                            directory,
                            admissions,
                            &config,
                            &governor,
                            &memory,
                            counters.clone(),
                        );
                    }
                    elapsed[mode]
                        .push(u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX));
                    let after_governor = governor.snapshot().unwrap();
                    metadata_operations[mode] = metadata_operations[mode].saturating_add(
                        after_governor.classes[&context.class].metadata_admitted_total
                            - before_governor.classes[&context.class].metadata_admitted_total,
                    );
                    if let (Some(before), Some(after)) = (before_process, process_io_counters()) {
                        process_reads[mode] = process_reads[mode].saturating_add(
                            after.read_write_calls[0].saturating_sub(before.read_write_calls[0]),
                        );
                        physical_reads[mode] = physical_reads[mode].saturating_add(
                            after.storage_bytes[0].saturating_sub(before.storage_bytes[0]),
                        );
                    }
                    assert_eq!(
                        fs::read_dir(directory).unwrap().count(),
                        initial_entries + admissions
                    );
                    remove_outputs(directory, admissions);
                    File::open(directory).unwrap().sync_all().unwrap();
                    assert_eq!(memory.usage().used, 0);
                }
            }
            let relative = paired_change_ci95(&elapsed[0], &elapsed[1]);
            if initial_entries == 4_096 && admissions >= 16 {
                assert!(relative["upper"].as_f64().unwrap() < 0.0);
            }
            cases.push(json!({
                "initial_entries":initial_entries,
                "admissions_per_operation":admissions,
                "samples_per_mode":SAMPLES,
                "repeated_scan":{"latency":distribution(&elapsed[0]),
                    "directory_scans_total":admissions*SAMPLES,
                    "governed_metadata_operations":metadata_operations[0],
                    "process_read_calls":process_reads[0],
                    "process_physical_read_bytes":physical_reads[0]},
                "operation_inventory":{"latency":distribution(&elapsed[1]),
                    "directory_scans_total":SAMPLES,
                    "governed_metadata_operations":metadata_operations[1],
                    "process_read_calls":process_reads[1],
                    "process_physical_read_bytes":physical_reads[1]},
                "inventory_relative_change_ci95":relative,
            }));
        }
    }
    let inventory_metrics = counters.snapshot();
    write_report(
        report,
        &json!({
            "schema":"cognivium-storage-operation-capacity-inventory-ab-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "environment":environment,
            "alternating_paired_order":true,
            "configured_maximum_entries":PRODUCTION_DIRECTORY_BOUND,
            "timed_scope":"capacity scan/admission plus creation of identical zero-byte managed outputs; excludes setup, cleanup, directory sync and correctness count",
            "counter_scope":"Linux process counters and software governor completions; directory syscalls are not inferred from syscr",
            "invariants":"identical accept result and final entry count; one inventory scan per operation; no data bytes; metadata memory returns to zero",
            "inventory_metrics":{"scans_total":inventory_metrics.scans,
                "admissions_total":inventory_metrics.admissions,
                "reused_admissions_total":inventory_metrics.reused_admissions},
            "cases":cases,
        }),
    )
    .unwrap();
}

fn repeated_scan_outputs(
    directory: &Path,
    count: usize,
    config: &LocalStorageConfig,
    governor: &DeviceIoGovernor,
    memory: &metadata_io::MetadataMemoryPool,
) {
    for ordinal in 0..count {
        ensure_output_space(directory, 0, 2, config, governor, memory).unwrap();
        File::create(output_path(directory, ordinal)).unwrap();
    }
}

fn inventory_outputs(
    directory: &Path,
    count: usize,
    config: &LocalStorageConfig,
    governor: &DeviceIoGovernor,
    memory: &metadata_io::MetadataMemoryPool,
    counters: Arc<OutputInventoryCounters>,
) {
    let mut inventory = OutputInventory::open(
        directory,
        0,
        config,
        governor,
        memory,
        counters,
        Arc::new(crate::output_capacity::OutputCapacityCounters::default()),
    )
    .unwrap();
    for ordinal in 0..count {
        let mut admission = inventory.admit_file(0, config).unwrap();
        inventory
            .record_staged_file(&mut admission, 0, config)
            .unwrap();
        File::create(output_path(directory, ordinal)).unwrap();
    }
}

fn populate(directory: &Path, count: usize) {
    for generation in 1..=count {
        File::create(directory.join(format!("BASE-{generation:020}-0000.cvseg"))).unwrap();
    }
}

fn output_path(directory: &Path, ordinal: usize) -> PathBuf {
    directory.join(format!("RUN-00000000000001000000-{ordinal:04}.cvdelta"))
}

fn remove_outputs(directory: &Path, count: usize) {
    for ordinal in 0..count {
        fs::remove_file(output_path(directory, ordinal)).unwrap();
    }
}
