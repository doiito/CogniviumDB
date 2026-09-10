//! Opt-in persistent-file A/B for the complete immutable publication boundary.
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

use cognivium_resource_governor::{DeviceIoGovernor, IoClass, IoContext, IoGovernorConfig};
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use serde_json::json;

use super::{stage_immutable_governed, sync_directory, temporary_path};

const SAMPLES: usize = 30;

#[test]
#[ignore = "requires new COGNIVIUM_PUBLICATION_BENCH_REPORT and persistent COGNIVIUM_PUBLICATION_BENCH_ROOT"]
fn persistent_immutable_publication_ab() {
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_PUBLICATION_BENCH_ROOT").expect("root required"),
    )
    .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) = report_from_env("COGNIVIUM_PUBLICATION_BENCH_REPORT").unwrap();
    environment["cache_state"] = json!(
        "fresh output directories and files with file/directory sync; resident input; no cache drop or physical-HDD claim"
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
    let _context = IoContext::maintenance().enter().unwrap();
    let mut cases = Vec::new();
    for bytes in [4 * 1024, 1024 * 1024] {
        let payload: Vec<u8> = (0..bytes).map(|index| (index % 251) as u8).collect();
        let mut elapsed = [Vec::new(), Vec::new()];
        let mut write_calls = [0u64; 2];
        let mut read_calls = [0u64; 2];
        let mut physical_write_bytes = [0u64; 2];
        let before_governor = governor.snapshot().unwrap();
        for sample in 0..SAMPLES {
            let directories = [0, 1].map(|mode| {
                tempfile::Builder::new()
                    .prefix(&format!("publication-{bytes}-{sample}-{mode}-"))
                    .tempdir_in(&root)
                    .unwrap()
            });
            for mode in [sample % 2, (sample + 1) % 2] {
                let mut scratch = vec![0; bytes];
                let before = process_io_counters();
                let started = Instant::now();
                let path = if mode == 0 {
                    raw_publish(directories[mode].path(), &payload, &mut scratch)
                } else {
                    governed_publish(directories[mode].path(), &payload, &mut scratch, &governor)
                };
                elapsed[mode].push(u64::try_from(started.elapsed().as_nanos()).unwrap());
                if let (Some(before), Some(after)) = (before, process_io_counters()) {
                    read_calls[mode] = read_calls[mode].saturating_add(
                        after.read_write_calls[0].saturating_sub(before.read_write_calls[0]),
                    );
                    write_calls[mode] = write_calls[mode].saturating_add(
                        after.read_write_calls[1].saturating_sub(before.read_write_calls[1]),
                    );
                    physical_write_bytes[mode] = physical_write_bytes[mode].saturating_add(
                        after.storage_bytes[1].saturating_sub(before.storage_bytes[1]),
                    );
                }
                assert_eq!(scratch, payload);
                assert_eq!(fs::read(path).unwrap(), payload);
            }
        }
        let after_governor = governor.snapshot().unwrap();
        let before_maintenance = &before_governor.classes[&IoClass::Maintenance];
        let after_maintenance = &after_governor.classes[&IoClass::Maintenance];
        assert_eq!(
            after_maintenance.data_admitted_total - before_maintenance.data_admitted_total,
            (2 * SAMPLES) as u64
        );
        assert_eq!(
            after_maintenance.metadata_admitted_total - before_maintenance.metadata_admitted_total,
            (6 * SAMPLES) as u64
        );
        assert_eq!(after_governor.inflight_operations, 0);
        assert_eq!(after_governor.inflight_bytes, 0);
        cases.push(json!({
            "bytes":bytes,
            "samples_per_mode":SAMPLES,
            "payload_digest":cognivium_common::Digest::blake3(&payload),
            "raw":{"latency":distribution(&elapsed[0]),"process_read_calls":read_calls[0],
                "process_write_calls":write_calls[0],"process_physical_write_bytes":physical_write_bytes[0]},
            "governed":{"latency":distribution(&elapsed[1]),"process_read_calls":read_calls[1],
                "process_write_calls":write_calls[1],"process_physical_write_bytes":physical_write_bytes[1],
                "data_operations":2*SAMPLES,"metadata_operations":6*SAMPLES},
            "governed_relative_change_ci95":paired_change_ci95(&elapsed[0],&elapsed[1]),
        }));
    }
    write_report(
        report,
        &json!({
            "schema":"cognivium-storage-publication-governor-ab-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "environment":environment,
            "alternating_paired_order":true,
            "timed_scope":"target preflight, exclusive create, one complete write, one complete readback, file sync, no-replace hard-link, temporary unlink and directory sync",
            "invariants":"identical bytes; identical process read/write call and physical write byte counts at both sizes; identical file/directory sync and namespace operation order",
            "process_counter_note":"read call totals include /proc/self/io observation, so they are comparison counters rather than payload syscall counts",
            "counter_scope":"Linux process counters and software governor completions; not device completion latency or media write amplification",
            "cases":cases,
        }),
    )
    .unwrap();
}

fn governed_publish(
    directory: &Path,
    payload: &[u8],
    scratch: &mut [u8],
    governor: &DeviceIoGovernor,
) -> PathBuf {
    let mut staged = stage_immutable_governed(directory, "BASE.cvseg", governor).unwrap();
    staged.write_all(payload).unwrap();
    staged.seek(SeekFrom::Start(0)).unwrap();
    staged.read_exact(scratch).unwrap();
    staged.commit().unwrap()
}

fn raw_publish(directory: &Path, payload: &[u8], scratch: &mut [u8]) -> PathBuf {
    let final_path = directory.join("BASE.cvseg");
    assert!(matches!(
        fs::symlink_metadata(&final_path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound
    ));
    let temporary = temporary_path(directory, "BASE.cvseg");
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&temporary)
        .unwrap();
    file.write_all(payload).unwrap();
    file.seek(SeekFrom::Start(0)).unwrap();
    file.read_exact(scratch).unwrap();
    file.flush().unwrap();
    file.sync_all().unwrap();
    fs::hard_link(&temporary, &final_path).unwrap();
    fs::remove_file(&temporary).unwrap();
    sync_directory(directory).unwrap();
    final_path
}
