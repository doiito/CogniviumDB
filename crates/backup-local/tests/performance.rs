//! Opt-in component costs, not a database RTO or physical-HDD certification.
use cognivium_backup_local::{BackupLimits, BackupPlan, BackupSource, publish, verify};
use cognivium_common::{
    Digest,
    stream_io::{blake3_copy_exact, blake3_read_exact},
};
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use serde_json::{Value, json};
use std::{
    fs::{self, File, OpenOptions},
    io::{Seek, SeekFrom},
    path::Path,
    time::Instant,
};

fn measured(work: impl FnOnce()) -> (u64, Value) {
    let before = process_io_counters();
    let start = Instant::now();
    work();
    let elapsed = start.elapsed().as_nanos().try_into().unwrap();
    let counters = before.zip(process_io_counters()).map(|(a,b)| json!({
        "storage_bytes":[b.storage_bytes[0].saturating_sub(a.storage_bytes[0]),b.storage_bytes[1].saturating_sub(a.storage_bytes[1])],
        "read_write_calls":[b.read_write_calls[0].saturating_sub(a.read_write_calls[0]),b.read_write_calls[1].saturating_sub(a.read_write_calls[1])]
    }));
    (elapsed, json!(counters))
}

fn copy_files(
    source: &Path,
    destination: &Path,
    count: usize,
    bytes: u64,
    expected: &Digest,
    streaming: bool,
) {
    for index in 0..count {
        let target = destination.join(format!("file-{index}"));
        if streaming {
            let mut input = File::open(source).unwrap();
            let mut output = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(target)
                .unwrap();
            let copied = blake3_copy_exact(&mut input, &mut output, bytes).unwrap();
            assert_eq!(&copied.digest, expected);
            output.sync_all().unwrap();
            output.seek(SeekFrom::Start(0)).unwrap();
            assert_eq!(blake3_read_exact(&mut output, bytes).unwrap(), *expected);
        } else {
            assert_eq!(fs::copy(source, &target).unwrap(), bytes);
            OpenOptions::new()
                .write(true)
                .open(&target)
                .unwrap()
                .sync_all()
                .unwrap();
            let target_bytes = fs::read(target).unwrap();
            assert_eq!(target_bytes.len() as u64, bytes);
            assert_eq!(Digest::blake3(&target_bytes), *expected);
        }
    }
}

#[test]
#[ignore = "requires COGNIVIUM_BACKUP_REPORT and persistent storage; 30 paired samples"]
fn backup_bounded_copy_and_durable_publication_cost() {
    let (report, mut environment) = report_from_env("COGNIVIUM_BACKUP_REPORT").unwrap();
    let source_commit = command("git", &["rev-parse", "HEAD"]).unwrap();
    let source_dirty = !command("git", &["status", "--porcelain"])
        .unwrap()
        .is_empty();
    environment["cache_state"] =
        json!("warm OS cache, no eviction; not physical HDD certification");
    let report_path = std::path::PathBuf::from(std::env::var("COGNIVIUM_BACKUP_REPORT").unwrap());
    let root = tempfile::tempdir_in(report_path.parent().unwrap()).unwrap();
    let mut cases = Vec::new();
    for (name, count, length) in [
        ("one-1m", 1, 1024 * 1024),
        ("many-4k", 16, 4096),
        ("one-16m", 1, 16 * 1024 * 1024),
    ] {
        let data: Vec<_> = (0..length).map(|i| (i * 17) as u8).collect();
        let digest = Digest::blake3(&data);
        let source = root.path().join(format!("source-{name}"));
        fs::write(&source, &data).unwrap();
        File::open(&source).unwrap().sync_all().unwrap();
        File::open(root.path()).unwrap().sync_all().unwrap();
        drop(data);
        let mut old = Vec::new();
        let mut new = Vec::new();
        let mut old_io = Vec::new();
        let mut new_io = Vec::new();
        let mut publication = Vec::new();
        let mut publication_io = Vec::new();
        let mut verification = Vec::new();
        let mut verification_io = Vec::new();
        for sample in 0..30 {
            for streaming in if sample % 2 == 0 {
                [false, true]
            } else {
                [true, false]
            } {
                let output = root.path().join(format!("{name}-{sample}-{streaming}"));
                fs::create_dir(&output).unwrap();
                let (elapsed, io) = measured(|| {
                    copy_files(&source, &output, count, length as u64, &digest, streaming)
                });
                if streaming {
                    new.push(elapsed);
                    new_io.push(io);
                } else {
                    old.push(elapsed);
                    old_io.push(io);
                }
            }
            let output = root.path().join(format!("{name}-{sample}-published"));
            let mut plan = BackupPlan::new(BackupLimits::default()).unwrap();
            for index in 0..count {
                plan.add(
                    format!("data/file-{index}"),
                    BackupSource {
                        source: source.clone(),
                        bytes: length as u64,
                        expected_digest: Some(digest.clone()),
                    },
                )
                .unwrap();
            }
            let (elapsed, io) = measured(|| {
                publish(plan, &output, 7, 1, |_| Ok(())).unwrap();
            });
            publication.push(elapsed);
            publication_io.push(io);
            let (elapsed, io) = measured(|| {
                let result = verify(&output, &BackupLimits::default()).unwrap();
                assert_eq!(result.bytes, (count * length) as u64);
            });
            verification.push(elapsed);
            verification_io.push(io);
        }
        cases.push(json!({"name":name,"files":count,"bytes_per_file":length,
            "baseline_copy_sync_readback":distribution(&old),"stream_copy_sync_readback":distribution(&new),
            "paired_mean_change_ci95":paired_change_ci95(&old,&new),"baseline_io":old_io,"stream_io":new_io,
            "publication":distribution(&publication),"publication_io":publication_io,
            "file_integrity_verify":distribution(&verification),"verification_io":verification_io,
            "baseline_payload_buffer_bytes":length,"stream_scratch_bytes":65536}));
    }
    write_report(report, &json!({"schema":"cognivium.backup-bounded-cost.v1","source_commit":source_commit,
        "source_dirty":source_dirty,"environment":environment,"cases":cases,
        "contract":"component baseline copy+sync+whole-file target hash; streaming adds source proof and bounded target readback; same file bytes and sync calls, different copy paths. Full publisher measured separately including namespace barriers but no Engine/WAL validator. Not an end-to-end backup RTO; no per-device IO or process peak RSS claim."})).unwrap();
}
