use std::{fs, io::Write, time::Duration};

use cognivium_common::{Deadline, Digest, SharedMemoryBudget, stream_io::FileIntegrity};
use cognivium_page_codec::{PageCodecEncoderPool, PageCodecKey, PageCodecRuntime};
use cognivium_replication_api::{
    LineageId, PackageSink, PackageSource, PackageWriter, REPLICATION_FORMAT_VERSION, ReplicaId,
    ReplicationAcknowledgement, ReplicationBatch, ReplicationCodec, ReplicationReceiverState,
    ReplicationSeed, ReplicationTermTransition, SourceId,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

use super::*;

#[test]
fn raw_record_encoding_is_canonical_and_round_trips() {
    let encoded = encode_raw_page(&[
        ReplicationRecord {
            commit_seq: 7,
            payload: vec![0xaa, 0xbb],
        },
        ReplicationRecord {
            commit_seq: 8,
            payload: Vec::new(),
        },
    ])
    .unwrap();
    assert_eq!(
        hex(&encoded.bytes),
        concat!(
            "43475231000000000000000700000002aabb",
            "43475231000000000000000800000000"
        )
    );
    let page = encoded.descriptor(0, 0).unwrap();
    let mut visited = Vec::new();
    visit_raw_page(&page, &encoded.bytes, |sequence, payload| {
        visited.push((sequence, payload.to_vec()));
        Ok(())
    })
    .unwrap();
    assert_eq!(visited, vec![(7, vec![0xaa, 0xbb]), (8, Vec::new())]);
}

#[test]
fn local_store_streams_verifies_reopens_and_republishes_idempotently() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let package = fixture(11);
    publish(&store, &package);

    assert_eq!(
        store.verify(&package.batch.package_digest).unwrap(),
        package.batch
    );
    assert_eq!(store.next_batch(10).unwrap(), Some(package.batch.clone()));
    assert!(store.next_batch(13).unwrap().is_none());
    let mut output = vec![0u8; package.pages[0].len()];
    let read = store
        .read_page(&package.batch.package_digest, 0, &mut output)
        .unwrap();
    assert_eq!(&output[..read], package.pages[0]);

    let reopened = open_store(root.path(), test_config());
    publish(&reopened, &package);
    let count = fs::read_dir(root.path().join("packages"))
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| entry.file_name().to_string_lossy().starts_with("p-"))
        .count();
    assert_eq!(count, 1);
}

#[test]
fn resumable_download_revalidates_durable_pages_and_publishes_without_recopy() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let package = fixture(14);
    let mut first = store.begin_resumable(&package.batch).unwrap();
    first
        .write_page(&package.batch.pages[0], &package.pages[0])
        .unwrap();
    assert_eq!(first.verified_pages(), 1);
    assert_eq!(
        first.progress().persisted_bytes,
        package.pages[0].len() as u64
    );
    drop(first);

    let reopened_store = open_store(root.path(), test_config());
    let mut resumed = reopened_store.begin_resumable(&package.batch).unwrap();
    assert_eq!(resumed.verified_pages(), 1);
    resumed
        .write_page(&package.batch.pages[1], &package.pages[1])
        .unwrap();
    Box::new(resumed).finish().unwrap();
    assert_eq!(
        reopened_store
            .verify(&package.batch.package_digest)
            .unwrap(),
        package.batch
    );
    assert!(
        !root
            .path()
            .join("downloads")
            .join(format!("d-{}", package.batch.package_digest.value))
            .exists()
    );
}

#[test]
fn resumable_download_truncates_unledgered_tail_and_excludes_concurrent_writer() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let package = fixture(24);
    let mut writer = store.begin_resumable(&package.batch).unwrap();
    writer
        .write_page(&package.batch.pages[0], &package.pages[0])
        .unwrap();
    assert_eq!(
        store.begin_resumable(&package.batch).unwrap_err().code,
        "REPLICATION_DOWNLOAD_BUSY"
    );
    drop(writer);

    let payload = root
        .path()
        .join("downloads")
        .join(format!("d-{}", package.batch.package_digest.value))
        .join("PAYLOAD.bin");
    let mut file = fs::OpenOptions::new().append(true).open(&payload).unwrap();
    file.write_all(b"unledgered-tail").unwrap();
    file.sync_all().unwrap();
    drop(file);

    let resumed = store.begin_resumable(&package.batch).unwrap();
    assert_eq!(resumed.verified_pages(), 1);
    assert_eq!(
        fs::metadata(payload).unwrap().len(),
        package.pages[0].len() as u64
    );
}

#[test]
fn resumable_download_rejects_ledger_or_verified_prefix_corruption() {
    for target in ["LEDGER.json", "PAYLOAD.bin"] {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = open_store(root.path(), test_config());
        let package = fixture(34);
        let mut writer = store.begin_resumable(&package.batch).unwrap();
        writer
            .write_page(&package.batch.pages[0], &package.pages[0])
            .unwrap();
        drop(writer);
        let path = root
            .path()
            .join("downloads")
            .join(format!("d-{}", package.batch.package_digest.value))
            .join(target);
        let mut bytes = fs::read(&path).unwrap();
        let position = bytes.len() / 2;
        bytes[position] ^= 1;
        fs::write(path, bytes).unwrap();
        assert_eq!(
            store.begin_resumable(&package.batch).unwrap_err().code,
            "REPLICATION_PACKAGE_CORRUPT"
        );
    }
}

#[test]
fn resumable_download_is_idempotent_after_publication() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let package = fixture(37);
    let mut writer = store.begin_resumable(&package.batch).unwrap();
    for (page, encoded) in package.batch.pages.iter().zip(&package.pages) {
        writer.write_page(page, encoded).unwrap();
    }
    Box::new(writer).finish().unwrap();

    let writer = store.begin_resumable(&package.batch).unwrap();
    assert_eq!(
        writer.progress().verified_pages as usize,
        package.batch.pages.len()
    );
    assert_eq!(
        writer.progress().persisted_bytes,
        package.batch.payload_bytes
    );
    Box::new(writer).finish().unwrap();
    assert_eq!(
        store.verify(&package.batch.package_digest).unwrap(),
        package.batch
    );
    assert!(
        !root
            .path()
            .join("downloads")
            .join(format!("d-{}", package.batch.package_digest.value))
            .exists()
    );
}

#[test]
fn resumable_download_recovers_finalize_ready_stage_without_ledger() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let package = fixture(40);
    let mut writer = store.begin_resumable(&package.batch).unwrap();
    for (page, encoded) in package.batch.pages.iter().zip(&package.pages) {
        writer.write_page(page, encoded).unwrap();
    }
    drop(writer);
    let stage = root
        .path()
        .join("downloads")
        .join(format!("d-{}", package.batch.package_digest.value));
    fs::remove_file(stage.join("LEDGER.json")).unwrap();

    let writer = store.begin_resumable(&package.batch).unwrap();
    assert_eq!(
        writer.progress().verified_pages as usize,
        package.batch.pages.len()
    );
    Box::new(writer).finish().unwrap();
    assert_eq!(
        store.verify(&package.batch.package_digest).unwrap(),
        package.batch
    );
}

#[test]
fn resumable_download_reopens_compressed_pages() {
    for codec in [
        ReplicationCodec::AdaptiveLz4Fast,
        ReplicationCodec::AdaptiveZstdLevel1,
    ] {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = open_store(root.path(), test_config());
        let package = compressed_fixture(43, codec);
        let mut writer = store.begin_resumable(&package.batch).unwrap();
        writer
            .write_page(&package.batch.pages[0], &package.pages[0])
            .unwrap();
        drop(writer);

        let writer = store.begin_resumable(&package.batch).unwrap();
        assert_eq!(writer.progress().verified_pages, 1);
        Box::new(writer).finish().unwrap();
        assert_eq!(
            store.verify(&package.batch.package_digest).unwrap(),
            package.batch
        );
    }
}

#[test]
fn resumable_download_rejects_corrupt_finalize_ready_payload() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let package = fixture(46);
    let mut writer = store.begin_resumable(&package.batch).unwrap();
    for (page, encoded) in package.batch.pages.iter().zip(&package.pages) {
        writer.write_page(page, encoded).unwrap();
    }
    drop(writer);
    let stage = root
        .path()
        .join("downloads")
        .join(format!("d-{}", package.batch.package_digest.value));
    fs::remove_file(stage.join("LEDGER.json")).unwrap();
    let payload = stage.join("PAYLOAD.bin");
    let mut bytes = fs::read(&payload).unwrap();
    let position = bytes.len() / 2;
    bytes[position] ^= 1;
    fs::write(payload, bytes).unwrap();

    assert_eq!(
        store.begin_resumable(&package.batch).unwrap_err().code,
        "REPLICATION_PACKAGE_CORRUPT"
    );
}

#[test]
fn resumable_download_removes_only_recognized_expired_stages() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(
        root.path(),
        LocalReplicationConfig {
            max_download_age_millis: 1,
            ..test_config()
        },
    );
    let expired = fixture(49);
    let writer = store.begin_resumable(&expired.batch).unwrap();
    drop(writer);
    let expired_path = root
        .path()
        .join("downloads")
        .join(format!("d-{}", expired.batch.package_digest.value));
    assert!(expired_path.exists());
    std::thread::sleep(Duration::from_millis(5));

    let next = fixture(52);
    let writer = store.begin_resumable(&next.batch).unwrap();
    assert!(!expired_path.exists());
    assert_eq!(writer.verified_pages(), 0);
}

#[test]
fn resumable_download_enforces_projected_inventory_bytes() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let first = fixture(55);
    let manifest = publication::serialize_manifest(&first.batch, 8 * 1024 * 1024).unwrap();
    let complete_bound = first.batch.payload_bytes + manifest.len() as u64 + 2 * 1024;
    let store = open_store(
        root.path(),
        LocalReplicationConfig {
            max_download_ledger_bytes: 1024,
            max_download_bytes: complete_bound,
            ..test_config()
        },
    );
    let writer = store.begin_resumable(&first.batch).unwrap();
    drop(writer);

    let second = fixture(58);
    assert_eq!(
        store.begin_resumable(&second.batch).unwrap_err().code,
        "REPLICATION_DOWNLOAD_LIMIT"
    );
}

#[test]
fn resumable_download_namespace_unknown_entries_fail_closed() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let downloads = root.path().join("downloads");
    fs::create_dir(&downloads).unwrap();
    fs::write(downloads.join("unexpected"), b"must-not-delete").unwrap();

    assert_eq!(
        store.begin_resumable(&fixture(61).batch).unwrap_err().code,
        "REPLICATION_PACKAGE_CORRUPT"
    );
    assert_eq!(
        fs::read(downloads.join("unexpected")).unwrap(),
        b"must-not-delete"
    );
}

#[cfg(unix)]
#[test]
fn resumable_download_namespace_symlinks_fail_closed() {
    use std::os::unix::fs::symlink;

    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let downloads = root.path().join("downloads");
    fs::create_dir(&downloads).unwrap();
    let outside = root.path().join("outside");
    fs::create_dir(&outside).unwrap();
    symlink(&outside, downloads.join(format!("d-{}", "0".repeat(64)))).unwrap();

    assert_eq!(
        store.begin_resumable(&fixture(64).batch).unwrap_err().code,
        "REPLICATION_PACKAGE_CORRUPT"
    );
    assert!(outside.exists());
}

#[test]
fn resumable_download_error_and_unwind_recover_at_every_durable_boundary() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in DownloadFaultPoint::INITIAL {
            let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let store = open_store(root.path(), test_config());
            let package = fixture(67);
            let controller = DownloadFaultController::default();
            controller.arm(point, 1, action).unwrap();
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                store.begin_resumable_with_faults(&package.batch, controller.clone())
            }));
            match action {
                FaultAction::Error => assert!(outcome.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(outcome.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!("exit uses the process probe"),
            }
            assert!(controller.was_triggered(), "{point:?} {action:?}");
            complete_resumable(&store, &package);
        }

        for point in DownloadFaultPoint::PAGE {
            let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let store = open_store(root.path(), test_config());
            let package = fixture(70);
            let controller = DownloadFaultController::default();
            let mut writer = store
                .begin_resumable_with_faults(&package.batch, controller.clone())
                .unwrap();
            controller.arm(point, 1, action).unwrap();
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                writer.write_page(&package.batch.pages[0], &package.pages[0])
            }));
            match action {
                FaultAction::Error => assert!(outcome.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(outcome.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!("exit uses the process probe"),
            }
            assert!(controller.was_triggered(), "{point:?} {action:?}");
            drop(writer);
            complete_resumable(&store, &package);
        }

        for point in DownloadFaultPoint::FINAL {
            let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let store = open_store(root.path(), test_config());
            let package = fixture(73);
            let controller = DownloadFaultController::default();
            let mut writer = store
                .begin_resumable_with_faults(&package.batch, controller.clone())
                .unwrap();
            for (page, bytes) in package.batch.pages.iter().zip(&package.pages) {
                writer.write_page(page, bytes).unwrap();
            }
            controller.arm(point, 1, action).unwrap();
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                Box::new(writer).finish()
            }));
            match action {
                FaultAction::Error => assert!(outcome.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(outcome.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!("exit uses the process probe"),
            }
            assert!(controller.was_triggered(), "{point:?} {action:?}");
            complete_resumable(&store, &package);
        }
    }
}

#[test]
fn resumable_download_preserves_maximum_atomic_wal_record() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let encoded = encode_raw_page(&[ReplicationRecord {
        commit_seq: 77,
        payload: vec![0x5a; cognivium_replication_api::MAX_REPLICATION_RECORD_BYTES as usize],
    }])
    .unwrap();
    let page = encoded.descriptor(0, 0).unwrap();
    let mut batch = ReplicationBatch {
        format_version: REPLICATION_FORMAT_VERSION,
        lineage_id: LineageId::parse("lineage-max-record").unwrap(),
        source_id: SourceId::parse("source-max-record").unwrap(),
        term: 1,
        seed_digest: Digest::blake3(b"max-record-seed"),
        first_commit_seq: 77,
        last_commit_seq: 77,
        record_count: 1,
        previous_package_digest: Digest::blake3(b"max-record-previous"),
        payload_bytes: encoded.bytes.len() as u64,
        payload_digest: Digest::blake3(&encoded.bytes),
        pages: vec![page],
        package_digest: Digest::blake3(b"max-record-pending"),
    };
    batch.package_digest = batch.canonical_digest();
    batch.validate().unwrap();

    let mut writer = store.begin_resumable(&batch).unwrap();
    writer.write_page(&batch.pages[0], &encoded.bytes).unwrap();
    drop(writer);
    let writer = store.begin_resumable(&batch).unwrap();
    assert_eq!(writer.verified_pages(), 1);
    Box::new(writer).finish().unwrap();
    assert_eq!(store.verify(&batch.package_digest).unwrap(), batch);
}

#[derive(Debug, Default)]
struct RecordingDownloadObserver {
    events: std::sync::Mutex<Vec<DownloadStageEvent>>,
}

impl DownloadObserver for RecordingDownloadObserver {
    fn record(&self, event: DownloadStageEvent) {
        self.events.lock().unwrap().push(event);
    }
}

#[test]
fn resumable_download_observer_reports_stages_and_cannot_own_correctness() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let package = fixture(80);
    let observer = std::sync::Arc::new(RecordingDownloadObserver::default());
    let mut writer = store
        .begin_resumable_observed(&package.batch, observer.clone())
        .unwrap();
    writer
        .write_page(&package.batch.pages[0], &package.pages[0])
        .unwrap();
    drop(writer);
    let mut writer = store
        .begin_resumable_observed(&package.batch, observer.clone())
        .unwrap();
    writer
        .write_page(&package.batch.pages[1], &package.pages[1])
        .unwrap();
    Box::new(writer).finish().unwrap();

    let events = observer.events.lock().unwrap();
    assert!(events.iter().all(|event| event.success));
    for stage in [
        DownloadStage::DecodeAndCrc,
        DownloadStage::PayloadAppend,
        DownloadStage::PayloadSync,
        DownloadStage::LedgerEncode,
        DownloadStage::LedgerCreate,
        DownloadStage::LedgerWrite,
        DownloadStage::LedgerSync,
        DownloadStage::LedgerReplace,
        DownloadStage::RecoveryVerify,
        DownloadStage::FinalPayloadSync,
        DownloadStage::FinalRename,
        DownloadStage::StageDirectorySync,
        DownloadStage::PackagesDirectorySync,
        DownloadStage::DownloadsDirectorySync,
    ] {
        assert!(events.iter().any(|event| event.stage == stage), "{stage:?}");
    }
    assert_eq!(
        events
            .iter()
            .filter(|event| event.stage == DownloadStage::PayloadAppend)
            .map(|event| event.bytes)
            .sum::<u64>(),
        package.batch.payload_bytes
    );
}

#[derive(Debug, Default)]
struct PanickingDownloadObserver(std::sync::atomic::AtomicBool);

impl DownloadObserver for PanickingDownloadObserver {
    fn record(&self, _event: DownloadStageEvent) {
        if !self.0.swap(true, std::sync::atomic::Ordering::SeqCst) {
            panic!("injected observer panic");
        }
    }
}

#[test]
fn resumable_download_observer_panic_is_isolated() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let package = fixture(83);
    let observer = std::sync::Arc::new(PanickingDownloadObserver::default());
    let mut writer = store
        .begin_resumable_observed(&package.batch, observer.clone())
        .unwrap();
    for (page, bytes) in package.batch.pages.iter().zip(&package.pages) {
        writer.write_page(page, bytes).unwrap();
    }
    Box::new(writer).finish().unwrap();
    assert!(observer.0.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(
        store.verify(&package.batch.package_digest).unwrap(),
        package.batch
    );
}

#[test]
fn governed_package_reader_verifies_streams_and_preserves_callback_errors() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let package = fixture(11);
    publish(&store, &package);
    let required = package
        .batch
        .pages
        .iter()
        .map(|page| page.encoded_bytes as usize)
        .max()
        .unwrap();
    let memory = SharedMemoryBudget::new(required);
    let mut records = Vec::new();
    let receipt = visit_verified_raw_package(
        &store,
        &package.batch,
        &memory,
        test_deadline(),
        |sequence, payload| {
            records.push((sequence, payload.to_vec()));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(
        receipt,
        VerifiedPackageReceipt {
            first_commit_seq: 11,
            last_commit_seq: 13,
            record_count: 3,
            encoded_bytes: package.batch.payload_bytes,
        }
    );
    assert_eq!(
        records,
        vec![
            (11, b"alpha".to_vec()),
            (12, b"beta".to_vec()),
            (13, b"gamma".to_vec())
        ]
    );
    assert_eq!(memory.usage().used, 0);

    let short = SharedMemoryBudget::new(required - 1);
    assert_eq!(
        visit_verified_raw_package(&store, &package.batch, &short, test_deadline(), |_, _| Ok(
            ()
        ),)
        .unwrap_err()
        .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(short.usage().used, 0);

    let callback_error = cognivium_common::StableError::new("CALLBACK_SENTINEL", "stop");
    let observed =
        visit_verified_raw_package(&store, &package.batch, &memory, test_deadline(), |_, _| {
            Err(callback_error.clone())
        })
        .unwrap_err();
    assert_eq!(observed.code, "CALLBACK_SENTINEL");
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn compressed_pages_publish_reopen_stream_and_fail_closed_under_exact_memory() {
    for codec in [
        ReplicationCodec::AdaptiveLz4Fast,
        ReplicationCodec::AdaptiveZstdLevel1,
    ] {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = open_store(root.path(), test_config());
        let package = compressed_fixture(14, codec);
        assert!(package.batch.pages[0].encoded_bytes < package.batch.pages[0].decoded_bytes);
        publish(&store, &package);
        assert_eq!(
            store.verify(&package.batch.package_digest).unwrap(),
            package.batch
        );

        let required = package_reader_memory_upper_bound(&package.batch).unwrap();
        let short = SharedMemoryBudget::new(required - 1);
        assert_eq!(
            visit_verified_package(&store, &package.batch, &short, test_deadline(), |_, _| Ok(
                ()
            ))
            .unwrap_err()
            .code,
            "MEMORY_BUDGET_EXCEEDED"
        );
        assert_eq!(short.usage().used, 0);

        let memory = SharedMemoryBudget::new(required);
        let mut records = Vec::new();
        let receipt = visit_verified_package(
            &store,
            &package.batch,
            &memory,
            test_deadline(),
            |sequence, payload| {
                records.push((sequence, payload.to_vec()));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(receipt.record_count, 2);
        assert_eq!(
            records,
            vec![(14, vec![7; 32 * 1024]), (15, vec![7; 32 * 1024])]
        );
        assert_eq!(memory.usage().used, 0);
        assert_eq!(
            visit_verified_raw_package(
                &store,
                &package.batch,
                &SharedMemoryBudget::new(required),
                test_deadline(),
                |_, _| Ok(())
            )
            .unwrap_err()
            .code,
            "REPLICATION_CODEC_UNAVAILABLE"
        );

        let mut damaged = package.pages[0].clone();
        let middle = damaged.len() / 2;
        damaged[middle] ^= 1;
        let mut writer = store.begin(&package.batch).unwrap();
        assert_eq!(
            writer
                .write_page(&package.batch.pages[0], &damaged)
                .unwrap_err()
                .code,
            "REPLICATION_PACKAGE_CORRUPT"
        );
    }
}

#[test]
fn corruption_and_incomplete_publication_fail_closed() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let package = fixture(21);
    let mut writer = store.begin(&package.batch).unwrap();
    writer
        .write_page(&package.batch.pages[0], &package.pages[0])
        .unwrap();
    let error = writer.finish().unwrap_err();
    assert_eq!(error.code, "REPLICATION_PACKAGE_CORRUPT");
    assert!(store.next_batch(20).unwrap().is_none());
    assert_eq!(
        fs::read_dir(root.path().join("packages")).unwrap().count(),
        0
    );

    publish(&store, &package);
    let payload = root
        .path()
        .join("packages")
        .join(format!("p-{}", package.batch.package_digest.value))
        .join("PAYLOAD.bin");
    let mut file = fs::OpenOptions::new().write(true).open(payload).unwrap();
    file.write_all(b"X").unwrap();
    file.sync_all().unwrap();
    assert_eq!(
        store
            .verify(&package.batch.package_digest)
            .unwrap_err()
            .code,
        "REPLICATION_PACKAGE_CORRUPT"
    );
}

#[test]
fn sink_rejects_crc_tampering_and_capacity_exhaustion() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let package = fixture(31);
    let mut corrupt_page = package.pages[0].clone();
    corrupt_page[0] ^= 1;
    let mut writer = store.begin(&package.batch).unwrap();
    let error = writer
        .write_page(&package.batch.pages[0], &corrupt_page)
        .unwrap_err();
    assert_eq!(error.code, "REPLICATION_PACKAGE_CORRUPT");
    drop(writer);

    let limited = open_store(
        root.path().join("limited"),
        LocalReplicationConfig {
            capacity_emergency_reserve_bytes: u64::MAX,
            ..LocalReplicationConfig::default()
        },
    );
    assert_eq!(
        limited.begin(&package.batch).unwrap_err().code,
        "DEVICE_CAPACITY"
    );
}

#[test]
fn source_reports_gaps_and_inventory_bounds() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    publish(&store, &fixture(51));
    assert_eq!(store.next_batch(40).unwrap_err().code, "REPLICA_CONTINUITY");

    fs::create_dir(root.path().join("packages").join(".stage-orphan")).unwrap();
    let bounded = open_store(
        root.path(),
        LocalReplicationConfig {
            max_inventory_entries: 1,
            ..test_config()
        },
    );
    assert_eq!(
        bounded.next_batch(50).unwrap_err().code,
        "REPLICATION_INVENTORY_LIMIT"
    );
}

#[test]
fn concurrent_identical_publishers_never_replace_the_winner() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let package = std::sync::Arc::new(fixture(61));
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let handles: Vec<_> = (0..2)
        .map(|_| {
            let store = store.clone();
            let package = package.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                let mut writer = store.begin(&package.batch).unwrap();
                for (page, encoded) in package.batch.pages.iter().zip(&package.pages) {
                    writer.write_page(page, encoded).unwrap();
                }
                barrier.wait();
                writer.finish()
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap().unwrap();
    }
    store.verify(&package.batch.package_digest).unwrap();
    assert_eq!(
        fs::read_dir(root.path().join("packages"))
            .unwrap()
            .filter_map(Result::ok)
            .count(),
        1
    );
}

#[test]
fn manifest_serialization_is_bounded_before_staging() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(
        root.path(),
        LocalReplicationConfig {
            max_manifest_bytes: 1,
            ..test_config()
        },
    );
    let package = fixture(71);
    assert_eq!(
        store.begin(&package.batch).unwrap_err().code,
        "REPLICATION_MANIFEST_LIMIT"
    );
    assert_eq!(
        fs::read_dir(root.path().join("packages")).unwrap().count(),
        0
    );
}

#[test]
fn raw_page_rejects_one_byte_beyond_the_wal_record_domain() {
    let record = ReplicationRecord {
        commit_seq: 1,
        payload: vec![0u8; cognivium_replication_api::MAX_REPLICATION_RECORD_BYTES as usize + 1],
    };
    assert_eq!(
        encode_raw_page(&[record]).unwrap_err().code,
        "REPLICATION_FORMAT_LIMIT"
    );
}

#[test]
fn raw_exporter_packs_one_pass_pages_publishes_and_releases_memory() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let plan = export_plan(101, 105, 8, 128 * 1024);
    let memory_bytes = plan
        .memory_upper_bound(store.config.max_manifest_bytes)
        .unwrap();
    let memory = SharedMemoryBudget::new(memory_bytes);
    let mut exporter = store
        .begin_raw_export(plan, &memory, test_deadline())
        .unwrap();
    let expected: Vec<_> = (101..=105)
        .map(|sequence| (sequence, vec![sequence as u8; 8_000]))
        .collect();
    for (sequence, payload) in &expected {
        exporter.push(*sequence, payload).unwrap();
    }
    assert_eq!(exporter.accepted_records(), 5);
    let batch = exporter
        .finish(RawExportReceipt::new(101, 105, 5).unwrap())
        .unwrap();
    assert_eq!(memory.usage().used, 0);
    assert_eq!(batch.pages.len(), 3);
    assert_eq!(
        batch
            .pages
            .iter()
            .map(|page| (page.first_commit_seq, page.last_commit_seq))
            .collect::<Vec<_>>(),
        vec![(101, 102), (103, 104), (105, 105)]
    );
    assert_eq!(store.verify(&batch.package_digest).unwrap(), batch);
    let mut actual = Vec::new();
    for page in &batch.pages {
        let mut encoded = vec![0u8; page.encoded_bytes as usize];
        store
            .read_page(&batch.package_digest, page.ordinal, &mut encoded)
            .unwrap();
        visit_raw_page(page, &encoded, |sequence, payload| {
            actual.push((sequence, payload.to_vec()));
            Ok(())
        })
        .unwrap();
    }
    assert_eq!(actual, expected);
}

#[test]
fn adaptive_export_uses_compressed_low_entropy_pages_and_raw_high_entropy_fallback() {
    for encoding in [
        ReplicationExportEncoding::adaptive_lz4_fast(),
        ReplicationExportEncoding::adaptive_zstd_level1(),
    ] {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = open_store(root.path(), test_config());
        let low_plan = export_plan(151, 151, 4, 128 * 1024);
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let required = low_plan
            .memory_upper_bound_with_encoding(store.config.max_manifest_bytes, encoding, &runtime)
            .unwrap();
        let short = SharedMemoryBudget::new(required - 1);
        assert_eq!(
            store
                .begin_export(low_plan.clone(), encoding, &short, test_deadline())
                .unwrap_err()
                .code,
            "MEMORY_BUDGET_EXCEEDED"
        );
        assert_eq!(short.usage().used, 0);

        let memory = SharedMemoryBudget::new(required);
        let mut exporter = store
            .begin_export(low_plan, encoding, &memory, test_deadline())
            .unwrap();
        exporter.push(151, &[3; 32 * 1024]).unwrap();
        let stats = exporter.codec_stats();
        assert_eq!(stats.compression_attempts, 1);
        assert_eq!(stats.compressed_pages, 1);
        let compressed = exporter
            .finish(RawExportReceipt::new(151, 151, 1).unwrap())
            .unwrap();
        assert_eq!(compressed.pages.len(), 1);
        assert_eq!(compressed.pages[0].codec, encoding.codec);
        assert!(compressed.pages[0].encoded_bytes < compressed.pages[0].decoded_bytes);
        assert_eq!(memory.usage().used, 0);
        store.verify(&compressed.package_digest).unwrap();

        let high_plan = export_plan(161, 161, 2, 128 * 1024);
        let required = high_plan
            .memory_upper_bound_with_encoding(store.config.max_manifest_bytes, encoding, &runtime)
            .unwrap();
        let memory = SharedMemoryBudget::new(required);
        let mut exporter = store
            .begin_export(high_plan, encoding, &memory, test_deadline())
            .unwrap();
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let random = (0..8 * 1024)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect::<Vec<_>>();
        exporter.push(161, &random).unwrap();
        let raw = exporter
            .finish(RawExportReceipt::new(161, 161, 1).unwrap())
            .unwrap();
        assert_eq!(raw.pages[0].codec, ReplicationCodec::Raw);
        store.verify(&raw.package_digest).unwrap();

        let mixed_plan = export_plan(171, 172, 4, 256 * 1024);
        let required = mixed_plan
            .memory_upper_bound_with_encoding(store.config.max_manifest_bytes, encoding, &runtime)
            .unwrap();
        let memory = SharedMemoryBudget::new(required);
        let mut exporter = store
            .begin_export(mixed_plan, encoding, &memory, test_deadline())
            .unwrap();
        exporter.push(171, &[9; 32 * 1024]).unwrap();
        exporter.push(172, &random.repeat(4)).unwrap();
        let mixed = exporter
            .finish(RawExportReceipt::new(171, 172, 2).unwrap())
            .unwrap();
        assert_eq!(mixed.pages.len(), 2);
        assert_eq!(mixed.pages[0].codec, encoding.codec);
        assert_eq!(mixed.pages[1].codec, ReplicationCodec::Raw);
        store.verify(&mixed.package_digest).unwrap();
    }
}

#[test]
fn raw_exporter_is_poisoned_by_sequence_or_page_limit_and_cleans_every_reservation() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let plan = export_plan(201, 203, 1, 128 * 1024);
    let memory_bytes = plan
        .memory_upper_bound(store.config.max_manifest_bytes)
        .unwrap();
    let memory = SharedMemoryBudget::new(memory_bytes);
    let mut exporter = store
        .begin_raw_export(plan, &memory, test_deadline())
        .unwrap();
    assert_eq!(
        exporter.push(202, b"out-of-order").unwrap_err().code,
        "REPLICATION_EXPORT_SEQUENCE"
    );
    assert_eq!(
        exporter.push(201, b"cannot-retry").unwrap_err().code,
        "REPLICATION_EXPORT_POISONED"
    );
    drop(exporter);
    assert_eq!(memory.usage().used, 0);
    assert_eq!(
        store.governor.snapshot().unwrap().capacity.reserved_bytes,
        0
    );
    assert_eq!(
        fs::read_dir(root.path().join("packages")).unwrap().count(),
        0
    );

    let plan = export_plan(211, 213, 1, 128 * 1024);
    let memory = SharedMemoryBudget::new(
        plan.memory_upper_bound(store.config.max_manifest_bytes)
            .unwrap(),
    );
    let mut exporter = store
        .begin_raw_export(plan, &memory, test_deadline())
        .unwrap();
    exporter.push(211, &[1; 9_000]).unwrap();
    exporter.push(212, &[2; 9_000]).unwrap();
    assert_eq!(
        exporter.push(213, &[3; 9_000]).unwrap_err().code,
        "REPLICATION_EXPORT_PAGE_LIMIT"
    );
    drop(exporter);
    assert_eq!(memory.usage().used, 0);
    assert_eq!(
        fs::read_dir(root.path().join("packages")).unwrap().count(),
        0
    );
}

#[test]
fn raw_exporter_rejects_memory_and_incomplete_receipt_before_visibility() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let plan = export_plan(301, 303, 3, 128 * 1024);
    let required = plan
        .memory_upper_bound(store.config.max_manifest_bytes)
        .unwrap();
    let short = SharedMemoryBudget::new(required - 1);
    assert_eq!(
        store
            .begin_raw_export(plan.clone(), &short, test_deadline())
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(
        fs::read_dir(root.path().join("packages")).unwrap().count(),
        0
    );

    let memory = SharedMemoryBudget::new(required);
    let mut exporter = store
        .begin_raw_export(plan, &memory, test_deadline())
        .unwrap();
    exporter.push(301, b"first").unwrap();
    exporter.push(302, b"second").unwrap();
    assert_eq!(
        exporter
            .finish(RawExportReceipt::new(301, 303, 3).unwrap())
            .unwrap_err()
            .code,
        "REPLICATION_EXPORT_COVERAGE"
    );
    assert_eq!(memory.usage().used, 0);
    assert_eq!(
        fs::read_dir(root.path().join("packages")).unwrap().count(),
        0
    );
}

#[test]
fn raw_exporter_rejects_expired_deadline_before_staging() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let plan = export_plan(351, 351, 1, 128 * 1024);
    let memory = SharedMemoryBudget::new(
        plan.memory_upper_bound(store.config.max_manifest_bytes)
            .unwrap(),
    );
    assert!(
        store
            .begin_raw_export(plan, &memory, Deadline::after(Duration::ZERO))
            .is_err()
    );
    assert_eq!(memory.usage().used, 0);
    assert_eq!(
        fs::read_dir(root.path().join("packages")).unwrap().count(),
        0
    );
}

#[test]
fn raw_exporter_keeps_oversize_record_atomic_in_one_page() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = open_store(root.path(), test_config());
    let payload = vec![0x5a; 4 * 1024 * 1024 + 1];
    let plan = export_plan(401, 401, 1, payload.len() as u64 + 16);
    let memory = SharedMemoryBudget::new(
        plan.memory_upper_bound(store.config.max_manifest_bytes)
            .unwrap(),
    );
    let mut exporter = store
        .begin_raw_export(plan, &memory, test_deadline())
        .unwrap();
    exporter.push(401, &payload).unwrap();
    let batch = exporter
        .finish(RawExportReceipt::new(401, 401, 1).unwrap())
        .unwrap();
    assert_eq!(batch.pages.len(), 1);
    assert_eq!(batch.pages[0].encoded_bytes as usize, payload.len() + 16);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn source_control_initializes_advances_reopens_and_retains_old_handle_charge() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = test_config();
    let resident = config.source_state_memory_upper_bound().unwrap();
    let memory = SharedMemoryBudget::new(config.source_state_update_memory_upper_bound().unwrap());
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let control = LocalSourceControl::initialize(
        root.path(),
        governor.clone(),
        config,
        memory.clone(),
        source_seed(),
    )
    .unwrap();
    assert_eq!(memory.usage().used, resident);
    let old = control.state().unwrap();
    let store =
        LocalPackageStore::open(root.path().join("spool"), governor.clone(), config).unwrap();
    let package = source_fixture(&old, 11, 13);
    publish(&store, &package);
    assert_eq!(control.reconcile(&store).unwrap(), 1);
    assert_eq!(control.state().unwrap().exported_head, 13);
    assert_eq!(memory.usage().used, resident * 2);
    drop(old);
    assert_eq!(memory.usage().used, resident);
    assert_eq!(control.reconcile(&store).unwrap(), 0);

    let current = control.state().unwrap();
    let transition = ReplicationTermTransition {
        lineage_id: current.seed.lineage_id.clone(),
        previous_source_id: current.source_id.clone(),
        next_source_id: SourceId::parse("source-b").unwrap(),
        previous_term: current.term,
        next_term: current.term + 1,
        installed_head: current.exported_head,
        last_package_digest: current.last_package_digest.clone(),
        seed_digest: current.seed.canonical_digest(),
    };
    drop(current);
    control.advance_term(&transition).unwrap();
    assert_eq!(control.state().unwrap().source_id.as_str(), "source-b");
    drop(control);
    assert_eq!(memory.usage().used, 0);

    let reopened = LocalSourceControl::open(root.path(), governor, config, memory.clone()).unwrap();
    let state = reopened.state().unwrap();
    assert_eq!(state.exported_head, 13);
    assert_eq!(state.term, 4);
    assert_eq!(state.revision, 3);
    drop(state);
    drop(reopened);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn source_control_rejects_memory_capacity_conflicts_and_tampering() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = test_config();
    let required = config.source_state_memory_upper_bound().unwrap();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let short = SharedMemoryBudget::new(required - 1);
    assert_eq!(
        LocalSourceControl::initialize(
            root.path(),
            governor.clone(),
            config,
            short.clone(),
            source_seed(),
        )
        .unwrap_err()
        .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert!(!root.path().join("SOURCE.json").exists());
    assert_eq!(short.usage().used, 0);

    let capacity_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let capacity_config = LocalReplicationConfig {
        capacity_emergency_reserve_bytes: u64::MAX,
        ..config
    };
    let capacity_memory = SharedMemoryBudget::new(
        capacity_config
            .source_state_update_memory_upper_bound()
            .unwrap(),
    );
    assert_eq!(
        LocalSourceControl::initialize(
            capacity_root.path(),
            governor.clone(),
            capacity_config,
            capacity_memory,
            source_seed(),
        )
        .unwrap_err()
        .code,
        "DEVICE_CAPACITY"
    );
    assert!(!capacity_root.path().join("SOURCE.json").exists());

    let memory = SharedMemoryBudget::new(config.source_state_update_memory_upper_bound().unwrap());
    let control = LocalSourceControl::initialize(
        root.path(),
        governor.clone(),
        config,
        memory.clone(),
        source_seed(),
    )
    .unwrap();
    assert_eq!(
        LocalSourceControl::initialize(
            root.path(),
            governor.clone(),
            config,
            memory.clone(),
            ReplicationSeed {
                lineage_id: LineageId::parse("other-lineage").unwrap(),
                ..source_seed()
            },
        )
        .unwrap_err()
        .code,
        "REPLICATION_SOURCE_CONFLICT"
    );
    drop(control);
    assert_eq!(memory.usage().used, 0);

    fs::write(root.path().join("SOURCE.next"), b"incomplete").unwrap();
    let reopened =
        LocalSourceControl::open(root.path(), governor.clone(), config, memory.clone()).unwrap();
    assert!(!root.path().join("SOURCE.next").exists());
    drop(reopened);
    let source_path = root.path().join("SOURCE.json");
    let mut envelope: serde_json::Value =
        serde_json::from_slice(&fs::read(&source_path).unwrap()).unwrap();
    envelope["state"]["revision"] = serde_json::json!(99);
    fs::write(&source_path, serde_json::to_vec_pretty(&envelope).unwrap()).unwrap();
    assert_eq!(
        LocalSourceControl::open(root.path(), governor, config, memory)
            .unwrap_err()
            .code,
        "REPLICATION_PACKAGE_CORRUPT"
    );
}

#[test]
fn source_control_missing_authority_discards_stale_next_without_enabling() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    fs::write(root.path().join("SOURCE.next"), b"not-authority").unwrap();
    fs::write(root.path().join("SOURCE.init"), b"not-authority").unwrap();
    let config = test_config();
    let memory = SharedMemoryBudget::new(config.source_state_update_memory_upper_bound().unwrap());
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    assert_eq!(
        LocalSourceControl::open(root.path(), governor, config, memory)
            .unwrap_err()
            .code,
        "REPLICATION_NOT_CONFIGURED"
    );
    assert!(!root.path().join("SOURCE.next").exists());
    assert!(!root.path().join("SOURCE.init").exists());
}

#[test]
fn source_control_reconciles_only_verified_contiguous_spool_packages() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let control_root = root.path().join("control");
    let spool_root = root.path().join("spool");
    fs::create_dir(&control_root).unwrap();
    let config = test_config();
    let memory = SharedMemoryBudget::new(config.source_state_update_memory_upper_bound().unwrap());
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let control = LocalSourceControl::initialize(
        &control_root,
        governor.clone(),
        config,
        memory,
        source_seed(),
    )
    .unwrap();
    let store = LocalPackageStore::open(&spool_root, governor, config).unwrap();
    let first = source_fixture(&control.state().unwrap(), 11, 13);
    publish(&store, &first);
    assert_eq!(control.reconcile(&store).unwrap(), 1);
    assert_eq!(control.state().unwrap().exported_head, 13);
    assert_eq!(control.reconcile(&store).unwrap(), 0);

    let future = source_fixture(&control.state().unwrap(), 15, 15);
    publish(&store, &future);
    assert_eq!(
        control.reconcile(&store).unwrap_err().code,
        "REPLICA_CONTINUITY"
    );
    assert_eq!(control.state().unwrap().exported_head, 13);
}

#[test]
fn retention_requires_every_replica_and_reclaims_only_verified_non_anchor_packages() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = test_config();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let memory =
        SharedMemoryBudget::new(config.retention_state_update_memory_upper_bound().unwrap());
    let store = LocalPackageStore::open(root.path(), governor.clone(), config).unwrap();
    let control = LocalSourceControl::initialize(
        root.path(),
        governor.clone(),
        config,
        SharedMemoryBudget::new(config.source_state_update_memory_upper_bound().unwrap()),
        source_seed(),
    )
    .unwrap();
    let first = source_fixture(&control.state().unwrap(), 11, 12);
    publish(&store, &first);
    control
        .begin_operation()
        .unwrap()
        .record_published(&store, &first.batch)
        .unwrap();
    let second = source_fixture(&control.state().unwrap(), 13, 14);
    publish(&store, &second);
    control
        .begin_operation()
        .unwrap()
        .record_published(&store, &second.batch)
        .unwrap();
    let source = control.state().unwrap();
    let retention = LocalRetentionControl::initialize(
        root.path(),
        governor.clone(),
        config,
        memory.clone(),
        &source,
    )
    .unwrap();
    let replica_a = ReplicaId::parse("replica-a").unwrap();
    let replica_b = ReplicaId::parse("replica-b").unwrap();
    retention.register(&source, replica_a.clone()).unwrap();
    retention.register(&source, replica_b.clone()).unwrap();
    let latest = acknowledgement(
        &source,
        replica_a,
        14,
        second.batch.package_digest.clone(),
        3,
    );
    retention
        .acknowledge(&source, latest, &second.batch.package_digest)
        .unwrap();
    assert_eq!(
        retention.state().unwrap().reclamation_floor().unwrap(),
        None
    );
    let lagging = acknowledgement(
        &source,
        replica_b,
        12,
        first.batch.package_digest.clone(),
        2,
    );
    let proof = store.authoritative_digest(&source, 12).unwrap();
    retention.acknowledge(&source, lagging, &proof).unwrap();
    assert_eq!(
        retention.state().unwrap().reclamation_floor().unwrap(),
        Some(12)
    );
    let receipt = store.reclaim_through(&source, 12).unwrap();
    assert_eq!(receipt.packages, 1);
    assert_eq!(receipt.payload_bytes, first.batch.payload_bytes);
    assert!(store.verify(&first.batch.package_digest).is_err());
    assert_eq!(
        store.verify(&second.batch.package_digest).unwrap(),
        second.batch
    );
    assert!(store.next_batch(12).unwrap().is_some());
    let latest = acknowledgement(
        &source,
        ReplicaId::parse("replica-b").unwrap(),
        14,
        second.batch.package_digest.clone(),
        4,
    );
    retention
        .acknowledge(&source, latest, &second.batch.package_digest)
        .unwrap();
    assert_eq!(
        store.reclaim_through(&source, 14).unwrap().packages,
        0,
        "the current source anchor must never be reclaimed"
    );
    let backup = retention.backup_file().unwrap();
    assert_eq!(backup.relative_path, std::path::Path::new("RETENTION.json"));
    drop(retention);
    let reopened =
        LocalRetentionControl::open(root.path(), governor, config, memory, &source).unwrap();
    assert_eq!(
        reopened.state().unwrap().reclamation_floor().unwrap(),
        Some(14)
    );
}

#[test]
fn retention_rejects_unproved_acknowledgements_and_cleans_private_gc() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = test_config();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let store = LocalPackageStore::open(root.path(), governor.clone(), config).unwrap();
    let source =
        cognivium_replication_api::ReplicationSourceState::from_seed(source_seed()).unwrap();
    let memory =
        SharedMemoryBudget::new(config.retention_state_update_memory_upper_bound().unwrap());
    let retention =
        LocalRetentionControl::initialize(root.path(), governor.clone(), config, memory, &source)
            .unwrap();
    let replica = ReplicaId::parse("replica").unwrap();
    retention.register(&source, replica.clone()).unwrap();
    let unknown = acknowledgement(
        &source,
        ReplicaId::parse("unknown").unwrap(),
        10,
        source.seed.canonical_digest(),
        1,
    );
    assert_eq!(
        retention
            .acknowledge(&source, unknown, &source.seed.canonical_digest())
            .unwrap_err()
            .code,
        "REPLICATION_REPLICA_UNKNOWN"
    );
    let future = acknowledgement(&source, replica, 11, Digest::blake3(b"invented"), 2);
    assert_eq!(
        retention
            .acknowledge(&source, future, &Digest::blake3(b"invented"))
            .unwrap_err()
            .code,
        "REPLICATION_ACK_PROOF"
    );
    let private = root.path().join("packages/.gc-orphan");
    fs::create_dir(&private).unwrap();
    fs::write(private.join("partial"), b"orphan").unwrap();
    drop(store);
    let reopened = LocalPackageStore::open(root.path(), governor, config).unwrap();
    assert!(!private.exists());
    assert!(reopened.next_batch(10).unwrap().is_none());
}

#[test]
fn retention_rejects_memory_capacity_and_tampering_before_use() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = test_config();
    let source =
        cognivium_replication_api::ReplicationSourceState::from_seed(source_seed()).unwrap();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let required = config.retention_state_memory_upper_bound().unwrap();
    let short = SharedMemoryBudget::new(required - 1);
    assert_eq!(
        LocalRetentionControl::initialize(
            root.path(),
            governor.clone(),
            config,
            short.clone(),
            &source,
        )
        .unwrap_err()
        .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert!(!root.path().join("RETENTION.json").exists());
    assert_eq!(short.usage().used, 0);

    let capacity_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let capacity_config = LocalReplicationConfig {
        capacity_emergency_reserve_bytes: u64::MAX,
        ..config
    };
    assert_eq!(
        LocalRetentionControl::initialize(
            capacity_root.path(),
            governor.clone(),
            capacity_config,
            SharedMemoryBudget::new(required),
            &source,
        )
        .unwrap_err()
        .code,
        "DEVICE_CAPACITY"
    );
    assert!(!capacity_root.path().join("RETENTION.json").exists());

    let control = LocalRetentionControl::initialize(
        root.path(),
        governor.clone(),
        config,
        SharedMemoryBudget::new(required),
        &source,
    )
    .unwrap();
    drop(control);
    let path = root.path().join("RETENTION.json");
    let mut envelope: serde_json::Value =
        serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    envelope["state"]["revision"] = serde_json::json!(99);
    fs::write(&path, serde_json::to_vec_pretty(&envelope).unwrap()).unwrap();
    assert_eq!(
        LocalRetentionControl::open(
            root.path(),
            governor,
            config,
            SharedMemoryBudget::new(required),
            &source,
        )
        .unwrap_err()
        .code,
        "REPLICATION_PACKAGE_CORRUPT"
    );
}

#[test]
fn retention_publication_error_and_unwind_reopen_only_old_or_complete_new() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in RetentionFaultPoint::INITIAL_PUBLICATION {
            let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let config = test_config();
            let source =
                cognivium_replication_api::ReplicationSourceState::from_seed(source_seed())
                    .unwrap();
            let controller = RetentionFaultController::default();
            controller.arm(point, 1, action).unwrap();
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                LocalRetentionControl::initialize_with_faults(
                    root.path(),
                    DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
                    config,
                    SharedMemoryBudget::new(
                        config.retention_state_update_memory_upper_bound().unwrap(),
                    ),
                    &source,
                    controller.clone(),
                )
            }));
            match action {
                FaultAction::Error => assert!(outcome.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(outcome.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!("exit uses the process probe"),
            }
            assert!(controller.was_triggered(), "{point:?} {action:?}");
            let reopened = LocalRetentionControl::open(
                root.path(),
                DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
                config,
                SharedMemoryBudget::new(
                    config.retention_state_update_memory_upper_bound().unwrap(),
                ),
                &source,
            );
            if matches!(
                point,
                RetentionFaultPoint::InitialRenamed | RetentionFaultPoint::InitialRootSynced
            ) {
                assert_eq!(reopened.unwrap().state().unwrap().replicas.len(), 0);
            } else {
                assert_eq!(
                    reopened.unwrap_err().code,
                    "REPLICATION_RETENTION_NOT_CONFIGURED"
                );
            }
            assert!(!root.path().join("RETENTION.init").exists());
            assert!(!root.path().join("RETENTION.next").exists());
        }

        for point in RetentionFaultPoint::REPLACE_PUBLICATION {
            let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let config = test_config();
            let source =
                cognivium_replication_api::ReplicationSourceState::from_seed(source_seed())
                    .unwrap();
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let memory = SharedMemoryBudget::new(
                config.retention_state_update_memory_upper_bound().unwrap(),
            );
            LocalRetentionControl::initialize(
                root.path(),
                governor.clone(),
                config,
                memory.clone(),
                &source,
            )
            .unwrap();
            let controller = RetentionFaultController::default();
            let control = LocalRetentionControl::open_with_faults(
                root.path(),
                governor.clone(),
                config,
                memory.clone(),
                &source,
                controller.clone(),
            )
            .unwrap();
            controller.arm(point, 1, action).unwrap();
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                control.register(&source, ReplicaId::parse("replica").unwrap())
            }));
            match action {
                FaultAction::Error => assert!(outcome.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(outcome.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!("exit uses the process probe"),
            }
            assert!(controller.was_triggered(), "{point:?} {action:?}");
            drop(control);
            let reopened =
                LocalRetentionControl::open(root.path(), governor, config, memory, &source)
                    .unwrap();
            let expected = usize::from(matches!(
                point,
                RetentionFaultPoint::Replaced | RetentionFaultPoint::ReplaceRootSynced
            ));
            assert_eq!(
                reopened.state().unwrap().replicas.len(),
                expected,
                "{point:?}"
            );
            assert!(!root.path().join("RETENTION.next").exists());
        }
    }
}

#[test]
fn package_reclamation_error_and_unwind_keep_anchor_and_reconcile_private_gc() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in ReclamationFaultPoint::PUBLICATION {
            let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let config = test_config();
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let store = LocalPackageStore::open(root.path(), governor.clone(), config).unwrap();
            let control = LocalSourceControl::initialize(
                root.path(),
                governor.clone(),
                config,
                SharedMemoryBudget::new(config.source_state_update_memory_upper_bound().unwrap()),
                source_seed(),
            )
            .unwrap();
            let first = source_fixture(&control.state().unwrap(), 11, 11);
            publish(&store, &first);
            control
                .begin_operation()
                .unwrap()
                .record_published(&store, &first.batch)
                .unwrap();
            let second = source_fixture(&control.state().unwrap(), 12, 12);
            publish(&store, &second);
            control
                .begin_operation()
                .unwrap()
                .record_published(&store, &second.batch)
                .unwrap();
            let source = control.state().unwrap();
            let controller = ReclamationFaultController::default();
            controller.arm(point, 1, action).unwrap();
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                store.reclaim_through_with_faults(&source, 11, controller.clone())
            }));
            match action {
                FaultAction::Error => assert!(outcome.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(outcome.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!("exit uses the process probe"),
            }
            assert!(controller.was_triggered(), "{point:?} {action:?}");
            drop(store);
            let reopened = LocalPackageStore::open(root.path(), governor, config).unwrap();
            assert_eq!(
                reopened.verify(&second.batch.package_digest).unwrap(),
                second.batch,
                "source anchor {point:?} {action:?}"
            );
            assert!(
                fs::read_dir(root.path().join("packages"))
                    .unwrap()
                    .all(|entry| !entry
                        .unwrap()
                        .file_name()
                        .to_string_lossy()
                        .starts_with(".gc-")),
                "private GC {point:?} {action:?}"
            );
        }
    }
}

#[test]
fn source_control_initial_publication_error_and_unwind_reopen_only_absent_or_complete() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in SourceFaultPoint::INITIAL_PUBLICATION {
            let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let store = open_store(root.path(), test_config());
            let controller = SourceFaultController::default();
            controller.arm(point, 1, action).unwrap();
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                LocalSourceControl::initialize_with_faults(
                    root.path(),
                    store.governor.clone(),
                    test_config(),
                    SharedMemoryBudget::new(1024 * 1024),
                    source_seed(),
                    controller.clone(),
                )
            }));
            match action {
                FaultAction::Error => assert!(outcome.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(outcome.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!("exit is covered by the process probe"),
            }
            assert!(controller.was_triggered(), "{point:?} {action:?}");

            let reopened = LocalSourceControl::open(
                root.path(),
                store.governor.clone(),
                test_config(),
                SharedMemoryBudget::new(1024 * 1024),
            );
            if matches!(
                point,
                SourceFaultPoint::InitialRenamed | SourceFaultPoint::InitialRootSynced
            ) {
                assert_eq!(reopened.unwrap().state().unwrap().exported_head, 10);
            } else {
                assert_eq!(reopened.unwrap_err().code, "REPLICATION_NOT_CONFIGURED");
            }
            assert!(!root.path().join("SOURCE.init").exists());
            assert!(!root.path().join("SOURCE.next").exists());
        }
    }
}

#[test]
fn source_control_replace_error_and_unwind_reopen_old_or_complete_new_then_reconcile() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in SourceFaultPoint::REPLACE_PUBLICATION {
            let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let store = open_store(root.path(), test_config());
            let controller = SourceFaultController::default();
            let control = LocalSourceControl::initialize_with_faults(
                root.path(),
                store.governor.clone(),
                test_config(),
                SharedMemoryBudget::new(1024 * 1024),
                source_seed(),
                controller.clone(),
            )
            .unwrap();
            let package = source_fixture(&control.state().unwrap(), 11, 11);
            publish(&store, &package);
            controller.arm(point, 1, action).unwrap();
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                control
                    .begin_operation()
                    .unwrap()
                    .record_published(&store, &package.batch)
            }));
            match action {
                FaultAction::Error => assert!(outcome.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(outcome.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!("exit is covered by the process probe"),
            }
            assert!(controller.was_triggered(), "{point:?} {action:?}");
            if matches!(action, FaultAction::Error)
                && matches!(
                    point,
                    SourceFaultPoint::Replaced | SourceFaultPoint::ReplaceRootSynced
                )
            {
                assert_eq!(
                    control.state().unwrap_err().code,
                    "REPLICATION_CONTROL_RECOVERY_REQUIRED"
                );
            }
            drop(control);

            let reopened = LocalSourceControl::open(
                root.path(),
                store.governor.clone(),
                test_config(),
                SharedMemoryBudget::new(1024 * 1024),
            )
            .unwrap();
            let expected = if matches!(
                point,
                SourceFaultPoint::Replaced | SourceFaultPoint::ReplaceRootSynced
            ) {
                11
            } else {
                10
            };
            assert_eq!(
                reopened.state().unwrap().exported_head,
                expected,
                "{point:?}"
            );
            assert!(!root.path().join("SOURCE.next").exists());
            assert_eq!(
                reopened.reconcile(&store).unwrap(),
                u64::from(expected == 10)
            );
            assert_eq!(reopened.state().unwrap().exported_head, 11);
        }
    }
}

#[test]
fn receiver_control_is_immutable_digest_bound_and_reopenable() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = test_config();
    let resident = config.control_state_memory_upper_bound().unwrap();
    let memory = SharedMemoryBudget::new(resident * 2);
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let state = ReplicationReceiverState::from_seed(source_seed()).unwrap();
    let control = LocalReceiverControl::initialize(
        root.path(),
        governor.clone(),
        config,
        memory.clone(),
        state.clone(),
    )
    .unwrap();
    assert_eq!(*control.state(), state);
    assert_eq!(memory.usage().used, resident);
    let backup = control.backup_file().unwrap();
    assert_eq!(backup.relative_path, std::path::Path::new("RECEIVER.json"));
    assert_eq!(
        backup.integrity.digest,
        Digest::blake3(&fs::read(&backup.source).unwrap())
    );

    let pinned = control.state();
    drop(control);
    assert_eq!(memory.usage().used, resident);
    drop(pinned);
    assert_eq!(memory.usage().used, 0);

    let reopened =
        LocalReceiverControl::open(root.path(), governor, config, memory.clone()).unwrap();
    assert_eq!(*reopened.state(), state);
    drop(reopened);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn receiver_control_rejects_conflicts_tampering_memory_and_capacity() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = test_config();
    let required = config.control_state_memory_upper_bound().unwrap();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let state = ReplicationReceiverState::from_seed(source_seed()).unwrap();
    let short = SharedMemoryBudget::new(required - 1);
    assert_eq!(
        LocalReceiverControl::initialize(
            root.path(),
            governor.clone(),
            config,
            short.clone(),
            state.clone(),
        )
        .unwrap_err()
        .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert!(!root.path().join("RECEIVER.json").exists());
    assert_eq!(short.usage().used, 0);

    let capacity_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let capacity_config = LocalReplicationConfig {
        capacity_emergency_reserve_bytes: u64::MAX,
        ..config
    };
    let capacity_memory =
        SharedMemoryBudget::new(capacity_config.control_state_memory_upper_bound().unwrap());
    assert_eq!(
        LocalReceiverControl::initialize(
            capacity_root.path(),
            governor.clone(),
            capacity_config,
            capacity_memory,
            state.clone(),
        )
        .unwrap_err()
        .code,
        "DEVICE_CAPACITY"
    );
    assert!(!capacity_root.path().join("RECEIVER.json").exists());

    let memory = SharedMemoryBudget::new(required * 2);
    let control = LocalReceiverControl::initialize(
        root.path(),
        governor.clone(),
        config,
        memory.clone(),
        state.clone(),
    )
    .unwrap();
    let mut conflicting = state;
    conflicting.source_id = SourceId::parse("source-b").unwrap();
    conflicting.term += 1;
    conflicting.revision += 1;
    assert_eq!(
        LocalReceiverControl::initialize(
            root.path(),
            governor.clone(),
            config,
            memory.clone(),
            conflicting,
        )
        .unwrap_err()
        .code,
        "REPLICA_RECEIVER_CONFLICT"
    );
    drop(control);
    assert_eq!(memory.usage().used, 0);

    let receiver = root.path().join("RECEIVER.json");
    let mut envelope: serde_json::Value =
        serde_json::from_slice(&fs::read(&receiver).unwrap()).unwrap();
    envelope["state"]["revision"] = serde_json::json!(99);
    fs::write(&receiver, serde_json::to_vec_pretty(&envelope).unwrap()).unwrap();
    assert_eq!(
        LocalReceiverControl::open(root.path(), governor, config, memory)
            .unwrap_err()
            .code,
        "REPLICATION_PACKAGE_CORRUPT"
    );
}

#[test]
fn generation_manifest_is_canonical_sorted_and_cross_architecture_stable() {
    let receiver = ReplicationReceiverState::from_seed(source_seed()).unwrap();
    let files = vec![
        generation_file("database/wal/MANIFEST.json", b"wal-manifest"),
        generation_file(RECEIVER_CONTROL_PATH, b"receiver"),
        generation_file("database/FORMAT", b"format"),
    ];
    let manifest = ReplicaGenerationManifest::new(None, receiver, files).unwrap();
    manifest.validate().unwrap();
    assert_eq!(
        manifest
            .files
            .iter()
            .map(|file| file.relative_path.as_str())
            .collect::<Vec<_>>(),
        vec![
            RECEIVER_CONTROL_PATH,
            "database/FORMAT",
            "database/wal/MANIFEST.json"
        ]
    );
    assert_eq!(manifest.file_count, 3);
    assert_eq!(manifest.total_bytes, 26);
    assert_eq!(
        manifest.generation_name().unwrap(),
        format!(
            "g-00000000000000000010-{}",
            &manifest.generation_digest.value[..16]
        )
    );
    assert_eq!(
        manifest.generation_digest.value,
        "cc33aea94eb750d6d03c33140e2fdb36450db09f858827fa1b26a530a2d139dd"
    );

    let reordered = ReplicaGenerationManifest::new(
        None,
        manifest.receiver.clone(),
        manifest.files.iter().cloned().rev().collect(),
    )
    .unwrap();
    assert_eq!(reordered, manifest);
}

#[test]
fn generation_manifest_rejects_path_conflicts_totals_and_field_tampering() {
    let receiver = ReplicationReceiverState::from_seed(source_seed()).unwrap();
    for path in [
        "",
        "/database/FORMAT",
        "database/../FORMAT",
        "database\\FORMAT",
        "GENERATION.json",
        "database//FORMAT",
    ] {
        assert!(
            GenerationFile::new(
                path,
                FileIntegrity {
                    bytes: 1,
                    digest: Digest::blake3(b"x"),
                }
            )
            .is_err(),
            "path={path}"
        );
    }
    let conflict = vec![
        generation_file(RECEIVER_CONTROL_PATH, b"receiver"),
        generation_file("database/a", b"a"),
        generation_file("database/a/b", b"b"),
    ];
    assert!(ReplicaGenerationManifest::new(None, receiver.clone(), conflict).is_err());

    let base = ReplicaGenerationManifest::new(
        Some(Digest::blake3(b"parent")),
        receiver,
        vec![
            generation_file(RECEIVER_CONTROL_PATH, b"receiver"),
            generation_file("database/FORMAT", b"format"),
        ],
    )
    .unwrap();
    for mutation in 0..7 {
        let mut changed = base.clone();
        match mutation {
            0 => changed.format_version += 1,
            1 => changed.receiver.revision += 1,
            2 => changed.receiver_state_digest = Digest::blake3(b"wrong-state"),
            3 => changed.file_count += 1,
            4 => changed.total_bytes += 1,
            5 => changed.files[0].digest = Digest::blake3(b"wrong-file"),
            6 => changed.generation_digest = Digest::blake3(b"wrong-generation"),
            _ => unreachable!(),
        }
        assert!(changed.validate().is_err(), "mutation={mutation}");
    }
}

#[test]
fn generation_v1_wire_remains_legacy_and_v2_binds_every_merkle_field() {
    let receiver = ReplicationReceiverState::from_seed(source_seed()).unwrap();
    let v1 = ReplicaGenerationManifest::new(
        None,
        receiver.clone(),
        vec![
            generation_file(RECEIVER_CONTROL_PATH, b"receiver"),
            generation_file("database/FORMAT", b"format"),
        ],
    )
    .unwrap();
    let v1_bytes = serde_json::to_vec(&v1).unwrap();
    let v1_text = std::str::from_utf8(&v1_bytes).unwrap();
    assert!(!v1_text.contains("merkle"));
    assert!(!v1_text.contains("integrity_file_count"));
    assert!(!v1_text.contains("integrity_total_bytes"));
    assert_eq!(
        serde_json::from_slice::<ReplicaGenerationManifest>(&v1_bytes).unwrap(),
        v1
    );

    let flat_v2 = ReplicaGenerationManifest::new_v2(
        None,
        receiver.clone(),
        vec![
            generation_file(RECEIVER_CONTROL_PATH, b"receiver"),
            generation_file("database/FORMAT", b"format"),
        ],
    )
    .unwrap();
    let flat_v2_bytes = serde_json::to_vec(&flat_v2).unwrap();
    let flat_v2_text = std::str::from_utf8(&flat_v2_bytes).unwrap();
    assert!(flat_v2_text.contains("\"integrity_file_count\":0"));
    assert!(flat_v2_text.contains("\"integrity_total_bytes\":0"));
    let mut missing_v2_total: serde_json::Value = serde_json::from_slice(&flat_v2_bytes).unwrap();
    missing_v2_total
        .as_object_mut()
        .unwrap()
        .remove("integrity_total_bytes");
    assert!(serde_json::from_value::<ReplicaGenerationManifest>(missing_v2_total).is_err());

    let merkle = generation_merkle_file("database/LARGE", b"large-payload");
    assert!(matches!(
        merkle.integrity(),
        GenerationFileIntegrityRef::MerkleV1 { .. }
    ));
    let v2 = ReplicaGenerationManifest::new_v2(
        Some(v1.generation_digest.clone()),
        receiver,
        vec![
            generation_file(RECEIVER_CONTROL_PATH, b"receiver"),
            generation_file("database/FORMAT", b"format"),
            merkle,
        ],
    )
    .unwrap();
    assert_eq!(v2.format_version, GENERATION_FORMAT_V2);
    assert_eq!(v2.integrity_file_count, 1);
    assert!(v2.integrity_total_bytes > 0);
    assert_eq!(
        integrity_sidecar_path(42),
        "integrity/f-00000000000000000042.mtree"
    );
    assert_eq!(
        serde_json::from_slice::<ReplicaGenerationManifest>(&serde_json::to_vec(&v2).unwrap())
            .unwrap(),
        v2
    );
    let v2_bytes = serde_json::to_vec(&v2).unwrap();
    assert_eq!(
        (
            Digest::blake3(&v1_bytes).value,
            v2.generation_digest.value.clone(),
            Digest::blake3(&v2_bytes).value,
        ),
        (
            "a78d6a4e4a0d04a3c5def4d23db79e69dec7cb18c0fda7a9524d6f05addc33d8".to_owned(),
            "8c1b4cebbd740171dc2053baad8d210f075ef9e2afd3262b8a13268164f673cb".to_owned(),
            "a874c06d27b738585baf157d5ae7193a2ce6f014058daf232fdc1d1f83530321".to_owned(),
        )
    );

    for mutation in 0..7 {
        let mut changed = v2.clone();
        match mutation {
            0 => changed.integrity_file_count += 1,
            1 => changed.integrity_total_bytes += 1,
            2 => changed.files[2].merkle.as_mut().unwrap().sidecar_bytes += 1,
            3 => {
                changed.files[2]
                    .merkle
                    .as_mut()
                    .unwrap()
                    .descriptor
                    .root_digest = Digest::blake3(b"wrong-root")
            }
            4 => {
                changed.files[2]
                    .merkle
                    .as_mut()
                    .unwrap()
                    .descriptor
                    .file_digest = Digest::blake3(b"wrong-file")
            }
            5 => changed.files[2].digest = Digest::blake3(b"wrong-file-record"),
            6 => changed.generation_digest = Digest::blake3(b"wrong-generation"),
            _ => unreachable!(),
        }
        assert!(changed.validate().is_err(), "mutation={mutation}");
    }

    let mut forbidden_v1 = v2;
    forbidden_v1.format_version = GENERATION_FORMAT_V1;
    forbidden_v1.generation_digest = forbidden_v1.canonical_digest();
    assert!(forbidden_v1.validate().is_err());

    assert!(
        ReplicaGenerationManifest::new_v2(
            None,
            ReplicationReceiverState::from_seed(source_seed()).unwrap(),
            vec![
                generation_merkle_file(RECEIVER_CONTROL_PATH, b"receiver"),
                generation_file("database/FORMAT", b"format"),
            ],
        )
        .is_err()
    );
}

#[test]
fn generation_validation_context_formats_are_strict_and_canonical() {
    let receiver = ReplicationReceiverState::from_seed(source_seed()).unwrap();
    let context = Digest::blake3(b"hook-trust-generation-validation-context");
    let flat_files = || {
        vec![
            generation_file(RECEIVER_CONTROL_PATH, b"receiver"),
            generation_file("database/FORMAT", b"format"),
        ]
    };
    let v3 =
        ReplicaGenerationManifest::new_v3(None, receiver.clone(), flat_files(), context.clone())
            .unwrap();
    assert_eq!(v3.format_version, GENERATION_FORMAT_V3);
    assert_eq!(v3.validation_context_digest.as_ref(), Some(&context));
    let v3_bytes = serde_json::to_vec(&v3).unwrap();
    let v3_text = std::str::from_utf8(&v3_bytes).unwrap();
    assert!(v3_text.contains("\"validation_context_digest\""));
    assert!(!v3_text.contains("integrity_file_count"));
    assert!(!v3_text.contains("integrity_total_bytes"));
    assert_eq!(
        serde_json::from_slice::<ReplicaGenerationManifest>(&v3_bytes).unwrap(),
        v3
    );

    let v4 = ReplicaGenerationManifest::new_v4(
        Some(v3.generation_digest.clone()),
        receiver,
        vec![
            generation_file(RECEIVER_CONTROL_PATH, b"receiver"),
            generation_file("database/FORMAT", b"format"),
            generation_merkle_file("database/LARGE", b"large-payload"),
        ],
        context.clone(),
    )
    .unwrap();
    assert_eq!(v4.format_version, GENERATION_FORMAT_V4);
    assert_eq!(v4.validation_context_digest.as_ref(), Some(&context));
    assert_eq!(v4.integrity_file_count, 1);
    let v4_bytes = serde_json::to_vec(&v4).unwrap();
    let v4_text = std::str::from_utf8(&v4_bytes).unwrap();
    assert!(v4_text.contains("\"integrity_file_count\":1"));
    assert!(v4_text.contains("\"integrity_total_bytes\":"));
    assert_eq!(
        serde_json::from_slice::<ReplicaGenerationManifest>(&v4_bytes).unwrap(),
        v4
    );
    assert_eq!(
        (
            v3.generation_digest.value.clone(),
            Digest::blake3(&v3_bytes).value,
            v4.generation_digest.value.clone(),
            Digest::blake3(&v4_bytes).value,
        ),
        (
            "daf23769c754284366d6f94cb6a2088968fc1415529351799c26b9c858c9b1a6".to_owned(),
            "a3ef982b52bcf0e67b610d5bf7a6f0965f600c5163e082df5ea8e9cca4f00344".to_owned(),
            "d4bc98502cf75d1d2b4455d0803c8f2d4f6d59b80a93b284f163413400373868".to_owned(),
            "b34d75603a26dd4a47ba67a23001b476dff76091435ba021a78b60b13aaa7f88".to_owned(),
        )
    );

    let mut changed = v4.clone();
    changed.validation_context_digest = Some(Digest::blake3(b"other-context"));
    assert!(changed.validate().is_err());
    let mut missing = v4.clone();
    missing.validation_context_digest = None;
    assert!(missing.validate().is_err());
    let mut legacy_with_context =
        ReplicaGenerationManifest::new(None, v3.receiver.clone(), flat_files()).unwrap();
    legacy_with_context.validation_context_digest = Some(context.clone());
    legacy_with_context.generation_digest = legacy_with_context.canonical_digest();
    assert!(legacy_with_context.validate().is_err());

    let v3_value: serde_json::Value = serde_json::from_slice(&v3_bytes).unwrap();
    for mutation in 0..8 {
        let mut invalid = v3_value.clone();
        match mutation {
            0 => {
                invalid
                    .as_object_mut()
                    .unwrap()
                    .remove("validation_context_digest");
            }
            1 => invalid["validation_context_digest"] = serde_json::Value::Null,
            2 => invalid["validation_context_digest"]["value"] = serde_json::json!("00"),
            3 => {
                invalid["validation_context_digest"]["value"] =
                    serde_json::json!(context.value.to_ascii_uppercase());
            }
            4 => {
                invalid["validation_context_digest"]["algorithm"] = serde_json::json!("sha256");
            }
            5 => invalid["validation_context_digest"]["unknown"] = serde_json::json!(true),
            6 => invalid["unknown"] = serde_json::json!(true),
            7 => invalid["format_version"] = serde_json::json!(GENERATION_FORMAT_V4),
            _ => unreachable!(),
        }
        assert!(
            serde_json::from_value::<ReplicaGenerationManifest>(invalid).is_err(),
            "mutation={mutation}"
        );
    }

    let context_json = serde_json::to_string(&context).unwrap();
    let context_field = format!("\"validation_context_digest\":{context_json}");
    let duplicate = v3_text.replacen(
        &context_field,
        &format!("{context_field},{context_field}"),
        1,
    );
    assert_ne!(duplicate, v3_text);
    assert!(serde_json::from_str::<ReplicaGenerationManifest>(&duplicate).is_err());

    let mut legacy_wire: serde_json::Value = serde_json::to_value(
        ReplicaGenerationManifest::new(None, v3.receiver.clone(), flat_files()).unwrap(),
    )
    .unwrap();
    legacy_wire["validation_context_digest"] = serde_json::to_value(&context).unwrap();
    assert!(serde_json::from_value::<ReplicaGenerationManifest>(legacy_wire).is_err());

    let mut v4_missing_total: serde_json::Value = serde_json::from_slice(&v4_bytes).unwrap();
    v4_missing_total
        .as_object_mut()
        .unwrap()
        .remove("integrity_total_bytes");
    assert!(serde_json::from_value::<ReplicaGenerationManifest>(v4_missing_total).is_err());
}

fn generation_merkle_file(path: &str, bytes: &[u8]) -> GenerationFile {
    let registry = cognivium_integrity_tree::IntegrityTreeRegistry::with_builtins();
    let configuration = cognivium_integrity_tree::TreeConfiguration::new(
        cognivium_integrity_tree::AlgorithmKey::blake3_binary_v1(),
        cognivium_integrity_tree::MINIMUM_LEAF_BYTES,
        Vec::new(),
    )
    .unwrap();
    let plan = cognivium_integrity_tree::TreeBuildPlan::new(
        bytes.len() as u64,
        configuration,
        &registry,
        cognivium_integrity_tree::TreeLimits::default(),
    )
    .unwrap();
    let receipt = cognivium_integrity_tree::build_tree(
        &mut std::io::Cursor::new(bytes),
        &mut Vec::new(),
        &plan,
        &registry,
    )
    .unwrap();
    GenerationFile::new_merkle(path, receipt.envelope).unwrap()
}

#[derive(Debug)]
struct Fixture {
    batch: ReplicationBatch,
    pages: Vec<Vec<u8>>,
}

fn fixture(first: u64) -> Fixture {
    let first_page = encode_raw_page(&[
        ReplicationRecord {
            commit_seq: first,
            payload: b"alpha".to_vec(),
        },
        ReplicationRecord {
            commit_seq: first + 1,
            payload: b"beta".to_vec(),
        },
    ])
    .unwrap();
    let second_page = encode_raw_page(&[ReplicationRecord {
        commit_seq: first + 2,
        payload: b"gamma".to_vec(),
    }])
    .unwrap();
    let first_descriptor = first_page.descriptor(0, 0).unwrap();
    let second_descriptor = second_page
        .descriptor(1, first_page.bytes.len() as u64)
        .unwrap();
    let pages = vec![first_page.bytes, second_page.bytes];
    let mut payload = Vec::new();
    payload.extend_from_slice(&pages[0]);
    payload.extend_from_slice(&pages[1]);
    let mut batch = ReplicationBatch {
        format_version: REPLICATION_FORMAT_VERSION,
        lineage_id: LineageId::parse("lineage-a").unwrap(),
        source_id: SourceId::parse("source-a").unwrap(),
        term: 1,
        seed_digest: Digest::blake3(b"seed"),
        first_commit_seq: first,
        last_commit_seq: first + 2,
        record_count: 3,
        previous_package_digest: Digest::blake3(b"previous"),
        payload_bytes: payload.len() as u64,
        payload_digest: Digest::blake3(&payload),
        pages: vec![first_descriptor, second_descriptor],
        package_digest: Digest::blake3(b"placeholder"),
    };
    batch.package_digest = batch.canonical_digest();
    batch.validate().unwrap();
    Fixture { batch, pages }
}

fn compressed_fixture(first: u64, codec: ReplicationCodec) -> Fixture {
    let raw = encode_raw_page(&[
        ReplicationRecord {
            commit_seq: first,
            payload: vec![7; 32 * 1024],
        },
        ReplicationRecord {
            commit_seq: first + 1,
            payload: vec![7; 32 * 1024],
        },
    ])
    .unwrap();
    let key = match codec {
        ReplicationCodec::AdaptiveLz4Fast => PageCodecKey::lz4_fast(),
        ReplicationCodec::AdaptiveZstdLevel1 => PageCodecKey::zstd_level1(),
        ReplicationCodec::Raw => unreachable!(),
    };
    let mut encoders =
        PageCodecEncoderPool::with_runtime(PageCodecRuntime::isolated_with_builtins());
    let encoded = encoders
        .encode(
            key,
            &raw.bytes,
            raw.bytes.len(),
            cognivium_replication_api::MAX_REPLICATION_PAGE_BYTES as usize,
        )
        .unwrap();
    let page = cognivium_replication_api::ReplicationPage {
        ordinal: 0,
        first_commit_seq: first,
        last_commit_seq: first + 1,
        encoded_offset: 0,
        encoded_bytes: encoded.len() as u32,
        decoded_bytes: raw.bytes.len() as u32,
        codec,
        decoded_crc32: raw.decoded_crc32,
    };
    let mut batch = ReplicationBatch {
        format_version: REPLICATION_FORMAT_VERSION,
        lineage_id: LineageId::parse("lineage-compressed").unwrap(),
        source_id: SourceId::parse("source-compressed").unwrap(),
        term: 1,
        seed_digest: Digest::blake3(b"compressed-seed"),
        first_commit_seq: first,
        last_commit_seq: first + 1,
        record_count: 2,
        previous_package_digest: Digest::blake3(b"compressed-previous"),
        payload_bytes: encoded.len() as u64,
        payload_digest: Digest::blake3(&encoded),
        pages: vec![page],
        package_digest: Digest::blake3(b"compressed-pending"),
    };
    batch.package_digest = batch.canonical_digest();
    batch.validate().unwrap();
    Fixture {
        batch,
        pages: vec![encoded],
    }
}

fn export_plan(
    first: u64,
    last: u64,
    maximum_pages: usize,
    maximum_payload_bytes: u64,
) -> RawExportPlan {
    RawExportPlan {
        lineage_id: LineageId::parse("lineage-export").unwrap(),
        source_id: SourceId::parse("source-export").unwrap(),
        term: 3,
        seed_digest: Digest::blake3(b"export-seed"),
        first_commit_seq: first,
        last_commit_seq: last,
        previous_package_digest: Digest::blake3(b"export-previous"),
        target_page_bytes: 16 * 1024,
        maximum_pages,
        maximum_payload_bytes,
    }
}

fn source_seed() -> ReplicationSeed {
    ReplicationSeed {
        lineage_id: LineageId::parse("lineage-control").unwrap(),
        source_id: SourceId::parse("source-a").unwrap(),
        term: 3,
        base_commit_seq: 10,
        backup_manifest_digest: Digest::blake3(b"control-backup"),
    }
}

fn acknowledgement(
    source: &cognivium_replication_api::ReplicationSourceState,
    replica_id: ReplicaId,
    installed_head: u64,
    last_package_digest: Digest,
    receiver_revision: u64,
) -> ReplicationAcknowledgement {
    ReplicationAcknowledgement {
        replica_id,
        lineage_id: source.seed.lineage_id.clone(),
        source_id: source.source_id.clone(),
        term: source.term,
        seed_digest: source.seed.canonical_digest(),
        installed_head,
        last_package_digest,
        receiver_revision,
    }
}

fn generation_file(path: &str, bytes: &[u8]) -> GenerationFile {
    GenerationFile::new(
        path,
        FileIntegrity {
            bytes: bytes.len() as u64,
            digest: Digest::blake3(bytes),
        },
    )
    .unwrap()
}

fn source_fixture(
    state: &cognivium_replication_api::ReplicationSourceState,
    first: u64,
    last: u64,
) -> Fixture {
    let records = (first..=last)
        .map(|commit_seq| ReplicationRecord {
            commit_seq,
            payload: commit_seq.to_be_bytes().to_vec(),
        })
        .collect::<Vec<_>>();
    let encoded = encode_raw_page(&records).unwrap();
    let descriptor = encoded.descriptor(0, 0).unwrap();
    let payload_digest = Digest::blake3(&encoded.bytes);
    let mut batch = ReplicationBatch {
        format_version: REPLICATION_FORMAT_VERSION,
        lineage_id: state.seed.lineage_id.clone(),
        source_id: state.source_id.clone(),
        term: state.term,
        seed_digest: state.seed.canonical_digest(),
        first_commit_seq: first,
        last_commit_seq: last,
        record_count: last - first + 1,
        previous_package_digest: state.last_package_digest.clone(),
        payload_bytes: encoded.bytes.len() as u64,
        payload_digest,
        pages: vec![descriptor],
        package_digest: Digest::blake3(b"pending-source-fixture"),
    };
    batch.package_digest = batch.canonical_digest();
    Fixture {
        batch,
        pages: vec![encoded.bytes],
    }
}

fn test_deadline() -> Deadline {
    Deadline::after(Duration::from_secs(30))
}

fn publish(store: &LocalPackageStore, fixture: &Fixture) {
    let mut writer = store.begin(&fixture.batch).unwrap();
    for (page, encoded) in fixture.batch.pages.iter().zip(&fixture.pages) {
        writer.write_page(page, encoded).unwrap();
    }
    writer.finish().unwrap();
}

fn complete_resumable(store: &LocalPackageStore, fixture: &Fixture) {
    let mut writer = store.begin_resumable(&fixture.batch).unwrap();
    let verified = writer.verified_pages() as usize;
    assert!(verified <= fixture.batch.pages.len());
    for (page, encoded) in fixture.batch.pages[verified..]
        .iter()
        .zip(&fixture.pages[verified..])
    {
        writer.write_page(page, encoded).unwrap();
    }
    Box::new(writer).finish().unwrap();
    assert_eq!(
        store.verify(&fixture.batch.package_digest).unwrap(),
        fixture.batch
    );
}

fn open_store(
    root: impl AsRef<std::path::Path>,
    config: LocalReplicationConfig,
) -> LocalPackageStore {
    LocalPackageStore::open(
        root,
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        config,
    )
    .unwrap()
}

fn test_config() -> LocalReplicationConfig {
    LocalReplicationConfig {
        capacity_emergency_reserve_bytes: 0,
        ..LocalReplicationConfig::default()
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
