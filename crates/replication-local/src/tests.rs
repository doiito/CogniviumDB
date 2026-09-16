use std::{fs, io::Write, time::Duration};

use cognivium_common::{Deadline, Digest, SharedMemoryBudget};
use cognivium_replication_api::{
    LineageId, PackageSink, PackageSource, REPLICATION_FORMAT_VERSION, ReplicationBatch, SourceId,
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
