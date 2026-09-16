use std::{fs, io::Write};

use cognivium_common::Digest;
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
