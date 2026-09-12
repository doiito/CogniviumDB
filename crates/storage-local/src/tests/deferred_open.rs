use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};

use cognivium_storage_columnar::{ColumnarLimits, PayloadCompression};

use super::*;

fn deferred_config() -> LocalStorageConfig {
    LocalStorageConfig {
        columnar: ColumnarLimits {
            row_group_rows: 2,
            max_cached_row_group_bytes: 1,
            payload_page_bytes: 4 * 1024,
            max_read_extent_bytes: 64 * 1024,
            payload_compression: PayloadCompression::Raw,
            ..ColumnarLimits::default()
        },
        ..LocalStorageConfig::default()
    }
}

fn assert_deferred_only(storage: &LocalStorage, expected_readers: u64) {
    let metrics = storage.maintenance_snapshot().unwrap();
    assert_eq!(metrics.segment_full_opens, 0);
    assert_eq!(metrics.segment_deferred_opens, expected_readers);
    assert_eq!(metrics.segment_full_verifications, 0);
    assert_eq!(metrics.segment_full_verification_failures, 0);
    assert!(metrics.deferred_open_payload_pages >= expected_readers);
    assert!(metrics.deferred_open_payload_bytes > 0);
    assert!(metrics.deferred_open_coalesced_groups >= expected_readers);
    assert_eq!(metrics.deferred_open_legacy_groups, 0);
    assert!(metrics.deferred_open_metadata_bytes > 0);
}

#[test]
fn manifest_bound_base_and_run_reopen_defer_payload_and_remain_queryable() {
    let directory = tempfile::tempdir().unwrap();
    let config = deferred_config();
    let base_id = ResourceId::parse("deferred-base").unwrap();
    let run_id = ResourceId::parse("deferred-run").unwrap();
    let base_payload = vec![0x31; 8 * 1024];
    let run_payload = vec![0x72; 8 * 1024];

    let storage = LocalStorage::open_with_config(directory.path(), config.clone()).unwrap();
    publish(
        &storage,
        1,
        &base_id,
        "deferred.type",
        MutationOperation::Put,
        &base_payload,
    );
    storage.checkpoint(CommitSeq(1)).unwrap();
    publish(
        &storage,
        2,
        &run_id,
        "deferred.type",
        MutationOperation::Put,
        &run_payload,
    );
    storage.flush_delta().unwrap();
    drop(storage);

    let reopened = LocalStorage::open_with_config(directory.path(), config).unwrap();
    assert_deferred_only(&reopened, 2);
    assert_eq!(
        reopened
            .snapshot(CommitSeq(2))
            .unwrap()
            .get(&base_id)
            .unwrap(),
        Some(base_payload)
    );
    assert_eq!(
        reopened
            .snapshot(CommitSeq(2))
            .unwrap()
            .get(&run_id)
            .unwrap(),
        Some(run_payload)
    );

    {
        let state = reopened.read_state().unwrap();
        state.file_view.bases[0].verify().unwrap();
        state.file_view.runs[0].reader().verify().unwrap();
    }
    let verified = reopened.maintenance_snapshot().unwrap();
    assert_eq!(verified.segment_full_verifications, 2);
    assert_eq!(verified.segment_full_verification_failures, 0);
}

#[test]
fn deferred_base_reopen_delays_payload_corruption_until_hit_or_full_verify() {
    let directory = tempfile::tempdir().unwrap();
    let config = deferred_config();
    let safe_id = ResourceId::parse("a-safe").unwrap();
    let damaged_id = ResourceId::parse("z-damaged").unwrap();
    let safe_payload = vec![0x19; 8 * 1024];
    let damaged_payload = (0..8 * 1024)
        .map(|index| 0x80 | (index % 113) as u8)
        .collect::<Vec<_>>();

    let storage = LocalStorage::open_with_config(directory.path(), config.clone()).unwrap();
    publish(
        &storage,
        1,
        &safe_id,
        "deferred.type",
        MutationOperation::Put,
        &safe_payload,
    );
    publish(
        &storage,
        2,
        &damaged_id,
        "deferred.type",
        MutationOperation::Put,
        &damaged_payload,
    );
    storage.checkpoint(CommitSeq(2)).unwrap();
    drop(storage);

    let manifest: crate::manifest::Manifest =
        serde_json::from_slice(&fs::read(directory.path().join("base/MANIFEST.json")).unwrap())
            .unwrap();
    let path = directory
        .path()
        .join("base")
        .join(&manifest.bases[0].file.name);
    let needle = &damaged_payload[256..768];
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).unwrap();
    let payload_offset = bytes
        .windows(needle.len())
        .position(|window| window == needle)
        .expect("raw damaged payload must be present in the segment");
    let corrupt_offset = payload_offset + needle.len() / 2;
    file.seek(SeekFrom::Start(corrupt_offset as u64)).unwrap();
    file.write_all(&[bytes[corrupt_offset] ^ 0x5a]).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let reopened = LocalStorage::open_with_config(directory.path(), config).unwrap();
    assert_deferred_only(&reopened, 1);
    assert_eq!(
        reopened
            .snapshot(CommitSeq(2))
            .unwrap()
            .get(&safe_id)
            .unwrap(),
        Some(safe_payload)
    );
    assert_eq!(
        reopened
            .snapshot(CommitSeq(2))
            .unwrap()
            .get(&damaged_id)
            .unwrap_err()
            .code,
        "COLUMNAR_CORRUPT"
    );
    assert_eq!(
        reopened.verify_active_files().unwrap_err().code,
        "COLUMNAR_CORRUPT"
    );
    let metrics = reopened.maintenance_snapshot().unwrap();
    assert_eq!(metrics.segment_full_verifications, 1);
    assert_eq!(metrics.segment_full_verification_failures, 1);
}
