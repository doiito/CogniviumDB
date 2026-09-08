use std::fs;

use cognivium_storage_api::{Mutation, MutationBatch};
use cognivium_types::ResourceId;

use super::*;

fn publish(
    storage: &LocalStorage,
    seq: u64,
    id: &ResourceId,
    type_url: &str,
    operation: MutationOperation,
    payload: &[u8],
) {
    let batch = MutationBatch {
        mutations: vec![Mutation {
            resource_id: id.clone(),
            type_url: type_url.into(),
            schema_version: 1,
            operation,
            payload: payload.to_vec(),
        }],
    };
    let prepared = storage.prepare(&batch).unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(seq),
                durable_lsn: seq,
            },
        )
        .unwrap();
}

#[test]
fn contract_preserves_snapshots_delete_batch_scan_and_columnar_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    let id = ResourceId::parse("resource-1").unwrap();
    publish(
        &storage,
        1,
        &id,
        "cognivium.test",
        MutationOperation::Put,
        b"v1",
    );
    publish(
        &storage,
        2,
        &id,
        "cognivium.test",
        MutationOperation::Put,
        b"v2",
    );
    let pinned = storage.snapshot(CommitSeq(2)).unwrap();
    publish(
        &storage,
        3,
        &id,
        "cognivium.test",
        MutationOperation::Delete,
        b"",
    );
    assert_eq!(
        storage.snapshot(CommitSeq(1)).unwrap().get(&id).unwrap(),
        Some(b"v1".to_vec())
    );
    assert_eq!(pinned.get(&id).unwrap(), Some(b"v2".to_vec()));
    assert_eq!(
        storage.snapshot(CommitSeq(3)).unwrap().get(&id).unwrap(),
        None
    );
    storage.checkpoint(CommitSeq(3)).unwrap();
    assert_eq!(pinned.get(&id).unwrap(), Some(b"v2".to_vec()));
    let manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(directory.path().join("base/MANIFEST.json")).unwrap())
            .unwrap();
    assert_eq!(manifest["format_version"], 2);
    assert!(manifest["segment"].as_str().unwrap().ends_with(".cvseg"));
    drop(storage);

    let reopened = LocalStorage::open(directory.path()).unwrap();
    assert_eq!(reopened.head().unwrap(), CommitSeq(3));
    assert_eq!(
        reopened.snapshot(CommitSeq(1)).unwrap().get(&id).unwrap(),
        Some(b"v1".to_vec())
    );
    assert!(
        reopened
            .snapshot(CommitSeq(3))
            .unwrap()
            .scan_type("cognivium.test")
            .unwrap()
            .is_empty()
    );
}

#[test]
fn post_checkpoint_delta_merges_and_early_batch_stop_is_honored() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    for seq in 1..=4 {
        let id = ResourceId::parse(format!("resource-{seq}")).unwrap();
        publish(
            &storage,
            seq,
            &id,
            "cognivium.test",
            MutationOperation::Put,
            format!("v{seq}").as_bytes(),
        );
    }
    storage.checkpoint(CommitSeq(3)).unwrap();
    let snapshot = storage.snapshot(CommitSeq(4)).unwrap();
    assert_eq!(snapshot.scan_type("cognivium.test").unwrap().len(), 4);
    let mut batches = 0;
    snapshot
        .scan_type_batches("cognivium.test", 1, &mut |batch| {
            batches += 1;
            assert_eq!(batch.len(), 1);
            Ok(false)
        })
        .unwrap();
    assert_eq!(batches, 1);
    assert!(
        snapshot
            .scan_type_batches("cognivium.test", 0, &mut |_| Ok(true))
            .is_err()
    );
}

#[test]
fn invalid_batch_sequence_and_manifest_corruption_fail_closed() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    let id = ResourceId::parse("same").unwrap();
    let duplicate = MutationBatch {
        mutations: vec![
            Mutation {
                resource_id: id.clone(),
                type_url: "test".into(),
                schema_version: 1,
                operation: MutationOperation::Put,
                payload: vec![1],
            },
            Mutation {
                resource_id: id.clone(),
                type_url: "test".into(),
                schema_version: 1,
                operation: MutationOperation::Put,
                payload: vec![2],
            },
        ],
    };
    assert!(storage.prepare(&duplicate).is_err());
    let empty = storage.prepare(&MutationBatch::default()).unwrap();
    assert_eq!(
        storage
            .publish(
                empty,
                CommitReceipt {
                    commit_seq: CommitSeq(2),
                    durable_lsn: 2,
                },
            )
            .unwrap_err()
            .code,
        "COMMIT_SEQUENCE_GAP"
    );
    publish(&storage, 1, &id, "test", MutationOperation::Put, b"value");
    storage.checkpoint(CommitSeq(1)).unwrap();
    let files = storage.backup_files().unwrap();
    let segment = files
        .iter()
        .find(|path| path.extension().is_some_and(|value| value == "cvseg"))
        .unwrap();
    let mut bytes = fs::read(segment).unwrap();
    bytes[64] ^= 1;
    fs::write(segment, bytes).unwrap();
    drop(storage);
    assert_eq!(
        LocalStorage::open(directory.path()).unwrap_err().code,
        "STORAGE_CORRUPT"
    );
}

#[test]
fn legacy_json_checkpoint_opens_and_next_checkpoint_migrates_to_v2() {
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().join("base");
    fs::create_dir(&base).unwrap();
    let legacy = serde_json::to_vec(&serde_json::json!({
        "magic": "COGNIVIUM-BASE-1",
        "commit_seq": 2,
        "versions": {
            "legacy-resource": [
                {
                    "commit_seq": 1,
                    "type_url": "legacy.type",
                    "schema_version": 1,
                    "operation": "put",
                    "payload": [108, 101, 103, 97, 99, 121]
                },
                {
                    "commit_seq": 2,
                    "type_url": "legacy.type",
                    "schema_version": 1,
                    "operation": "delete",
                    "payload": [105, 103, 110, 111, 114, 101, 100]
                }
            ]
        }
    }))
    .unwrap();
    let segment_name = "CHECKPOINT-000001.segment";
    fs::write(base.join(segment_name), &legacy).unwrap();
    let legacy_manifest = Manifest {
        format_version: 1,
        generation: 1,
        commit_seq: CommitSeq(2),
        segment: segment_name.into(),
        bytes: legacy.len() as u64,
        digest: Digest::blake3(&legacy),
        crc32: crc32fast::hash(&legacy),
        row_count: 0,
    };
    fs::write(
        base.join("MANIFEST.json"),
        manifest::encode(&legacy_manifest).unwrap(),
    )
    .unwrap();

    let storage = LocalStorage::open(directory.path()).unwrap();
    let id = ResourceId::parse("legacy-resource").unwrap();
    assert_eq!(
        storage.snapshot(CommitSeq(1)).unwrap().get(&id).unwrap(),
        Some(b"legacy".to_vec())
    );
    assert_eq!(
        storage.snapshot(CommitSeq(2)).unwrap().get(&id).unwrap(),
        None
    );
    storage.checkpoint(CommitSeq(2)).unwrap();
    drop(storage);
    let migrated: serde_json::Value =
        serde_json::from_slice(&fs::read(base.join("MANIFEST.json")).unwrap()).unwrap();
    assert_eq!(migrated["format_version"], 2);
    assert_eq!(
        LocalStorage::open(directory.path())
            .unwrap()
            .head()
            .unwrap(),
        CommitSeq(2)
    );
}
