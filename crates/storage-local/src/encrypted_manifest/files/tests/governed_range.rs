use super::*;
use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget, SharedResourceBudget};
use cognivium_storage_api::GovernedIdRangeRequest;

fn request() -> GovernedIdRangeRequest {
    let memory = SharedMemoryBudget::new(8 * 1024 * 1024);
    let work = SharedResourceBudget::new(
        ResourceBudget::new(1000, 65536, Deadline::unbounded()),
        &memory,
    )
    .unwrap();
    GovernedIdRangeRequest {
        lower_inclusive: ResourceId::parse("secure-a").unwrap(),
        upper_exclusive: ResourceId::parse("secure-z").unwrap(),
        after: None,
        max_rows: 1,
        max_scanned_ids: 1,
        max_materialized_bytes: 4096,
        max_row_payload_bytes: None,
        work,
        memory,
        observer: None,
    }
}
fn batch(items: &[(&str, MutationOperation, u8)]) -> MutationBatch {
    MutationBatch {
        mutations: items
            .iter()
            .map(|(id, op, marker)| Mutation {
                resource_id: ResourceId::parse(*id).unwrap(),
                type_url: "secure.range".into(),
                schema_version: 1,
                operation: *op,
                payload: if *op == MutationOperation::Put {
                    vec![*marker; 64]
                } else {
                    Vec::new()
                },
            })
            .collect(),
    }
}

#[test]
fn owned_range_keeps_authenticated_encrypted_run_pin_and_reopens_read_only() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let config = LocalStorageConfig {
        freeze_rows: 2,
        columnar: ColumnarLimits {
            row_group_rows: 2,
            max_cached_row_group_bytes: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = Arc::new(TestProvider::new());
    let (owner, _) = EncryptedManifestFiles::initialize(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    drop(owner);
    let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        trusted_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    let initial = batch(&[
        ("secure-a", MutationOperation::Put, 1),
        ("secure-b", MutationOperation::Put, 1),
    ]);
    let prepared = storage.prepare(&initial).unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(1),
                durable_lsn: 1,
            },
        )
        .unwrap();
    let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
    let requested = request();
    let mut cursor = snapshot.open_governed_id_range(&requested).unwrap();
    drop(snapshot);
    let first = cursor.next_page().unwrap().unwrap();
    assert_eq!(first.rows()[0].resource_id.as_str(), "secure-a");
    assert_eq!(first.rows()[0].payload, vec![1; 64]);
    assert!(first.read().operation.source_calls > 0);
    assert!(first.read().operation.source_completed_bytes > 0);
    // The existing encrypted source uses ByteSource's default observation:
    // logical reads are known, per-request physical backend evidence is not.
    assert!(first.read().operation.backend.is_none());
    let next = batch(&[
        ("secure-a", MutationOperation::Delete, 0),
        ("secure-c", MutationOperation::Put, 2),
    ]);
    let prepared = storage.prepare(&next).unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(2),
                durable_lsn: 2,
            },
        )
        .unwrap();
    let second = cursor.next_page().unwrap().unwrap();
    assert_eq!(second.rows()[0].resource_id.as_str(), "secure-b");
    assert_eq!(second.rows()[0].commit_seq, CommitSeq(1));
    assert!(cursor.next_page().unwrap().is_none());
    drop(cursor);
    drop(first);
    drop(second);
    drop(requested);
    assert!(!directory.path().join("base/MANIFEST.json").exists());
    drop(storage);
    let reopened = LocalStorage::open_existing_encrypted_read_only_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    let snapshot = reopened.snapshot(CommitSeq(2)).unwrap();
    let requested = request();
    let mut cursor = snapshot.open_governed_id_range(&requested).unwrap();
    drop(snapshot);
    drop(reopened);
    let mut ids = Vec::new();
    let mut empty = 0;
    while let Some(page) = cursor.next_page().unwrap() {
        assert_eq!(page.processed_ids(), 1);
        if page.rows().is_empty() {
            empty += 1;
        }
        ids.extend(page.rows().iter().map(|row| {
            (
                row.resource_id.as_str().to_owned(),
                row.commit_seq.0,
                row.payload[0],
            )
        }));
    }
    assert_eq!(
        ids,
        vec![("secure-b".into(), 1, 1), ("secure-c".into(), 2, 2)]
    );
    assert_eq!(empty, 1);
    let memory = requested.memory.clone();
    drop(cursor);
    drop(requested);
    assert_eq!(memory.usage().used, 0);
}
