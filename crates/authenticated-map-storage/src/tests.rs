use super::*;
use cognivium_authenticated_map::{
    AuthenticatedProof, AuthenticatedValues, MAXIMUM_VALUE_BYTES, MapKey, OWNED_SHAPE_BYTES,
    empty_root,
};
use cognivium_storage_api::{SnapshotBatchVisitor, SnapshotRow, StorageEngine};
use cognivium_storage_local::{LocalStorage, LocalStorageConfig};
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

fn memory() -> SharedMemoryBudget {
    SharedMemoryBudget::new(8 * 1024 * 1024)
}
fn work() -> ResourceBudget {
    ResourceBudget::new(4096, 1024 * 1024, Deadline::after(Duration::from_secs(30)))
}
fn key(index: u8) -> MapKey {
    [index; 32]
}
fn publish(storage: &LocalStorage, seq: u64, batch: &MutationBatch) {
    let prepared = storage.prepare(batch).unwrap();
    assert_eq!(prepared.commit_seq(), CommitSeq(seq));
    storage
        .publish(
            prepared,
            cognivium_storage_api::CommitReceipt {
                commit_seq: CommitSeq(seq),
                durable_lsn: seq,
            },
        )
        .unwrap();
}
fn update(
    storage: &LocalStorage,
    head: u64,
    root: NodeDigest,
    key: MapKey,
    value: &[u8],
) -> (PreparedUpdate, PreparedNodeBatch) {
    let snapshot = storage.snapshot(CommitSeq(head)).unwrap();
    let source = SnapshotNodeSource::new(snapshot.as_ref(), CommitSeq(head), None);
    let memory = memory();
    let mut work = work();
    let proof = AuthenticatedProof::load(root, key, &source, &memory, &mut work).unwrap();
    let update = proof.prepare_update(value, &memory, &mut work).unwrap();
    let batch = PreparedNodeBatch::new(&update, &memory, &mut work).unwrap();
    (update, batch)
}
fn read(storage: &LocalStorage, head: u64, root: NodeDigest, key: MapKey) -> AuthenticatedProof {
    let snapshot = storage.snapshot(CommitSeq(head)).unwrap();
    AuthenticatedProof::load(
        root,
        key,
        &SnapshotNodeSource::new(snapshot.as_ref(), CommitSeq(head), None),
        &memory(),
        &mut work(),
    )
    .unwrap()
}
fn tier(storage: &LocalStorage, head: u64, name: &str) {
    match name {
        "run" => {
            storage.flush_delta().unwrap();
        }
        "base" => {
            storage.checkpoint(CommitSeq(head)).unwrap();
        }
        _ => {}
    }
}
fn root_marker(root: NodeDigest) -> Mutation {
    Mutation {
        resource_id: ResourceId::parse("test:current-label-root").unwrap(),
        type_url: "test.root".into(),
        schema_version: 1,
        operation: MutationOperation::Put,
        payload: root.to_vec(),
    }
}

#[test]
fn actual_delta_run_base_nodes_reopen_and_old_roots_remain_immutable() {
    for name in ["delta", "run", "base"] {
        let directory = tempfile::tempdir().unwrap();
        let storage = LocalStorage::open(directory.path()).unwrap();
        let (first, batch) = update(&storage, 0, empty_root(), key(1), b"owner-a");
        let root1 = first.root();
        publish(&storage, 1, batch.batch());
        tier(&storage, 1, name);
        assert_eq!(
            read(&storage, 1, root1, key(1)).value(),
            Some(b"owner-a".as_slice())
        );
        let old = storage.snapshot(CommitSeq(1)).unwrap();
        let (next, batch) = update(&storage, 1, root1, key(2), b"owner-b");
        let root2 = next.root();
        publish(&storage, 2, batch.batch());
        let (next, batch) = update(&storage, 2, root2, key(1), b"revoked");
        let root3 = next.root();
        publish(&storage, 3, batch.batch());
        assert_eq!(
            read(&storage, 3, root3, key(1)).value(),
            Some(b"revoked".as_slice())
        );
        assert_eq!(
            read(&storage, 3, root3, key(2)).value(),
            Some(b"owner-b".as_slice())
        );
        assert_eq!(
            read(&storage, 3, root1, key(1)).value(),
            Some(b"owner-a".as_slice())
        );
        let old_source = SnapshotNodeSource::new(old.as_ref(), CommitSeq(1), None);
        assert_eq!(
            AuthenticatedProof::load(root1, key(1), &old_source, &memory(), &mut work())
                .unwrap()
                .value(),
            Some(b"owner-a".as_slice())
        );
        assert!(
            AuthenticatedProof::load(root3, key(1), &old_source, &memory(), &mut work()).is_err()
        );
        drop(old);
        // This storage-only contract flushes every remaining delta before a
        // real close/reopen. It does not pretend to exercise an Engine WAL.
        storage.flush_delta().unwrap();
        drop(storage);
        let reopened = LocalStorage::open(directory.path()).unwrap();
        assert_eq!(reopened.head().unwrap(), CommitSeq(3));
        assert_eq!(
            read(&reopened, 3, root3, key(1)).value(),
            Some(b"revoked".as_slice())
        );
        assert_eq!(
            read(&reopened, 3, root1, key(1)).value(),
            Some(b"owner-a".as_slice())
        );
    }
}

#[test]
fn actual_delta_run_base_value_batches_match_membership_and_absence() {
    for name in ["delta", "run", "base"] {
        let directory = tempfile::tempdir().unwrap();
        let storage = LocalStorage::open(directory.path()).unwrap();
        let mut root = empty_root();
        for index in 1..=32_u8 {
            let (update, batch) =
                update(&storage, u64::from(index - 1), root, key(index), &[index]);
            root = update.root();
            publish(&storage, u64::from(index), batch.batch());
        }
        tier(&storage, 32, name);
        let snapshot = storage.snapshot(CommitSeq(32)).unwrap();
        let source = SnapshotNodeSource::new(snapshot.as_ref(), CommitSeq(32), None);
        let keys = [key(1), key(16), key(32), key(33), key(16)];
        let mut work = ResourceBudget::new(
            10_000,
            16 * 1024 * 1024,
            Deadline::after(Duration::from_secs(30)),
        );
        let values = AuthenticatedValues::load(root, &keys, &source, &memory(), &mut work).unwrap();
        assert_eq!(values.value(0), Some(Some([1].as_slice())), "{name}");
        assert_eq!(values.value(1), Some(Some([16].as_slice())), "{name}");
        assert_eq!(values.value(2), Some(Some([32].as_slice())), "{name}");
        assert_eq!(values.value(3), Some(None), "{name}");
        assert_eq!(values.value(4), Some(Some([16].as_slice())), "{name}");
    }
}

#[test]
fn prepared_nodes_join_one_real_atomic_storage_batch_and_drop_cancels() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    let (update, batch) = update(&storage, 0, empty_root(), key(1), b"label");
    let root = update.root();
    let memory = memory();
    let _combined_owner = memory.reserve(MUTATION_SHAPE_BYTES + 1024).unwrap();
    let mut combined = batch.batch().clone();
    combined.mutations.push(root_marker(root));
    let prepared = storage.prepare(&combined).unwrap();
    assert_eq!(storage.head().unwrap(), CommitSeq(0));
    drop(prepared);
    assert!(
        storage
            .snapshot(CommitSeq(0))
            .unwrap()
            .get_row(&node_id(&root))
            .unwrap()
            .is_none()
    );
    publish(&storage, 1, &combined);
    assert_eq!(
        read(&storage, 1, root, key(1)).value(),
        Some(b"label".as_slice())
    );
    assert_eq!(
        storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get_row(&ResourceId::parse("test:current-label-root").unwrap())
            .unwrap()
            .unwrap()
            .payload,
        root
    );
    storage.checkpoint(CommitSeq(1)).unwrap();
    drop(storage);
    let reopened = LocalStorage::open(directory.path()).unwrap();
    assert_eq!(
        read(&reopened, 1, root, key(1)).value(),
        Some(b"label".as_slice())
    );
}

#[test]
fn oversize_and_remaining_read_budget_reject_before_payload_materialization_in_each_tier() {
    for name in ["delta", "run", "base"] {
        for extra in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let mut config = LocalStorageConfig::default();
            config.columnar.max_cached_row_group_bytes = 1;
            let storage = LocalStorage::open_with_config(directory.path(), config).unwrap();
            let (update, batch) = update(
                &storage,
                0,
                empty_root(),
                key(1),
                &vec![7; MAXIMUM_VALUE_BYTES],
            );
            let root = update.root();
            if extra {
                let batch = MutationBatch {
                    mutations: vec![Mutation {
                        resource_id: node_id(&root),
                        type_url: NODE_TYPE_URL.into(),
                        schema_version: 1,
                        operation: MutationOperation::Put,
                        payload: vec![0; MAXIMUM_NODE_BYTES + 1],
                    }],
                };
                publish(&storage, 1, &batch);
            } else {
                publish(&storage, 1, batch.batch());
            }
            tier(&storage, 1, name);
            let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
            let source = SnapshotNodeSource::new(snapshot.as_ref(), CommitSeq(1), None);
            let before = storage.maintenance_snapshot().unwrap();
            let mut budget = ResourceBudget::new(
                10,
                (MAXIMUM_NODE_BYTES - 1) as u64,
                Deadline::after(Duration::from_secs(30)),
            );
            let error = AuthenticatedProof::load(root, key(1), &source, &memory(), &mut budget)
                .unwrap_err();
            assert_eq!(error, MapError::BoundaryExceeded);
            let after = storage.maintenance_snapshot().unwrap();
            assert_eq!(
                after.lazy_payload_materializations, before.lazy_payload_materializations,
                "{name}/{extra}"
            );
            assert_eq!(
                after.lazy_payload_read_bytes, before.lazy_payload_read_bytes,
                "{name}/{extra}"
            );
            assert_eq!(
                after.lazy_payload_materialized_bytes, before.lazy_payload_materialized_bytes,
                "{name}/{extra}"
            );
            if !extra {
                let exact = read(&storage, 1, root, key(1));
                assert_eq!(exact.value().unwrap().len(), MAXIMUM_VALUE_BYTES);
            }
        }
    }
}

#[test]
fn crc_valid_wrong_content_or_metadata_cannot_become_authenticated_labels() {
    for violation in ["content", "type", "schema", "future"] {
        let directory = tempfile::tempdir().unwrap();
        let storage = LocalStorage::open(directory.path()).unwrap();
        let (update, batch) = update(&storage, 0, empty_root(), key(1), b"private");
        let root = update.root();
        let mut damaged = batch.batch().clone();
        let mutation = &mut damaged.mutations[0];
        match violation {
            "content" => {
                *mutation.payload.last_mut().unwrap() ^= 1;
            }
            "type" => mutation.type_url = "other.type".into(),
            "schema" => mutation.schema_version = 2,
            _ => {}
        }
        let seq = if violation == "future" {
            publish(
                &storage,
                1,
                &MutationBatch {
                    mutations: vec![root_marker(empty_root())],
                },
            );
            2
        } else {
            1
        };
        publish(&storage, seq, &damaged);
        storage.flush_delta().unwrap();
        let snapshot = storage.snapshot(CommitSeq(seq)).unwrap();
        let claimed = CommitSeq(1);
        let source = SnapshotNodeSource::new(snapshot.as_ref(), claimed, None);
        assert!(
            AuthenticatedProof::load(root, key(1), &source, &memory(), &mut work()).is_err(),
            "{violation}"
        );
    }
}

#[test]
fn unsupported_reader_never_falls_back_and_wrong_identity_never_reaches_visitor() {
    struct Old;
    impl SnapshotReader for Old {
        fn get_row(&self, _: &ResourceId) -> cognivium_common::Result<Option<SnapshotRow>> {
            panic!("unbounded point fallback must not occur")
        }
        fn scan_type_batches(
            &self,
            _: &str,
            _: usize,
            _: &mut SnapshotBatchVisitor<'_>,
        ) -> cognivium_common::Result<()> {
            panic!("scan fallback must not occur")
        }
    }
    let source = SnapshotNodeSource::new(&Old, CommitSeq(1), None);
    assert_eq!(
        AuthenticatedProof::load([1; 32], key(1), &source, &memory(), &mut work()).unwrap_err(),
        MapError::Unsupported
    );
    assert_eq!(
        AuthenticatedValues::load([1; 32], &[key(1)], &source, &memory(), &mut work()).unwrap_err(),
        MapError::Unsupported
    );
    struct Wrong(AtomicUsize);
    impl SnapshotReader for Wrong {
        fn get_row(&self, _: &ResourceId) -> cognivium_common::Result<Option<SnapshotRow>> {
            panic!("unbounded fallback")
        }
        fn get_row_with_payload_limit(
            &self,
            _: &ResourceId,
            _: usize,
            _: PointBatchOptions,
        ) -> cognivium_common::Result<Option<SnapshotRow>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(Some(SnapshotRow {
                resource_id: ResourceId::parse("wrong-identity").unwrap(),
                commit_seq: CommitSeq(1),
                type_url: NODE_TYPE_URL.into(),
                schema_version: 1,
                payload: vec![0; 43],
            }))
        }
        fn get_rows_with_payload_limits(
            &self,
            _: &[ResourceId],
            _: usize,
            _: usize,
            _: PointBatchOptions,
        ) -> cognivium_common::Result<Vec<Option<SnapshotRow>>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(vec![Some(SnapshotRow {
                resource_id: ResourceId::parse("wrong-identity").unwrap(),
                commit_seq: CommitSeq(1),
                type_url: NODE_TYPE_URL.into(),
                schema_version: 1,
                payload: vec![0; 43],
            })])
        }
        fn scan_type_batches(
            &self,
            _: &str,
            _: usize,
            _: &mut SnapshotBatchVisitor<'_>,
        ) -> cognivium_common::Result<()> {
            panic!("scan fallback")
        }
    }
    let wrong = Wrong(AtomicUsize::new(0));
    let source = SnapshotNodeSource::new(&wrong, CommitSeq(1), None);
    let mut visited = false;
    assert_eq!(
        source.visit_node(&[1; 32], 100, work().deadline(), &mut |_| {
            visited = true;
            Ok(())
        }),
        Err(MapError::InvalidNode)
    );
    assert!(!visited);
    assert_eq!(wrong.0.load(Ordering::Relaxed), 1);
    assert_eq!(
        source.visit_nodes(&[[1; 32]], 100, 100, work().deadline(), &mut |_, _| {
            visited = true;
            Ok(())
        }),
        Err(MapError::InvalidNode)
    );
    assert!(!visited);
    assert_eq!(wrong.0.load(Ordering::Relaxed), 2);
}

#[test]
fn node_batch_owns_shared_parent_allocations_through_storage_preparation() {
    let memory = SharedMemoryBudget::new(2 * OWNED_SHAPE_BYTES + MUTATION_SHAPE_BYTES);
    let proof =
        AuthenticatedProof::from_nodes(empty_root(), key(1), &[], &memory, &mut work()).unwrap();
    let update = proof
        .prepare_update(b"value", &memory, &mut work())
        .unwrap();
    let batch = PreparedNodeBatch::new(&update, &memory, &mut work()).unwrap();
    assert_eq!(memory.usage().used, memory.usage().limit);
    assert_eq!(
        PreparedNodeBatch::new(&update, &memory, &mut work()).unwrap_err(),
        MapError::MemoryBudgetExceeded
    );
    drop(batch);
    assert_eq!(memory.usage().used, 2 * OWNED_SHAPE_BYTES);
    let mut exhausted = ResourceBudget::new(0, 1000, work().deadline());
    assert_eq!(
        PreparedNodeBatch::new(&update, &memory, &mut exhausted).unwrap_err(),
        MapError::WorkBudgetExceeded
    );
    assert_eq!(memory.usage().used, 2 * OWNED_SHAPE_BYTES);
    let mut expired = ResourceBudget::new(10, 1000, Deadline::after(Duration::ZERO));
    assert_eq!(
        PreparedNodeBatch::new(&update, &memory, &mut expired).unwrap_err(),
        MapError::DeadlineExceeded
    );
    drop(update);
    drop(proof);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn storage_failures_preserve_deadline_budget_and_source_classes() {
    use cognivium_common::StableError;

    assert_eq!(
        storage_error(StableError::new("IO_OPERATION_LIMIT", "fixed limit")),
        MapError::WorkBudgetExceeded
    );
    assert_eq!(
        storage_error(StableError::new("IO_ADMISSION_TIMEOUT", "deadline")),
        MapError::DeadlineExceeded
    );
    assert_eq!(
        storage_error(StableError {
            code: "TRANSIENT_SOURCE".into(),
            message: "retry".into(),
            retryable: true,
        }),
        MapError::WorkBudgetExceeded
    );
    assert_eq!(
        storage_error(StableError::new("PERMANENT_SOURCE", "unavailable")),
        MapError::SourceUnavailable
    );
}

#[test]
fn physical_read_observer_is_forwarded_and_debug_does_not_expose_label_bytes() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    let (update, batch) = update(&storage, 0, empty_root(), key(1), b"private-owner-value");
    let root = update.root();
    publish(&storage, 1, batch.batch());
    storage.checkpoint(CommitSeq(1)).unwrap();
    let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
    let observer = ReadOperationObserver::new();
    let source = SnapshotNodeSource::new(snapshot.as_ref(), CommitSeq(1), Some(observer.clone()));
    AuthenticatedProof::load(root, key(1), &source, &memory(), &mut work()).unwrap();
    let receipt = observer.receipt();
    assert!(receipt.source_calls + receipt.resident_calls > 0);
    for debug in [format!("{source:?}"), format!("{batch:?}")] {
        assert!(!debug.contains("private-owner-value"));
    }
}
