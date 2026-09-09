use super::*;
use cognivium_storage_api::Mutation;
use cognivium_types::ResourceId;

fn batch() -> MutationBatch {
    MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse("prepared").unwrap(),
            type_url: "test".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: vec![42; 4096],
        }],
    }
}

fn receipt(seq: u64) -> CommitReceipt {
    CommitReceipt {
        commit_seq: CommitSeq(seq),
        durable_lsn: seq,
    }
}

#[test]
fn reserved_candidate_is_invisible_and_install_needs_no_free_budget() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    let old = storage.snapshot(CommitSeq(0)).unwrap();
    let input = batch();
    let id = &input.mutations[0].resource_id;
    let prepared = storage.prepare(&input).unwrap();
    assert_eq!(prepared.mutation_count(), 1);
    assert_eq!(prepared.commit_seq(), CommitSeq(1));
    let prepared = prepared.into_any().downcast::<Prepared>().unwrap();
    let payload = prepared.candidate.snapshot().cursor().next().unwrap();
    let pointer = payload.payload.as_ptr();
    assert_eq!(old.get(id).unwrap(), None);
    assert_eq!(
        storage.snapshot(CommitSeq(0)).unwrap().get(id).unwrap(),
        None
    );
    assert!(storage.snapshot(CommitSeq(1)).is_err());
    assert!(
        storage
            .maintenance_snapshot()
            .unwrap()
            .prepared_write_pending
    );
    let used = storage.delta_budget.usage().used;
    let remaining = storage
        .delta_budget
        .reserve(storage.delta_budget.usage().limit - used)
        .unwrap();
    storage.publish(prepared, receipt(1)).unwrap();
    assert_eq!(
        storage.delta_budget.usage().used,
        storage.delta_budget.usage().limit
    );
    assert_eq!(
        storage
            .read_state()
            .unwrap()
            .delta
            .snapshot()
            .cursor()
            .next()
            .unwrap()
            .payload
            .as_ptr(),
        pointer
    );
    assert_eq!(old.get(id).unwrap(), None);
    assert_eq!(
        storage.snapshot(CommitSeq(1)).unwrap().get(id).unwrap(),
        Some(vec![42; 4096])
    );
    assert!(
        !storage
            .maintenance_snapshot()
            .unwrap()
            .prepared_write_pending
    );
    drop(remaining);
}

#[test]
fn pending_permit_rejects_competing_mutations_but_not_readers_and_metrics() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    let prepared = storage.prepare(&batch()).unwrap();
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let errors = [
                    storage.prepare(&MutationBatch::default()).unwrap_err(),
                    storage.flush_delta().unwrap_err(),
                    storage.compact_delta().unwrap_err(),
                    storage.checkpoint(CommitSeq(0)).unwrap_err(),
                    storage.augment_history(CommitSeq(0), []).unwrap_err(),
                    storage.reclaim_storage().unwrap_err(),
                    storage.backup_view().unwrap_err(),
                ];
                for error in errors {
                    assert_eq!(error.code, "STORAGE_WRITE_PENDING");
                    assert!(error.retryable);
                }
                assert!(
                    storage
                        .maintenance_snapshot()
                        .unwrap()
                        .prepared_write_pending
                );
                assert_eq!(storage.head().unwrap(), CommitSeq(0));
                assert!(
                    storage
                        .snapshot(CommitSeq(0))
                        .unwrap()
                        .scan_type("test")
                        .unwrap()
                        .is_empty()
                );
            })
            .join()
            .unwrap();
        scope
            .spawn(|| storage.publish(prepared, receipt(1)).unwrap())
            .join()
            .unwrap();
    });
    assert!(
        !storage
            .maintenance_snapshot()
            .unwrap()
            .prepared_write_pending
    );
    storage.flush_delta().unwrap();
    drop(storage);
    assert_eq!(
        LocalStorage::open(dir.path()).unwrap().head().unwrap(),
        CommitSeq(1)
    );
}

#[test]
fn cancellation_releases_candidate_and_permit_even_after_storage_drop() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    let budget = storage.delta_budget.clone();
    let prepared = storage.prepare(&batch()).unwrap();
    assert!(budget.usage().used > 4096);
    drop(prepared);
    assert_eq!(budget.usage().used, 0);
    assert_eq!(storage.head().unwrap(), CommitSeq(0));
    let prepared = storage.prepare(&batch()).unwrap();
    drop(storage);
    assert!(budget.usage().used > 4096);
    drop(prepared);
    assert_eq!(budget.usage().used, 0);
    let reopened = LocalStorage::open(dir.path()).unwrap();
    assert_eq!(reopened.head().unwrap(), CommitSeq(0));
    reopened
        .publish(reopened.prepare(&batch()).unwrap(), receipt(1))
        .unwrap();
}

#[test]
fn wrong_owner_receipt_and_provider_are_never_rebuilt_or_published() {
    #[derive(Debug)]
    struct Fake;
    impl PreparedWrite for Fake {
        fn mutation_count(&self) -> usize {
            1
        }
        fn commit_seq(&self) -> CommitSeq {
            CommitSeq(1)
        }
        fn into_any(self: Box<Self>) -> Box<dyn std::any::Any + Send> {
            self
        }
    }
    let a_dir = tempfile::tempdir().unwrap();
    let b_dir = tempfile::tempdir().unwrap();
    let a = LocalStorage::open(a_dir.path()).unwrap();
    let b = LocalStorage::open(b_dir.path()).unwrap();
    let a_write = a.prepare(&batch()).unwrap();
    let b_write = b.prepare(&batch()).unwrap();
    assert_eq!(
        a.publish(b_write, receipt(1)).unwrap_err().code,
        "INVALID_PREPARED_WRITE"
    );
    assert!(a.maintenance_snapshot().unwrap().prepared_write_pending);
    assert!(!b.maintenance_snapshot().unwrap().prepared_write_pending);
    assert_eq!(b.delta_budget.usage().used, 0);
    assert_eq!(
        a.publish(Box::new(Fake), receipt(1)).unwrap_err().code,
        "INVALID_PREPARED_WRITE"
    );
    assert!(a.maintenance_snapshot().unwrap().prepared_write_pending);
    drop(a_write);
    for invalid in [
        receipt(0),
        receipt(2),
        CommitReceipt {
            commit_seq: CommitSeq(1),
            durable_lsn: 0,
        },
    ] {
        assert!(a.publish(a.prepare(&batch()).unwrap(), invalid).is_err());
        assert_eq!(a.head().unwrap(), CommitSeq(0));
        assert_eq!(a.delta_budget.usage().used, 0);
        assert!(!a.maintenance_snapshot().unwrap().prepared_write_pending);
    }
    a.publish(a.prepare(&batch()).unwrap(), receipt(1)).unwrap();
}

#[test]
fn invalid_input_cancels_permit_and_preparation_can_flush_committed_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        memtable_retained_hard_bytes: 7000,
        ..Default::default()
    };
    let storage = LocalStorage::open_with_config(dir.path(), config).unwrap();
    let mut invalid = batch();
    invalid.mutations[0].schema_version = 0;
    assert!(storage.prepare(&invalid).is_err());
    assert!(
        !storage
            .maintenance_snapshot()
            .unwrap()
            .prepared_write_pending
    );
    storage
        .publish(storage.prepare(&batch()).unwrap(), receipt(1))
        .unwrap();
    assert_eq!(
        storage
            .maintenance_snapshot()
            .unwrap()
            .durable_delta_watermark,
        CommitSeq(0)
    );
    let prepared = storage.prepare(&batch()).unwrap();
    // A second 4KiB payload cannot coexist in 7KiB; prepare flushes the
    // committed first version, then owns only the second in the retained pool.
    let metrics = storage.maintenance_snapshot().unwrap();
    assert_eq!(metrics.durable_delta_watermark, CommitSeq(1));
    assert_eq!(metrics.logical_head, CommitSeq(1));
    assert!(metrics.prepared_write_pending);
    storage.publish(prepared, receipt(2)).unwrap();
    assert_eq!(storage.head().unwrap(), CommitSeq(2));
}
