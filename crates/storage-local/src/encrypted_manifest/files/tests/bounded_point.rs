//! The common point ledger must also bound real encrypted snapshot providers.
use super::*;
use cognivium_common::{Deadline, ResourceBudget};
use cognivium_storage_api::read_point_with_budget;

fn fixture(path: &Path) -> (LocalStorage, LocalStorageConfig, Arc<TestProvider>) {
    write_root(path);
    let config = LocalStorageConfig::default();
    let provider = Arc::new(TestProvider::new());
    let storage = LocalStorage::initialize_empty_encrypted_writable_with_resources(
        path,
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        trusted_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    (storage, config, provider)
}

fn put(storage: &LocalStorage, seq: u64, bytes: usize) {
    let prepared = storage
        .prepare(&MutationBatch {
            mutations: vec![Mutation {
                resource_id: ResourceId::parse("encrypted-budget-point").unwrap(),
                type_url: "encrypted.point".into(),
                schema_version: 1,
                operation: MutationOperation::Put,
                payload: vec![u8::try_from(seq).unwrap(); bytes],
            }],
        })
        .unwrap();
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

fn check(storage: &LocalStorage) {
    let id = ResourceId::parse("encrypted-budget-point").unwrap();
    let current = storage.snapshot(CommitSeq(2)).unwrap();
    let before = storage.maintenance_snapshot().unwrap();
    for bytes in [0, 8191] {
        let mut work = ResourceBudget::new(1, bytes, Deadline::unbounded());
        assert_eq!(
            read_point_with_budget(current.as_ref(), &id, 16384, &mut work)
                .unwrap_err()
                .code,
            "BUDGET_EXCEEDED"
        );
        let after = storage.maintenance_snapshot().unwrap();
        assert_eq!(
            (
                after.lazy_payload_materializations,
                after.lazy_payload_materialized_bytes,
                after.lazy_payload_read_bytes
            ),
            (
                before.lazy_payload_materializations,
                before.lazy_payload_materialized_bytes,
                before.lazy_payload_read_bytes
            )
        );
    }
    let mut work = ResourceBudget::new(2, 8192, Deadline::unbounded());
    let row = read_point_with_budget(current.as_ref(), &id, 16384, &mut work)
        .unwrap()
        .unwrap();
    assert_eq!(row.payload, vec![2; 8192]);
    assert_eq!(row.commit_seq, CommitSeq(2));
    assert_eq!(work.remaining_io_bytes(), 0);
    let historical = storage.snapshot(CommitSeq(1)).unwrap();
    let before = storage.maintenance_snapshot().unwrap();
    assert_eq!(
        read_point_with_budget(historical.as_ref(), &id, 16384, &mut work)
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    let after = storage.maintenance_snapshot().unwrap();
    assert_eq!(
        after.lazy_payload_materializations,
        before.lazy_payload_materializations
    );
    let mut retry = ResourceBudget::new(1, 4096, Deadline::unbounded());
    let row = read_point_with_budget(historical.as_ref(), &id, 16384, &mut retry)
        .unwrap()
        .unwrap();
    assert_eq!(row.payload, vec![1; 4096]);
    assert_eq!(row.commit_seq, CommitSeq(1));
    assert_eq!(retry.remaining_io_bytes(), 0);
}

#[test]
fn encrypted_delta_and_durable_run_points_admit_original_remaining_payload_bytes() {
    let root = tempfile::tempdir().unwrap();
    let (storage, _, _) = fixture(root.path());
    put(&storage, 1, 4096);
    storage.flush_delta().unwrap();
    put(&storage, 2, 8192);
    check(&storage);
    storage.flush_delta().unwrap();
    check(&storage);
}

#[test]
fn authenticated_read_only_reopen_preserves_bounded_current_and_historical_points() {
    let root = tempfile::tempdir().unwrap();
    let (storage, config, provider) = fixture(root.path());
    put(&storage, 1, 4096);
    storage.flush_delta().unwrap();
    put(&storage, 2, 8192);
    storage.flush_delta().unwrap();
    drop(storage);
    let reopened = LocalStorage::open_existing_encrypted_read_only_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(reopened.head().unwrap(), CommitSeq(2));
    check(&reopened);
}
