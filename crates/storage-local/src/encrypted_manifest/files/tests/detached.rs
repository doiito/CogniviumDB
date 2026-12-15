use super::*;
use cognivium_common::Deadline;
use std::time::Duration;

fn batch() -> MutationBatch {
    MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse("encrypted-detached").unwrap(),
            type_url: "detached.test".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: vec![0x5A; 4096],
        }],
    }
}
fn receipt(seq: u64) -> CommitReceipt {
    CommitReceipt {
        commit_seq: CommitSeq(seq),
        durable_lsn: seq,
    }
}
fn deadline() -> Deadline {
    Deadline::after(Duration::from_secs(30))
}
fn fixture() -> (tempfile::TempDir, LocalStorage, Arc<TestProvider>) {
    let dir = tempfile::tempdir().unwrap();
    write_root(dir.path());
    let config = LocalStorageConfig::default();
    let provider = Arc::new(TestProvider::new());
    let storage = LocalStorage::initialize_empty_encrypted_writable_with_resources(
        dir.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        trusted_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    (dir, storage, provider)
}

#[test]
fn detached_encrypted_candidate_moves_without_kms_and_keeps_exact_payload() {
    let (_dir, storage, provider) = fixture();
    let prepared = storage.prepare(&batch()).unwrap();
    let generated = provider.next.load(Ordering::Relaxed);
    let decrypted = provider.decrypted.load(Ordering::Relaxed);
    provider.fail_generate.store(true, Ordering::Relaxed);
    let detached = storage.detach_prepared_write(prepared, deadline()).unwrap();
    assert!(
        !storage
            .maintenance_snapshot()
            .unwrap()
            .prepared_write_pending
    );
    let prepared = storage
        .reattach_prepared_write(detached, deadline())
        .unwrap();
    storage.publish(prepared, receipt(1)).unwrap();
    assert_eq!(provider.next.load(Ordering::Relaxed), generated);
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), decrypted);
    assert_eq!(
        storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&batch().mutations[0].resource_id)
            .unwrap(),
        Some(vec![0x5A; 4096])
    );
}

#[test]
fn detached_encrypted_candidate_allows_real_competing_commit_then_fails_old_cas() {
    let (_dir, storage, provider) = fixture();
    let detached = storage
        .detach_prepared_write(storage.prepare(&batch()).unwrap(), deadline())
        .unwrap();
    provider.fail_generate.store(true, Ordering::Relaxed);
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                storage
                    .publish(storage.prepare(&batch()).unwrap(), receipt(1))
                    .unwrap()
            })
            .join()
            .unwrap()
    });
    assert_eq!(
        storage
            .reattach_prepared_write(detached, deadline())
            .unwrap_err()
            .code,
        "STORAGE_PREPARED_STALE"
    );
    assert_eq!(storage.head().unwrap(), CommitSeq(1));
    assert!(
        !storage
            .maintenance_snapshot()
            .unwrap()
            .prepared_write_pending
    );
}
