use std::time::Duration;

use cognivium_storage_api::{
    CommitReceipt, Mutation, MutationBatch, MutationOperation, StorageEngine,
};
use cognivium_types::ResourceId;

use super::*;

mod optional;

fn deadline() -> Deadline {
    Deadline::after(Duration::from_secs(30))
}
fn batch() -> MutationBatch {
    MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse("detached-resource").unwrap(),
            type_url: "detached.test".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: vec![0xA5; 4096],
        }],
    }
}
fn receipt(seq: u64) -> CommitReceipt {
    CommitReceipt {
        commit_seq: CommitSeq(seq),
        durable_lsn: seq,
    }
}
fn detach(storage: &LocalStorage) -> DetachedPreparedWrite {
    storage
        .detach_prepared_write(storage.prepare(&batch()).unwrap(), deadline())
        .unwrap()
}

#[test]
fn detached_candidate_reuses_original_allocations_without_free_delta_budget() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    let used_metadata = storage.metadata_memory.usage().used;
    let old = storage.snapshot(CommitSeq(0)).unwrap();
    let detached = detach(&storage);
    let pointer = detached
        .candidate
        .snapshot()
        .cursor()
        .next()
        .unwrap()
        .payload
        .as_ptr();
    assert!(!storage.prepared_gate.is_held());
    assert!(storage.metadata_memory.usage().used > used_metadata);
    assert_eq!(old.get(&batch().mutations[0].resource_id).unwrap(), None);
    let debug = format!("{detached:?}");
    assert!(!debug.contains("detached-resource"));
    assert!(!debug.contains(dir.path().to_str().unwrap()));
    let held = storage
        .delta_budget
        .reserve(storage.delta_budget.usage().limit - storage.delta_budget.usage().used)
        .unwrap();
    let prepared = storage
        .reattach_prepared_write(detached, deadline())
        .unwrap();
    assert!(storage.prepared_gate.is_held());
    assert_eq!(storage.metadata_memory.usage().used, used_metadata);
    storage.publish(prepared, receipt(1)).unwrap();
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
    assert_eq!(
        storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&batch().mutations[0].resource_id)
            .unwrap(),
        Some(vec![0xA5; 4096])
    );
    assert_eq!(old.get(&batch().mutations[0].resource_id).unwrap(), None);
    drop(held);
}

#[test]
fn detached_candidate_allows_independent_real_commit_and_rejects_old_head() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    let detached = detach(&storage);
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let mut other = batch();
                other.mutations[0].payload = vec![0xBC; 4096];
                storage
                    .publish(storage.prepare(&other).unwrap(), receipt(1))
                    .unwrap();
            })
            .join()
            .unwrap()
    });
    let error = storage
        .reattach_prepared_write(detached, deadline())
        .unwrap_err();
    assert_eq!(error.code, "STORAGE_PREPARED_STALE");
    assert!(error.retryable);
    assert!(!storage.prepared_gate.is_held());
    assert_eq!(storage.head().unwrap(), CommitSeq(1));
    assert_eq!(
        storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&batch().mutations[0].resource_id)
            .unwrap(),
        Some(vec![0xBC; 4096])
    );
}

#[test]
fn detached_candidate_same_head_manifest_change_still_rejects() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    storage
        .publish(storage.prepare(&batch()).unwrap(), receipt(1))
        .unwrap();
    let detached = detach(&storage);
    let generation = detached.manifest_generation;
    storage.flush_delta().unwrap();
    assert_eq!(storage.head().unwrap(), CommitSeq(1));
    assert_ne!(
        storage.read_state().unwrap().file_view.manifest.generation,
        generation
    );
    assert_eq!(
        storage
            .reattach_prepared_write(detached, deadline())
            .unwrap_err()
            .code,
        "STORAGE_PREPARED_STALE"
    );
    assert!(!storage.prepared_gate.is_held());
}

#[test]
fn detached_candidate_foreign_and_reopened_instances_never_publish_or_steal_permits() {
    let a_dir = tempfile::tempdir().unwrap();
    let b_dir = tempfile::tempdir().unwrap();
    let a = LocalStorage::open(a_dir.path()).unwrap();
    let b = LocalStorage::open(b_dir.path()).unwrap();
    let held = b.prepare(&batch()).unwrap();
    assert_eq!(
        b.reattach_prepared_write(detach(&a), deadline())
            .unwrap_err()
            .code,
        "INVALID_PREPARED_WRITE"
    );
    assert!(b.prepared_gate.is_held());
    assert_eq!(a.delta_budget.usage().used, 0);
    drop(held);
    let held = b.prepare(&batch()).unwrap();
    assert_eq!(
        b.detach_prepared_write(a.prepare(&batch()).unwrap(), deadline())
            .unwrap_err()
            .code,
        "INVALID_PREPARED_WRITE"
    );
    assert!(b.prepared_gate.is_held());
    assert!(!a.prepared_gate.is_held());
    drop(held);
    let detached = detach(&a);
    drop(a);
    let reopened = LocalStorage::open(a_dir.path()).unwrap();
    assert_eq!(
        reopened
            .reattach_prepared_write(detached, deadline())
            .unwrap_err()
            .code,
        "INVALID_PREPARED_WRITE"
    );
    assert_eq!(reopened.head().unwrap(), CommitSeq(0));
    assert!(!reopened.prepared_gate.is_held());
}

#[test]
fn detached_candidate_earliest_deadline_and_metadata_rejection_release_original_owners() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    let metadata_before = storage.metadata_memory.usage().used;
    let prepared = storage.prepare(&batch()).unwrap();
    let held = storage
        .metadata_memory
        .reserve(storage.metadata_memory.limit() - metadata_before)
        .unwrap();
    assert_eq!(
        storage
            .detach_prepared_write(prepared, deadline())
            .unwrap_err()
            .code,
        "STORAGE_METADATA_MEMORY"
    );
    assert!(!storage.prepared_gate.is_held());
    assert_eq!(storage.delta_budget.usage().used, 0);
    drop(held);
    let prepared = storage.prepare(&batch()).unwrap();
    assert_eq!(
        storage
            .detach_prepared_write(prepared, Deadline::after(Duration::ZERO))
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    assert!(!storage.prepared_gate.is_held());
    let prepared = storage.prepare(&batch()).unwrap();
    let original = Deadline::after(Duration::from_secs(2));
    let detached = storage.detach_prepared_write(prepared, original).unwrap();
    std::thread::sleep(original.remaining());
    assert_eq!(
        storage
            .reattach_prepared_write(detached, deadline())
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(storage.metadata_memory.usage().used, metadata_before);
    assert_eq!(storage.delta_budget.usage().used, 0);
    assert!(!storage.prepared_gate.is_held());
}

#[test]
fn detached_candidate_busy_maintenance_or_permit_returns_without_owning_the_gate() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    let detached = detach(&storage);
    let maintenance = storage.maintenance.lock().unwrap();
    assert_eq!(
        storage
            .reattach_prepared_write(detached, deadline())
            .unwrap_err()
            .code,
        "STORAGE_MAINTENANCE_BUSY"
    );
    assert!(!storage.prepared_gate.is_held());
    drop(maintenance);
    let detached = detach(&storage);
    let held = storage.prepare(&batch()).unwrap();
    assert_eq!(
        storage
            .reattach_prepared_write(detached, deadline())
            .unwrap_err()
            .code,
        "STORAGE_WRITE_PENDING"
    );
    assert!(storage.prepared_gate.is_held());
    drop(held);
    assert_eq!(storage.delta_budget.usage().used, 0);
}

#[test]
fn detached_candidate_drop_unwind_and_poison_do_not_leak_memory_or_admission() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    let before = storage.metadata_memory.usage().used;
    drop(detach(&storage));
    assert_eq!(storage.metadata_memory.usage().used, before);
    assert_eq!(storage.delta_budget.usage().used, 0);
    let detached = detach(&storage);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _owned = detached;
            panic!("test cancellation");
        }))
        .is_err()
    );
    assert_eq!(storage.metadata_memory.usage().used, before);
    assert_eq!(storage.delta_budget.usage().used, 0);
    let detached = detach(&storage);
    std::thread::scope(|scope| {
        assert!(
            scope
                .spawn(|| {
                    let _guard = storage.maintenance.lock().unwrap();
                    panic!("test poison");
                })
                .join()
                .is_err()
        );
    });
    assert_eq!(
        storage
            .reattach_prepared_write(detached, deadline())
            .unwrap_err()
            .code,
        "LOCK_POISONED"
    );
    assert!(!storage.prepared_gate.is_held());
    assert_eq!(storage.metadata_memory.usage().used, before);
    assert_eq!(storage.delta_budget.usage().used, 0);
}
