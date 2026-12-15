use super::*;

fn detach_without_deadline(storage: &LocalStorage) -> DetachedPreparedWrite {
    storage
        .detach_prepared_write_with_optional_deadline(storage.prepare(&batch()).unwrap(), None)
        .unwrap()
}

#[test]
fn optional_deadline_candidate_retains_original_allocation_and_releases_writer_permit() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    let before = storage.metadata_memory.usage().used;
    let old = storage.snapshot(CommitSeq(0)).unwrap();
    let prepared = storage
        .prepare(&batch())
        .unwrap()
        .into_any()
        .downcast::<Prepared>()
        .unwrap();
    let pointer = prepared
        .candidate
        .snapshot()
        .cursor()
        .next()
        .unwrap()
        .payload
        .as_ptr();
    let detached = storage
        .detach_prepared_write_with_optional_deadline(prepared, None)
        .unwrap();
    assert!(!storage.prepared_gate.is_held());
    assert_eq!(
        storage.metadata_memory.usage().used - before,
        mem::size_of::<DetachedPreparedWrite>()
    );
    let held = storage
        .delta_budget
        .reserve(storage.delta_budget.usage().limit - storage.delta_budget.usage().used)
        .unwrap();
    let prepared = storage
        .reattach_prepared_write_with_optional_deadline(detached, None)
        .unwrap();
    assert!(storage.prepared_gate.is_held());
    assert_eq!(storage.metadata_memory.usage().used, before);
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
    assert_eq!(old.get(&batch().mutations[0].resource_id).unwrap(), None);
    drop(held);
}

#[test]
fn optional_deadline_none_readmission_cannot_discard_original_expiry() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    let before = storage.metadata_memory.usage().used;
    let original = Deadline::after(Duration::from_secs(2));
    let detached = storage
        .detach_prepared_write(storage.prepare(&batch()).unwrap(), original)
        .unwrap();
    std::thread::sleep(original.remaining());
    assert_eq!(
        storage
            .reattach_prepared_write_with_optional_deadline(detached, None)
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    assert!(!storage.prepared_gate.is_held());
    assert_eq!(storage.metadata_memory.usage().used, before);
    assert_eq!(storage.delta_budget.usage().used, 0);
    assert_eq!(storage.head().unwrap(), CommitSeq(0));
}

#[test]
fn optional_deadline_none_candidate_accepts_a_tighter_caller_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    let before = storage.metadata_memory.usage().used;
    let detached = detach_without_deadline(&storage);
    assert_eq!(
        storage
            .reattach_prepared_write(detached, Deadline::after(Duration::ZERO))
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    assert!(!storage.prepared_gate.is_held());
    assert_eq!(storage.metadata_memory.usage().used, before);
    assert_eq!(storage.delta_budget.usage().used, 0);
    assert_eq!(storage.head().unwrap(), CommitSeq(0));
}

#[test]
fn optional_deadline_stale_foreign_cancelled_and_busy_candidates_refund_original_owners() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    let before = storage.metadata_memory.usage().used;
    drop(detach_without_deadline(&storage));
    assert_eq!(storage.metadata_memory.usage().used, before);
    assert_eq!(storage.delta_budget.usage().used, 0);
    let detached = detach_without_deadline(&storage);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _owned = detached;
            panic!("cancel original candidate");
        }))
        .is_err()
    );
    assert_eq!(storage.metadata_memory.usage().used, before);
    assert_eq!(storage.delta_budget.usage().used, 0);
    let detached = detach_without_deadline(&storage);
    let maintenance = storage.maintenance.lock().unwrap();
    assert_eq!(
        storage
            .reattach_prepared_write_with_optional_deadline(detached, None)
            .unwrap_err()
            .code,
        "STORAGE_MAINTENANCE_BUSY"
    );
    drop(maintenance);
    assert!(!storage.prepared_gate.is_held());
    let foreign_dir = tempfile::tempdir().unwrap();
    let foreign = LocalStorage::open(foreign_dir.path()).unwrap();
    let held = foreign.prepare(&batch()).unwrap();
    let detached = detach_without_deadline(&storage);
    assert_eq!(
        foreign
            .reattach_prepared_write_with_optional_deadline(detached, None)
            .unwrap_err()
            .code,
        "INVALID_PREPARED_WRITE"
    );
    assert!(foreign.prepared_gate.is_held());
    assert!(!storage.prepared_gate.is_held());
    assert_eq!(storage.metadata_memory.usage().used, before);
    assert_eq!(storage.delta_budget.usage().used, 0);
    drop(held);
    let detached = detach_without_deadline(&storage);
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
            .unwrap();
    });
    let committed = storage.delta_budget.usage().used;
    assert_eq!(
        storage
            .reattach_prepared_write_with_optional_deadline(detached, None)
            .unwrap_err()
            .code,
        "STORAGE_PREPARED_STALE"
    );
    assert!(storage.delta_budget.usage().used < committed);
    assert!(!storage.prepared_gate.is_held());
    assert_eq!(storage.metadata_memory.usage().used, before);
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
