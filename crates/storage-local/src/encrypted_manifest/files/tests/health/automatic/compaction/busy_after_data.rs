//! A busy candidate must not spend Control work after its Data output completes.
use super::continuous_support::{Event, Fixture, Running};
use super::*;

fn assert_discarded_without_control(
    f: &Fixture,
    namespace: Vec<(std::ffi::OsString, [u8; 32])>,
    bytes: (u64, u64),
    calls: usize,
    pending: bool,
) {
    let after = f.storage.encrypted_operational_snapshot().unwrap();
    assert!(f.storage.is_write_healthy());
    assert_eq!(after.prepared_write_pending, pending);
    assert_eq!((after.active_bytes, after.managed_bytes), bytes);
    assert_eq!(f.namespace(), namespace);
    assert_eq!(f.storage.read_state().unwrap().compactions_total, 0);
    f.history(4);
    assert_eq!(
        &f.provider.events.lock().unwrap()[calls..],
        &[Event {
            generate: true,
            kind: ObjectKind::Delta as u8,
        }],
        "busy completed Data output must be discarded before verification or Control keys"
    );
}

#[test]
fn automatic_compaction_busy_writer_after_data_skips_control_and_preserves_tail() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let f = Fixture::new();
    let old = f.storage.snapshot(CommitSeq(1)).unwrap();
    let backup = f.storage.capture_encrypted_backup_snapshot().unwrap();
    let namespace = f.namespace();
    let before = f.storage.encrypted_operational_snapshot().unwrap();
    let calls = f.provider.calls.load(Ordering::SeqCst);
    let running = Running::start(&f, 1);
    let mut pending = Some(f.storage.prepare(&batch(5)).unwrap());
    f.provider.release();
    let early = running.done.recv_timeout(Duration::from_secs(5));
    if early.is_err() {
        drop(pending.take());
    }
    running.finish().unwrap().unwrap();
    early.expect("busy Data candidate must not wait for the admitted writer");
    assert_discarded_without_control(
        &f,
        namespace,
        (before.active_bytes, before.managed_bytes),
        calls,
        true,
    );
    f.storage
        .publish_encrypted_commit_deferred(
            pending.take().unwrap(),
            CommitReceipt {
                commit_seq: CommitSeq(5),
                durable_lsn: 5,
            },
        )
        .unwrap();
    f.storage.finish_encrypted_commit_maintenance().unwrap();
    f.history(5);
    assert_eq!(
        old.get(&batch(1).mutations[0].resource_id).unwrap(),
        Some(vec![1; 8])
    );
    verify_original_backup(backup.authenticate().unwrap());
    drop(old);
    f.reopen(5, None);
}

#[test]
fn automatic_compaction_busy_maintenance_after_data_skips_control_and_retries() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let f = Fixture::new();
    let old = f.storage.snapshot(CommitSeq(1)).unwrap();
    let backup = f.storage.capture_encrypted_backup_snapshot().unwrap();
    let namespace = f.namespace();
    let before = f.storage.encrypted_operational_snapshot().unwrap();
    let calls = f.provider.calls.load(Ordering::SeqCst);
    let running = Running::start(&f, 1);
    let guard = f.storage.maintenance.lock().unwrap();
    f.provider.release();
    let early = running.done.recv_timeout(Duration::from_secs(5));
    drop(guard);
    running.finish().unwrap().unwrap();
    early.expect("busy Data candidate must not wait for the maintenance lock");
    assert_discarded_without_control(
        &f,
        namespace,
        (before.active_bytes, before.managed_bytes),
        calls,
        false,
    );
    f.storage.finish_encrypted_commit_maintenance().unwrap();
    assert_eq!(f.storage.read_state().unwrap().compactions_total, 1);
    f.history(4);
    assert_eq!(
        old.get(&batch(1).mutations[0].resource_id).unwrap(),
        Some(vec![1; 8])
    );
    verify_original_backup(backup.authenticate().unwrap());
    drop(old);
    f.reopen(4, None);
}
