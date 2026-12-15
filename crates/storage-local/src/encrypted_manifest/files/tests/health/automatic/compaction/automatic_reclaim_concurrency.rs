//! Exercise the actual provider calls of a three-phase ordinary reclaim.
use super::continuous_support::{Event, Fixture, Running};
use super::*;
use std::sync::mpsc;

const CONTROL: Event = Event {
    generate: true,
    kind: ObjectKind::Control as u8,
};
const CALLS: usize = 6;

fn with_debt() -> Fixture {
    let f = Fixture::with_config(LocalStorageConfig::default());
    assert_eq!(f.storage.compact_delta().unwrap(), 1);
    assert_eq!(f.storage.maintenance_snapshot().unwrap().retired_pending, 4);
    commit(&f.storage, &batch(5), 5);
    f
}

#[test]
fn every_reclaim_key_allows_concurrent_commit_and_preserves_its_tail() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for offset in 1..=CALLS {
        let f = with_debt();
        let account = f.storage.metadata_memory.clone();
        let backup = f.storage.capture_encrypted_backup_snapshot().unwrap();
        let files = f.namespace();
        let start = f.provider.calls.load(Ordering::SeqCst);
        let running = Running::start(&f, offset);
        assert_eq!(
            f.provider.events.lock().unwrap()[start..],
            vec![CONTROL; offset]
        );
        assert_eq!(f.namespace(), files);

        let storage = f.storage.clone();
        let (send, recv) = mpsc::channel();
        let writer = std::thread::spawn(move || {
            let observed = storage.encrypted_operational_snapshot().unwrap();
            assert_eq!(
                (observed.logical_head, observed.retired_pending),
                (CommitSeq(5), 4)
            );
            assert!(!observed.prepared_write_pending && !observed.publication.recovery_required);
            commit(&storage, &batch(6), 6);
            storage.finish_encrypted_commit_maintenance().unwrap();
            let row = storage
                .snapshot(CommitSeq(6))
                .unwrap()
                .get(&batch(6).mutations[0].resource_id)
                .unwrap();
            let _ = send.send(row);
        });
        let concurrent = recv.recv_timeout(Duration::from_secs(5));
        running.finish().unwrap().unwrap();
        writer.join().unwrap();
        assert_eq!(
            concurrent.expect("writer stalled at reclaim key generation"),
            Some(vec![6; 8])
        );
        assert_eq!(f.provider.events.lock().unwrap()[start..], [CONTROL; CALLS]);
        let after = f.storage.maintenance_snapshot().unwrap();
        assert_eq!(
            (
                after.logical_head,
                after.durable_delta_watermark,
                after.retired_pending
            ),
            (CommitSeq(6), CommitSeq(4), 0)
        );
        assert!(f.storage.is_write_healthy());
        assert_eq!(f.storage.read_state().unwrap().delta.len(), 2);
        f.history(6);
        verify_original_backup(backup.authenticate().unwrap());
        assert!(f.storage.flush_delta().unwrap());
        f.reopen(6, None);
        assert_eq!(account.usage().used, 0);
    }
}

#[test]
fn pending_writer_prevents_any_reclaim_output_and_can_commit_then_retry() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for offset in 1..=CALLS {
        let f = with_debt();
        let files = f.namespace();
        let before = f.storage.encrypted_operational_snapshot().unwrap();
        let running = Running::start(&f, offset);
        let mut pending = Some(f.storage.prepare(&batch(6)).unwrap());
        f.provider.release();
        let early = running.done.recv_timeout(Duration::from_secs(5));
        if early.is_err() {
            drop(pending.take());
        }
        running.finish().unwrap().unwrap();
        early.expect("reclaim waited for an already prepared write");
        assert_eq!(f.namespace(), files);
        let after = f.storage.maintenance_snapshot().unwrap();
        assert_eq!(
            after.last_error_code.as_deref(),
            Some("STORAGE_WRITE_PENDING")
        );
        assert!(after.prepared_write_pending && f.storage.is_write_healthy());
        assert_eq!(
            (
                after.active_bytes,
                after.managed_bytes,
                after.retired_pending
            ),
            (before.active_bytes, before.managed_bytes, 4)
        );
        f.storage
            .publish_encrypted_commit_deferred(
                pending.take().unwrap(),
                CommitReceipt {
                    commit_seq: CommitSeq(6),
                    durable_lsn: 6,
                },
            )
            .unwrap();
        f.storage.finish_encrypted_commit_maintenance().unwrap();
        assert_eq!(f.storage.maintenance_snapshot().unwrap().retired_pending, 0);
        f.history(6);
    }
}

#[test]
fn every_reclaim_key_honors_original_deadline_before_output_and_refunds_for_retry() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for offset in 1..=CALLS {
        let f = with_debt();
        let files = f.namespace();
        let before = f.storage.metadata_memory.usage().used;
        let start = f.provider.calls.load(Ordering::SeqCst);
        let deadline = cognivium_common::Deadline::after(Duration::from_secs(2));
        let running = Running::start_until(&f, offset, deadline);
        let entered = deadline.check().is_ok();
        while deadline.check().is_ok() {
            std::thread::sleep(deadline.remaining());
        }
        assert_eq!(
            running.finish().unwrap().unwrap_err().code,
            "IO_ADMISSION_TIMEOUT"
        );
        assert!(entered);
        assert_eq!(
            f.provider.events.lock().unwrap()[start..],
            vec![CONTROL; offset]
        );
        assert_eq!(f.namespace(), files);
        assert_eq!(f.storage.metadata_memory.usage().used, before);
        let after = f.storage.maintenance_snapshot().unwrap();
        assert_eq!(after.retired_pending, 4);
        assert!(f.storage.is_write_healthy() && !after.prepared_write_pending);
        commit(&f.storage, &batch(6), 6);
        f.storage.finish_encrypted_commit_maintenance().unwrap();
        assert_eq!(f.storage.maintenance_snapshot().unwrap().retired_pending, 0);
        f.history(6);
    }
}

#[test]
fn reclaim_key_refusal_and_unwind_preserve_committed_data_and_original_control() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    use super::continuous_support::KeyFailure;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    for offset in 1..=CALLS {
        for failure in [
            KeyFailure::Unavailable,
            KeyFailure::Denied,
            KeyFailure::Panic,
        ] {
            let f = with_debt();
            let namespace = f.namespace();
            let generation = f
                .storage
                .read_state()
                .unwrap()
                .file_view
                .manifest
                .generation;
            let account = f.storage.metadata_memory.clone();
            let before = account.usage().used;
            let start = f.provider.calls.load(Ordering::SeqCst);
            f.provider.fail_on(offset, failure);
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                f.storage.finish_encrypted_commit_maintenance()
            }));
            assert_eq!(
                f.provider.events.lock().unwrap()[start..],
                vec![CONTROL; offset]
            );
            assert_eq!(f.namespace(), namespace);
            f.history(5);
            if matches!(failure, KeyFailure::Panic) {
                assert!(outcome.is_err());
                assert!(f.storage.publication_status().recovery_required);
                assert!(f.storage.prepare(&batch(6)).is_err());
                f.reopen(4, Some(generation));
            } else {
                outcome.unwrap().unwrap();
                let m = f.storage.maintenance_snapshot().unwrap();
                let code = if matches!(failure, KeyFailure::Denied) {
                    "STORAGE_KEY_DENIED"
                } else {
                    "STORAGE_ENCRYPTION_RETRY"
                };
                assert_eq!(m.last_error_code.as_deref(), Some(code));
                assert_eq!(
                    (
                        m.retired_pending,
                        m.quarantined_files_total,
                        m.purged_files_total
                    ),
                    (4, 0, 0)
                );
                assert!(f.storage.is_write_healthy() && !m.prepared_write_pending);
                assert_eq!(account.usage().used, before);
                commit(&f.storage, &batch(6), 6);
                f.storage.finish_encrypted_commit_maintenance().unwrap();
                assert_eq!(f.storage.maintenance_snapshot().unwrap().retired_pending, 0);
                f.history(6);
                drop(f);
            }
            assert_eq!(account.usage().used, 0);
        }
    }
}
