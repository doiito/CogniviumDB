use super::continuous_support::{Fixture, Running, inventory};
use super::*;
use std::sync::mpsc;

#[test]
fn automatic_compaction_each_actual_provider_phase_keeps_read_write_and_original_tail_live() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for (index, event) in inventory().into_iter().enumerate() {
        let f = Fixture::new();
        let account = f.storage.metadata_memory.clone();
        let old = f.storage.snapshot(CommitSeq(1)).unwrap();
        let backup = f.storage.capture_encrypted_backup_snapshot().unwrap();
        let start = f.provider.calls.load(Ordering::SeqCst);
        let running = Running::start(&f, index + 1);
        assert_eq!(f.provider.events.lock().unwrap()[start + index], event);
        let storage = f.storage.clone();
        let (send, receive) = mpsc::channel();
        let writer = std::thread::spawn(move || {
            let before = storage.encrypted_operational_snapshot().unwrap();
            let read = storage
                .snapshot(CommitSeq(4))
                .unwrap()
                .get(&batch(4).mutations[0].resource_id)
                .unwrap();
            commit(&storage, &batch(5), 5);
            storage.finish_encrypted_commit_maintenance().unwrap();
            let _ = send.send((before.prepared_write_pending, read));
        });
        let concurrent = receive.recv_timeout(Duration::from_secs(5));
        f.provider.release();
        let written = writer.join();
        let merged = running.finish();
        written.unwrap();
        merged.unwrap().unwrap();
        let (pending, read) =
            concurrent.expect("automatic compaction provider retained read or writer admission");
        assert!(!pending);
        assert_eq!(read, Some(vec![4; 8]));
        {
            let state = f.storage.read_state().unwrap();
            assert_eq!(
                (state.head, state.file_view.manifest.durable_delta_watermark),
                (CommitSeq(5), CommitSeq(4))
            );
            assert_eq!(state.delta.len(), 1);
            assert_eq!(state.compactions_total, 1);
            assert_eq!(state.file_view.runs.len(), 1);
        }
        assert!(f.storage.is_write_healthy());
        f.history(5);
        assert_eq!(
            old.get(&batch(1).mutations[0].resource_id).unwrap(),
            Some(vec![1; 8])
        );
        let backup = backup.authenticate().unwrap();
        assert_eq!(
            (backup.logical_head(), backup.durable_head()),
            (CommitSeq(4), CommitSeq(4))
        );
        verify_original_backup(backup);
        drop(old);
        assert!(f.storage.flush_delta().unwrap());
        f.reopen(5, None);
        assert_eq!(account.usage().used, 0);
    }
}

#[test]
fn automatic_compaction_each_provider_phase_discards_only_owned_output_and_preserves_admitted_write()
 {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for offset in 1..=inventory().len() {
        let f = Fixture::new();
        let _old = f.storage.snapshot(CommitSeq(1)).unwrap();
        let _backup = f.storage.capture_encrypted_backup_snapshot().unwrap();
        let namespace = f.namespace();
        let before = f.storage.encrypted_operational_snapshot().unwrap();
        let running = Running::start(&f, offset);
        let mut pending = Some(f.storage.prepare(&batch(5)).unwrap());
        f.provider.release();
        let early = running.done.recv_timeout(Duration::from_secs(5));
        if early.is_err() {
            drop(pending.take());
        }
        running.finish().unwrap().unwrap();
        early.expect("automatic merge waited for the admitted write instead of discarding");
        assert_eq!(f.namespace(), namespace);
        let after = f.storage.encrypted_operational_snapshot().unwrap();
        assert!(f.storage.is_write_healthy() && after.prepared_write_pending);
        assert_eq!(
            (after.active_bytes, after.managed_bytes),
            (before.active_bytes, before.managed_bytes)
        );
        assert_eq!(f.storage.read_state().unwrap().compactions_total, 0);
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
        assert!(f.storage.is_write_healthy());
        assert!(f.storage.read_state().unwrap().compactions_total > 0);
        f.history(5);
    }
}

#[test]
fn automatic_compaction_each_provider_phase_discards_without_waiting_for_maintenance_guard() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for offset in 1..=inventory().len() {
        let f = Fixture::new();
        let _old = f.storage.snapshot(CommitSeq(1)).unwrap();
        let _backup = f.storage.capture_encrypted_backup_snapshot().unwrap();
        let namespace = f.namespace();
        let before = f.storage.encrypted_operational_snapshot().unwrap();
        let running = Running::start(&f, offset);
        let guard = f.storage.maintenance.lock().unwrap();
        f.provider.release();
        let early = running.done.recv_timeout(Duration::from_secs(5));
        drop(guard);
        running.finish().unwrap().unwrap();
        early.expect("automatic merge waited for the original maintenance guard");
        assert_eq!(f.namespace(), namespace);
        let after = f.storage.encrypted_operational_snapshot().unwrap();
        assert!(f.storage.is_write_healthy() && !after.prepared_write_pending);
        assert_eq!(
            (after.active_bytes, after.managed_bytes),
            (before.active_bytes, before.managed_bytes)
        );
        assert_eq!(f.storage.read_state().unwrap().compactions_total, 0);
        f.storage.finish_encrypted_commit_maintenance().unwrap();
        assert_eq!(f.storage.read_state().unwrap().compactions_total, 1);
        f.history(4);
    }
}
