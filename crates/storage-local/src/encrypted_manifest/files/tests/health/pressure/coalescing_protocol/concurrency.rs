use super::support::{Fixture, Running, backup, changes};
use super::*;

#[test]
fn pressure_merge_each_provider_phase_rejects_real_concurrent_head_and_retains_original_suffix() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for phase in 0..4 {
        let f = Fixture::new();
        let old = f.storage.snapshot(CommitSeq(8)).unwrap();
        let captured = f.storage.capture_encrypted_backup_snapshot().unwrap();
        let (ticket, held) = f.capture(None);
        let namespace = f.namespace();
        let running = Running::start(&f, ticket, phase, None);
        drop(held);
        let storage = f.storage.clone();
        let (send, receive) = mpsc::channel();
        let writer = std::thread::spawn(move || {
            let result = (|| -> Result<_> {
                let before = storage.encrypted_operational_snapshot()?;
                let read = storage
                    .snapshot(CommitSeq(9))?
                    .get(&changes(9).mutations[0].resource_id)?;
                let write = storage.prepare(&changes(77))?;
                storage.publish_encrypted_commit_deferred(
                    write,
                    CommitReceipt {
                        commit_seq: CommitSeq(10),
                        durable_lsn: 10,
                    },
                )?;
                Ok((before.prepared_write_pending, read))
            })();
            let _ = send.send(result);
        });
        let concurrent = receive.recv_timeout(Duration::from_secs(5));
        running.release();
        writer.join().unwrap();
        let resumed = running.finish().unwrap();
        let (pending, read) = concurrent
            .expect("merge KMS retained reader or writer exclusion")
            .unwrap();
        assert!(!pending);
        assert_eq!(read, Some(vec![9; 64 * 1024]));
        assert_eq!(resumed.unwrap_err().code, "STORAGE_PREPARED_STALE");
        assert_eq!(f.namespace(), namespace);
        let after = f.storage.maintenance_snapshot().unwrap();
        assert_eq!(
            (
                after.logical_head,
                after.durable_delta_watermark,
                after.compactions_total,
                after.freezes_total
            ),
            (CommitSeq(10), CommitSeq(8), 0, 8)
        );
        assert!(!after.prepared_write_pending && f.storage.is_write_healthy());
        f.history(10, Some(77));
        assert_eq!(
            old.get(&changes(8).mutations[0].resource_id).unwrap(),
            Some(vec![8; 8])
        );
        backup(captured);
        drop(old);
        f.reopen(Some(77), false);
    }
}

#[test]
fn pressure_merge_each_provider_phase_preserves_admitted_write_and_discards_only_owned_output() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for phase in 0..4 {
        let f = Fixture::new();
        let captured = f.storage.capture_encrypted_backup_snapshot().unwrap();
        let (ticket, held) = f.capture(None);
        let namespace = f.namespace();
        let before = f.storage.maintenance_snapshot().unwrap();
        let running = Running::start(&f, ticket, phase, None);
        drop(held);
        let mut admitted = Some(f.storage.prepare(&changes(77)).unwrap());
        running.release();
        let early = running.done.recv_timeout(Duration::from_secs(5));
        if early.is_err() {
            drop(admitted.take());
        }
        let result = running.finish().unwrap();
        early.expect("captured merge waited for the original admitted writer");
        let error = result.unwrap_err();
        assert_eq!(error.code, "STORAGE_WRITE_PENDING");
        assert!(error.retryable);
        assert_eq!(f.namespace(), namespace);
        let after = f.storage.maintenance_snapshot().unwrap();
        assert_eq!(
            (
                after.logical_head,
                after.durable_delta_watermark,
                after.compactions_total,
                after.freezes_total
            ),
            (CommitSeq(9), CommitSeq(8), 0, 8)
        );
        assert_eq!(
            (after.active_bytes, after.managed_bytes),
            (before.active_bytes, before.managed_bytes)
        );
        assert!(after.prepared_write_pending && f.storage.is_write_healthy());
        publish(&f.storage, admitted.take().unwrap(), 10);
        f.history(10, Some(77));
        backup(captured);
        f.reopen(Some(77), false);
    }
}

#[test]
fn pressure_merge_each_provider_phase_discards_without_waiting_for_original_maintenance_guard() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for phase in 0..4 {
        let f = Fixture::new();
        let captured = f.storage.capture_encrypted_backup_snapshot().unwrap();
        let (ticket, held) = f.capture(None);
        let namespace = f.namespace();
        let running = Running::start(&f, ticket, phase, None);
        let guard = f.storage.maintenance.lock().unwrap();
        running.release();
        let early = running.done.recv_timeout(Duration::from_secs(5));
        drop(guard);
        let result = running.finish().unwrap();
        early.expect("captured merge waited for the original maintenance guard");
        let error = result.unwrap_err();
        assert_eq!(error.code, "STORAGE_MAINTENANCE_BUSY");
        assert!(error.retryable);
        assert_eq!(f.namespace(), namespace);
        let after = f.storage.maintenance_snapshot().unwrap();
        assert_eq!(
            (
                after.logical_head,
                after.durable_delta_watermark,
                after.compactions_total,
                after.freezes_total
            ),
            (CommitSeq(9), CommitSeq(8), 0, 8)
        );
        assert!(!after.prepared_write_pending && f.storage.is_write_healthy());
        f.history(9, None);
        backup(captured);
        drop(held);
        f.reopen(None, true);
    }
}
