use super::*;
use crate::{FaultAction, FaultPoint, LocalStorageConfig, StorageEngine};
use cognivium_storage_api::{Mutation, MutationOperation};
use cognivium_types::ResourceId;
use std::time::Duration;

fn batch(seq: u64) -> MutationBatch {
    MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse("resource").unwrap(),
            type_url: "test".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: vec![seq as u8; 128],
        }],
    }
}

fn receipt(seq: u64) -> CommitReceipt {
    CommitReceipt {
        commit_seq: CommitSeq(seq),
        durable_lsn: seq,
    }
}

fn write(storage: &OnlineStorage, seq: u64) {
    let prepared = storage.prepare_online(&batch(seq)).unwrap();
    assert_eq!(prepared.commit_seq(), CommitSeq(seq));
    prepared.publish(receipt(seq)).unwrap();
}

fn setup(dir: &tempfile::TempDir) -> OnlineStorage {
    let config = LocalStorageConfig {
        freeze_rows: 4,
        compaction_fan_in: 2,
        ..Default::default()
    };
    let mut storage =
        OnlineStorage::new(LocalStorage::open_with_config(dir.path(), config).unwrap());
    storage.threshold = 1;
    storage
}

fn pause(storage: &OnlineStorage) -> SyncSender<()> {
    let (start, started) = mpsc::sync_channel(1);
    let (release, resume) = mpsc::sync_channel(1);
    *storage.core.pause.lock().unwrap() = Some((start, resume));
    for seq in 1..=8 {
        write(storage, seq);
    }
    started.recv_timeout(Duration::from_secs(10)).unwrap();
    assert!(storage.maintenance.try_lock().is_err());
    assert!(*storage.core.building.try_lock().unwrap());
    release
}

#[test]
fn online_append_cancel_and_pinned_view_survive_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let storage = setup(&dir);
    let release = pause(&storage);
    let pinned = storage.snapshot(CommitSeq(8)).unwrap();
    let key = &batch(1).mutations[0].resource_id;
    let canceled = storage.prepare_online(&batch(9)).unwrap();
    assert_eq!(canceled.commit_seq(), CommitSeq(9));
    drop(canceled);
    assert!(!storage.prepared_gate.is_held());
    write(&storage, 9);
    let prepared = storage.prepare_online(&batch(10)).unwrap();
    assert!(storage.prepared_gate.is_held());
    assert_eq!(storage.head().unwrap(), CommitSeq(9));
    assert_eq!(
        storage.snapshot(CommitSeq(9)).unwrap().get(key).unwrap(),
        Some(vec![9; 128])
    );
    let (ready, installing) = mpsc::sync_channel(1);
    *storage.core.installing.lock().unwrap() = Some(ready);
    release.send(()).unwrap();
    installing.recv_timeout(Duration::from_secs(5)).unwrap();
    let during = storage.write_activity().unwrap();
    assert_eq!(during.head, CommitSeq(9));
    assert_eq!(during.merges, 0);
    assert_eq!(during.scheduled, 1);
    assert_eq!(during.overlapping_commits, 1);
    prepared.publish(receipt(10)).unwrap();
    let metrics = storage.maintenance_snapshot().unwrap();
    let after = storage.write_activity().unwrap();
    assert_eq!(after.overlapping_commits, 2);
    assert_eq!(after.worker_errors, 0);
    assert_eq!(metrics.logical_head, CommitSeq(10));
    assert_eq!(metrics.durable_delta_watermark, CommitSeq(8));
    assert_eq!(metrics.compactions_total, 1);
    assert_eq!(pinned.get(key).unwrap(), Some(vec![8; 128]));
    assert_eq!(
        storage.snapshot(CommitSeq(10)).unwrap().get(key).unwrap(),
        Some(vec![10; 128])
    );
    assert!(storage.flush_delta().unwrap());
    drop(pinned);
    drop(storage);
    let reopened = LocalStorage::open(dir.path()).unwrap();
    assert_eq!(reopened.head().unwrap(), CommitSeq(10));
    assert_eq!(
        reopened.snapshot(CommitSeq(9)).unwrap().get(key).unwrap(),
        Some(vec![9; 128])
    );
}

fn fail_install(point: FaultPoint) -> (tempfile::TempDir, OnlineStorage, OnlineMergeFailure) {
    let dir = tempfile::tempdir().unwrap();
    let storage = setup(&dir);
    let release = pause(&storage);
    assert_eq!(storage.last_merge_failure().unwrap(), None);
    storage
        .fault_controller()
        .arm(point, 1, FaultAction::Error)
        .unwrap();
    release.send(()).unwrap();
    let worker = storage.worker.lock().unwrap().take().unwrap();
    drop(worker.wake);
    worker.handle.join().unwrap();
    let failure = storage.last_merge_failure().unwrap().unwrap();
    assert_eq!(failure.stage, "install");
    assert_eq!(failure.durable, CommitSeq(8));
    assert!(failure.input_bytes > 0);
    assert_eq!(storage.write_activity().unwrap().worker_errors, 1);
    (dir, storage, failure)
}

#[test]
fn replacement_failure_reports_the_recovery_fence() {
    let (_dir, storage, failure) = fail_install(FaultPoint::BeforeReplace);
    assert_eq!(failure.code, "STORAGE_RECOVERY_REQUIRED");
    assert_eq!(
        storage.ensure_write_healthy().unwrap_err().code,
        failure.code
    );
}

#[test]
fn background_failure_survives_later_success_without_leaking_details() {
    let (dir, storage, failure) = fail_install(FaultPoint::FileSynced);
    assert_eq!(failure.code, "INJECTED_IO_ERROR");
    storage.ensure_write_healthy().unwrap();
    assert_eq!(storage.compact_delta().unwrap(), 1);
    assert!(
        storage
            .maintenance_snapshot()
            .unwrap()
            .last_error_code
            .is_none()
    );
    assert_eq!(
        storage.last_merge_failure().unwrap().as_ref(),
        Some(&failure)
    );
    let other = tempfile::tempdir().unwrap();
    assert!(setup(&other).last_merge_failure().unwrap().is_none());
    drop(storage);
    assert!(setup(&dir).last_merge_failure().unwrap().is_none());
    for invalid in ["", "unsafe/path", "X ERROR", "租户", &"A".repeat(97)] {
        assert_eq!(diagnostic_code(invalid), "OTHER");
    }
}

#[test]
fn online_fault_fences_writes_after_manifest_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let storage = setup(&dir);
    let release = pause(&storage);
    storage
        .fault_controller()
        .arm(FaultPoint::BeforeInstall, 1, FaultAction::Error)
        .unwrap();
    write(&storage, 9);
    release.send(()).unwrap();
    drop(storage.lock_maintenance_raw().unwrap());
    assert!(storage.publication_status().recovery_required);
    assert_eq!(
        storage.prepare_online(&batch(10)).unwrap_err().code,
        "STORAGE_RECOVERY_REQUIRED"
    );
    assert_eq!(storage.head().unwrap(), CommitSeq(9));
    drop(storage);
    // Direct storage has no WAL, only the frozen prefix survives this reopen.
    let reopened = LocalStorage::open(dir.path()).unwrap();
    assert_eq!(reopened.head().unwrap(), CommitSeq(8));
    reopened.verify_active_files().unwrap();
}

#[test]
fn online_shutdown_joins_worker_before_directory_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let storage = setup(&dir);
    let release = pause(&storage);
    let owner = Arc::downgrade(&storage.core);
    release.send(()).unwrap();
    drop(storage);
    assert!(owner.upgrade().is_none());
    let reopened = LocalStorage::open(dir.path()).unwrap();
    assert_eq!(reopened.head().unwrap(), CommitSeq(8));
    assert_eq!(reopened.read_state().unwrap().file_view.runs.len(), 1);
}

#[test]
fn online_small_runs_keep_synchronous_merge_and_failed_receipts_release_permit() {
    let dir = tempfile::tempdir().unwrap();
    let mut storage = setup(&dir);
    storage.threshold = LARGE_MERGE;
    let prepared = storage.prepare_online(&batch(1)).unwrap();
    assert_eq!(
        prepared.publish(receipt(2)).unwrap_err().code,
        "COMMIT_SEQUENCE_GAP"
    );
    for seq in 1..=8 {
        write(&storage, seq);
    }
    assert!(storage.worker.lock().unwrap().is_none());
    assert_eq!(storage.maintenance_snapshot().unwrap().compactions_total, 1);
}

#[test]
fn online_pressure_leaves_window_before_waiting_for_physical_maintenance() {
    let dir = tempfile::tempdir().unwrap();
    let storage = setup(&dir);
    let release = pause(&storage);
    let (signal, pending) = mpsc::sync_channel(1);
    *storage.core.pressure.lock().unwrap() = Some(signal);
    let budget = storage.delta_budget.usage();
    let reserved = storage
        .delta_budget
        .reserve(budget.limit - budget.used)
        .unwrap();
    thread::scope(|scope| {
        let writer = scope.spawn(|| write(&storage, 9));
        pending.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(!storage.prepared_gate.is_held());
        assert!(*storage.core.building.try_lock().unwrap());
        drop(reserved);
        release.send(()).unwrap();
        writer.join().unwrap();
    });
    assert_eq!(storage.head().unwrap(), CommitSeq(9));
    assert_eq!(storage.maintenance_snapshot().unwrap().compactions_total, 1);
}
