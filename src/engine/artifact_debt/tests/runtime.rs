//! Real durable Failed debt and maintenance; no synthetic completion receipts.
use super::*;
use crate::engine::artifact_reclamation::tests::bound_failed_db;
use cognivium_index_artifact_local::ReclamationFaultPoint as Point;
use cognivium_testkit::fault::FaultAction;

fn key(generation: u64) -> ArtifactKey {
    ArtifactKey {
        index_id: IndexId::parse(retention_runtime::RETENTION_ARTIFACT_INDEX_ID).unwrap(),
        generation: Generation(generation),
    }
}

fn leave_failed_debt(db: &Database) -> ArtifactReconcileReport {
    let _guard = db.lock_commit().unwrap();
    let state = db.state.read().unwrap();
    let discard = state
        .catalog
        .retention_catalog
        .prepare_failed_discard(
            &[Generation(1), Generation(2)],
            CommitSeq(state.commit_seq + 1),
        )
        .unwrap();
    drop(state);
    let operation = IntegrationOperation::DiscardFailedRetentionGenerations { discard };
    db.artifact_store
        .reclamation_faults()
        .arm(Point::BeforeRename, 1, FaultAction::Error)
        .unwrap();
    let (_, report) = db
        .commit_integration_with_reclamation_receipt(
            "system",
            "debt-discard",
            Digest::blake3(&serde_json::to_vec(&operation).unwrap()).value,
            operation,
            "reclaim.test",
            "reclaimed.test",
            "reclaim.test",
            2,
        )
        .unwrap();
    assert_eq!((report.quarantined, report.physical_pending), (1, 1));
    assert_eq!(db.wal.lock().unwrap().snapshot().head, 8);
    assert_eq!(db.storage.head().unwrap(), CommitSeq(8));
    assert!(db.artifact_store.contains(&key(1)).unwrap());
    assert!(!db.artifact_store.contains(&key(2)).unwrap());
    assert!(db.artifact_store.contains(&key(3)).unwrap());
    report
}

#[test]
fn real_failed_debt_reader_busy_retries_on_empty_queue_and_counts_only_actual_receipts() {
    let root = directory();
    let db = bound_failed_db(root.path());
    leave_failed_debt(&db);
    let digest = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .get(Generation(1))
        .unwrap()
        .unwrap()
        .artifact
        .unwrap()
        .manifest_digest;
    let independent = LocalArtifactStore::open(root.path().join("index-artifacts")).unwrap();
    let opened = independent.open_range(&key(1), &digest).unwrap();
    let source = opened.files["fixture.bin"].source.clone();
    drop(opened);
    drop(independent);
    let before = db.metrics().unwrap();
    let pending = db.recover_artifact_debt_window().unwrap();
    assert_eq!(
        (
            pending.physical.physical_pending,
            pending.physical.quarantined
        ),
        (1, 0)
    );
    assert!(pending.scan_complete);
    assert!(db.artifact_store.contains(&key(1)).unwrap());
    assert_eq!(
        db.metrics().unwrap().index_artifact_physical_pending_total,
        before.index_artifact_physical_pending_total + 1
    );
    drop(source);
    let maintenance = db.run_index_maintenance("system").unwrap();
    assert!(!maintenance.attempted, "debt work is not an index rebuild");
    assert!(maintenance.success);
    assert!(!db.artifact_store.contains(&key(1)).unwrap());
    assert!(db.artifact_store.contains(&key(3)).unwrap());
    let after = db.metrics().unwrap();
    assert_eq!(after.commit_seq, 8);
    assert_eq!(
        after.index_artifact_quarantines_total,
        before.index_artifact_quarantines_total + 1
    );
    let again = db.recover_artifact_debt_window().unwrap();
    assert_eq!(
        (
            again.physical.quarantined,
            again.physical.quarantined_bytes,
            again.physical.physical_pending
        ),
        (0, 0, 0)
    );
    assert_eq!(db.artifact_store.load_memory_budget().usage().used, 0);
}

#[test]
fn real_failed_debt_immutable_refuses_and_writable_startup_recovers_without_logical_writes() {
    let root = directory();
    let db = bound_failed_db(root.path());
    leave_failed_debt(&db);
    let view = CatalogView::from_state(&db.state.read().unwrap());
    let files = crate::engine::retention_catalog_tests::reclamation::disk_files(root.path());
    let error = Coordinator::new()
        .startup(
            &view,
            &db.artifact_store,
            indexes::IndexStartupMode::ImmutableReplica,
            Deadline::unbounded(),
        )
        .unwrap_err();
    assert_eq!(error.code, "RETENTION_RECLAIMED_ARTIFACT_PRESENT");
    assert_eq!(
        crate::engine::retention_catalog_tests::reclamation::disk_files(root.path()),
        files
    );
    drop(db);
    let reopened = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    assert!(reopened.is_ready());
    assert_eq!(reopened.wal.lock().unwrap().snapshot().head, 8);
    assert_eq!(reopened.storage.head().unwrap(), CommitSeq(8));
    assert!(!reopened.artifact_store.contains(&key(1)).unwrap());
    assert!(!reopened.artifact_store.contains(&key(2)).unwrap());
    assert!(reopened.artifact_store.contains(&key(3)).unwrap());
    assert_eq!(
        reopened
            .state
            .read()
            .unwrap()
            .catalog
            .retention_catalog
            .get(Generation(1))
            .unwrap()
            .unwrap()
            .reclaimed_at,
        Some(CommitSeq(8))
    );
    assert_eq!(reopened.artifact_store.load_memory_budget().usage().used, 0);
}

#[test]
fn real_namespace_barrier_failure_keeps_window_for_retry_and_does_not_move_more_debt() {
    let root = directory();
    let db = bound_failed_db(root.path());
    leave_failed_debt(&db);
    let faults = db.artifact_store.reclamation_faults();
    faults
        .arm(Point::BeforeGenerationsSync, 1, FaultAction::Error)
        .unwrap();
    let report = db.recover_artifact_debt_window().unwrap();
    assert_eq!(
        (
            report.physical.physical_pending,
            report.physical.quarantined,
            report.physical.quarantined_bytes
        ),
        (2, 0, 0)
    );
    assert!(!report.scan_complete);
    assert!(faults.was_triggered());
    assert!(db.artifact_store.contains(&key(1)).unwrap());
    let retry = db.recover_artifact_debt_window().unwrap();
    assert_eq!(
        (retry.physical.physical_pending, retry.physical.quarantined),
        (0, 1)
    );
    assert!(retry.physical.quarantined_bytes > 0);
    assert!(retry.scan_complete);
    assert_eq!(db.metrics().unwrap().commit_seq, 8);
}

#[cfg(unix)]
const CHILD: &str = "engine::artifact_debt::tests::runtime::debt_worker_child_harness";

#[test]
fn real_worker_rename_unwind_retries_same_coordinator_without_poison_busy_or_double_bytes() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    let root = directory();
    let db = bound_failed_db(root.path());
    leave_failed_debt(&db);
    let before = db.metrics().unwrap();
    db.artifact_store
        .reclamation_faults()
        .arm(Point::Renamed, 1, FaultAction::Panic)
        .unwrap();
    assert!(catch_unwind(AssertUnwindSafe(|| db.run_index_maintenance("system"))).is_err());
    assert!(db.artifact_debt.is_poisoned());
    assert!(!db.artifact_store.contains(&key(1)).unwrap());
    assert_eq!(db.artifact_store.load_memory_budget().usage().used, 0);
    // The original commit/Storage health was not involved in this worker panic.
    assert!(db.is_ready());
    let report = db.recover_artifact_debt_window().unwrap();
    assert!(!db.artifact_debt.is_poisoned());
    assert_eq!(
        (
            report.physical.physical_pending,
            report.physical.quarantined,
            report.physical.quarantined_bytes
        ),
        (0, 0, 0)
    );
    assert!(report.scan_complete);
    let after = db.metrics().unwrap();
    assert_eq!(after.commit_seq, before.commit_seq);
    assert_eq!(db.wal.lock().unwrap().snapshot().head, 8);
    assert_eq!(db.storage.head().unwrap(), CommitSeq(8));
    assert_eq!(
        after.index_artifact_quarantines_total,
        before.index_artifact_quarantines_total
    );
    assert_eq!(db.artifact_store.load_memory_budget().usage().used, 0);
    assert!(db.artifact_store.contains(&key(3)).unwrap());
}

#[cfg(unix)]
#[test]
#[ignore = "explicit owned child proves writer progress during paused real namespace I/O"]
fn debt_worker_child_harness() {
    let root = PathBuf::from(std::env::var_os("COGNIVIUM_DEBT_CHILD_ROOT").expect("explicit root"));
    let control =
        PathBuf::from(std::env::var_os("COGNIVIUM_DEBT_CHILD_CONTROL").expect("explicit control"));
    assert_eq!(root, fs::canonicalize(&root).unwrap());
    assert_eq!(control, fs::canonicalize(&control).unwrap());
    assert_ne!(root, control);
    let db = Arc::new(bound_failed_db(&root));
    leave_failed_debt(&db);
    db.artifact_store
        .reclamation_faults()
        .arm_pause(
            Point::BeforeGenerationsSync,
            1,
            control.join("paused"),
            b"debt-sync".to_vec(),
        )
        .unwrap();
    let worker = db.clone();
    std::thread::spawn(move || worker.run_index_maintenance("system").unwrap());
    let deadline = Instant::now() + Duration::from_secs(30);
    while !control.join("paused").try_exists().unwrap() {
        assert!(
            Instant::now() < deadline,
            "worker did not reach real namespace pause"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(db.state.try_write().expect("State is not held across FS"));
    let mut input = crate::engine::tests::input();
    input.subject = "entity:writer-during-debt-sync".into();
    db.ingest("tenant-a", "writer-during-debt-sync", input)
        .unwrap();
    assert_eq!(db.metrics().unwrap().commit_seq, 9);
    fs::write(control.join("writer-committed"), b"durable-head=9").unwrap();
    loop {
        std::thread::park();
    }
}

#[cfg(unix)]
#[test]
fn real_paused_debt_io_releases_state_and_commit_for_writer_then_restart_recovers() {
    use cognivium_testkit::process::{
        ChildGuard, ChildSignal, signal_and_wait, wait_for_pause_marker,
    };
    use std::process::Command;
    let root = directory();
    let control = directory();
    let mut child = ChildGuard(
        Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", CHILD, "--nocapture"])
            .env("COGNIVIUM_DEBT_CHILD_ROOT", root.path())
            .env("COGNIVIUM_DEBT_CHILD_CONTROL", control.path())
            .spawn()
            .unwrap(),
    );
    wait_for_pause_marker(&mut child, &control.path().join("writer-committed")).unwrap();
    assert_eq!(
        fs::read(control.path().join("writer-committed")).unwrap(),
        b"durable-head=9"
    );
    let status = signal_and_wait(&mut child, ChildSignal::Kill).unwrap();
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(status.signal(), Some(9));
    let reopened = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    assert_eq!(reopened.wal.lock().unwrap().snapshot().head, 9);
    assert_eq!(reopened.storage.head().unwrap(), CommitSeq(9));
    assert!(
        reopened
            .state
            .read()
            .unwrap()
            .knowledge
            .claim_versions
            .iter()
            .any(|claim| claim.subject == "entity:writer-during-debt-sync")
    );
    assert!(!reopened.artifact_store.contains(&key(1)).unwrap());
    assert!(reopened.artifact_store.contains(&key(3)).unwrap());
}
