use super::*;
#[cfg(feature = "fault-injection")]
use {cognivium_testkit::fault::FaultAction, cognivium_wal::FaultPoint};

fn same_request(
    db: &Database,
    discard: bool,
    reclaim: &RetentionReclaimRequest,
    failed: &RetentionDiscardFailedRequest,
    deadline: Deadline,
) -> Result<RetentionTerminalReceipt> {
    if discard {
        db.discard_failed_retention_generations(
            "system",
            "terminal-cut",
            failed,
            &physical::manage(),
            deadline,
        )
    } else {
        db.reclaim_retention_generations(
            "system",
            "terminal-cut",
            reclaim,
            &physical::manage(),
            deadline,
        )
    }
}

#[test]
#[cfg(feature = "fault-injection")]
fn both_public_terminal_wal_error_and_unwind_matrices_recover_one_original_batch() {
    let _intensive_io =
        crate::engine::retention_control::tests::intensive_io_permit("terminal.public_wal");
    for discard in [false, true] {
        for point in FaultPoint::APPEND {
            for action in [FaultAction::Error, FaultAction::Panic] {
                let (root, db) = fixture(discard);
                let reclaim = reclaim_request(&db);
                let failed = discard_request(&db);
                let before = db.metrics().unwrap().commit_seq;
                db.wal_faults().unwrap().arm(point, 1, action).unwrap();
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    same_request(&db, discard, &reclaim, &failed, Deadline::unbounded())
                }));
                match action {
                    FaultAction::Error => assert!(result.unwrap().is_err()),
                    FaultAction::Panic => assert!(result.is_err()),
                    _ => unreachable!(),
                }
                drop(db);
                let reopened =
                    Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
                let recovered = reopened.metrics().unwrap().commit_seq;
                assert!([before, before + 1].contains(&recovered));
                let receipt =
                    same_request(&reopened, discard, &reclaim, &failed, Deadline::unbounded())
                        .unwrap();
                assert_eq!(receipt.view().commit_seq, before + 1);
                assert_eq!(receipt.view().idempotent_replay, recovered == before + 1);
                assert_eq!(reopened.metrics().unwrap().commit_seq, before + 1);
                println!(
                    "TERMINAL_WAL discard={discard} point={point:?} action={action:?} recovered={recovered} final={}",
                    before + 1
                );
            }
        }
    }
}

#[test]
fn expiry_after_real_storage_prepare_releases_all_claims_without_wal_and_allows_same_key_retry() {
    for discard in [false, true] {
        let (root, db) = fixture(discard);
        let reclaim = reclaim_request(&db);
        let failed = discard_request(&db);
        let head = db.metrics().unwrap().commit_seq;
        let (entered, release) = db.arm_integration_storage_prepared_pause();
        let deadline = Deadline::after(Duration::from_secs(5));
        std::thread::scope(|threads| {
            let running = threads.spawn(|| same_request(&db, discard, &reclaim, &failed, deadline));
            entered.recv_timeout(Duration::from_secs(30)).unwrap();
            assert_eq!(db.wal.lock().unwrap().snapshot().head, head);
            assert!(db.artifact_store.contains(&key(1)).unwrap());
            std::thread::sleep(deadline.remaining() + Duration::from_millis(5));
            release.send(()).unwrap();
            let error = running.join().unwrap().unwrap_err();
            assert!(
                matches!(&error, Error::DeadlineExceeded)
                    || matches!(&error, Error::Backpressure {code,..} if code == "IO_OPERATION_DEADLINE")
            );
        });
        assert_eq!(db.storage.head().unwrap(), CommitSeq(head));
        assert_eq!(db.metrics().unwrap().commit_seq, head);
        assert!(db.is_ready());
        assert!(db.artifact_store.contains(&key(1)).unwrap());
        assert_eq!(db.retention_read_memory.usage().used, 0);
        // Shared claim owner must be released even after actual deadline expiry.
        let binding = db
            .state
            .read()
            .unwrap()
            .catalog
            .retention_catalog
            .get(Generation(1))
            .unwrap()
            .unwrap()
            .artifact
            .unwrap();
        drop(
            db.artifact_store
                .open_range(&key(1), &binding.manifest_digest)
                .unwrap(),
        );
        assert_eq!(
            same_request(&db, discard, &reclaim, &failed, Deadline::unbounded())
                .unwrap()
                .view()
                .commit_seq,
            head + 1
        );
        drop((db, root));
    }
}

#[test]
fn expiry_after_durable_apply_keeps_known_logical_receipt_and_pending_physical_debt() {
    let (root, db) = fixture(true);
    let reclaim = reclaim_request(&db);
    let failed = discard_request(&db);
    let head = db.metrics().unwrap().commit_seq;
    let (entered, release) = db.arm_reclamation_committed_pause();
    let deadline = Deadline::after(Duration::from_secs(5));
    let original = std::thread::scope(|threads| {
        let running = threads.spawn(|| same_request(&db, true, &reclaim, &failed, deadline));
        entered.recv_timeout(Duration::from_secs(30)).unwrap();
        assert_eq!(db.metrics().unwrap().commit_seq, head + 1);
        assert_eq!(db.wal.lock().unwrap().snapshot().head, head + 1);
        assert_eq!(db.storage.head().unwrap(), CommitSeq(head + 1));
        std::thread::sleep(deadline.remaining() + Duration::from_millis(5));
        release.send(()).unwrap();
        let receipt = running.join().unwrap().unwrap();
        assert_eq!(receipt.progress().unwrap().physical_pending, 1);
        assert_eq!(receipt.progress().unwrap().quarantined, 0);
        assert_eq!(receipt.progress().unwrap().quarantined_bytes, 0);
        assert!(db.artifact_store.contains(&key(1)).unwrap());
        receipt.view().clone()
    });
    drop(db);
    let reopened = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    assert!(!reopened.artifact_store.contains(&key(1)).unwrap());
    let replay = same_request(&reopened, true, &reclaim, &failed, Deadline::unbounded()).unwrap();
    assert_eq!(replay.view().commit_seq, original.commit_seq);
    assert_eq!(replay.view().trace_id, original.trace_id);
    assert!(replay.view().idempotent_replay);
    assert_eq!(replay.progress(), None);
}
