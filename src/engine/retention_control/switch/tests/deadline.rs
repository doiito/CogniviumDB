use super::*;

#[test]
fn actual_switch_expiry_after_storage_prepare_preserves_old_runtime_and_can_retry() {
    let (_root, db) = fixture();
    activate(&db, "first", 1, None);
    ready(&db, 2);
    let old = db.retention_runtime.snapshot().unwrap();
    let (entered, release) = db.arm_integration_storage_prepared_pause();
    let deadline = Deadline::after(Duration::from_secs(5));
    std::thread::scope(|threads| {
        let running = threads.spawn(|| {
            let result = db.activate_retention_generation(
                "system",
                "expired-switch",
                &request(2, Some(1)),
                &scope(),
                deadline,
            );
            assert!(matches!(result, Err(Error::DeadlineExceeded)));
        });
        entered.recv_timeout(Duration::from_secs(30)).unwrap();
        assert_eq!(db.metrics().unwrap().commit_seq, 6);
        assert_eq!(db.storage.head().unwrap(), CommitSeq(6));
        assert_eq!(db.retention_runtime.snapshot().unwrap(), old);
        assert!(
            db.storage
                .maintenance_snapshot()
                .unwrap()
                .prepared_write_pending
        );
        std::thread::sleep(deadline.remaining() + Duration::from_millis(5));
        release.send(()).unwrap();
        running.join().unwrap();
    });
    assert_eq!(db.metrics().unwrap().commit_seq, 6);
    assert_eq!(db.retention_runtime.snapshot().unwrap(), old);
    assert!(
        !db.storage
            .maintenance_snapshot()
            .unwrap()
            .prepared_write_pending
    );
    assert_eq!(db.retention_read_memory.usage().used, 0);
    assert!(db.is_ready());
    assert_eq!(
        activate(&db, "expired-switch", 2, Some(1))
            .view()
            .commit_seq,
        7
    );
}
