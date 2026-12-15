use super::*;
use cognivium_testkit::fault::FaultController;
use std::{sync::mpsc, time::Duration};

#[test]
fn real_scanned_audit_releases_engine_and_rejects_concurrent_authority_change() {
    let _physical = physical();
    let f = prepared(Some(4));
    let head = f.db.commit_seq().unwrap();
    let parent = f.db.runtime.test_retention_catalog_memory().unwrap();
    let baseline = parent.usage().used;
    std::thread::scope(|threads| {
        let gate = FaultController::<u8>::default();
        // Releases before scoped joins if any original five-second assertion fails.
        let pause = gate.arm_releasable_pause(1, 1).unwrap();
        let (sent, received) = mpsc::channel();
        let db = f.db.clone();
        let worker = threads.spawn(move || {
            db.runtime.test_at_key_audit_scan(
                move |bytes| {
                    sent.send(bytes).unwrap();
                    gate.hit(1).unwrap();
                },
                || db.key_dependency_snapshot(),
            )
        });
        assert!(pause.wait_until_entered(Duration::from_secs(5)).unwrap());
        let retained = received.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(retained > 0);
        assert!(parent.usage().used >= baseline + retained);
        assert!(f.db.runtime.test_retention_engine_available());
        f.db.ready().unwrap();
        let (sent, received) = mpsc::channel();
        let writing = f.db.clone();
        let writer = threads.spawn(move || {
            sent.send(writing.ingest("tenant", "key-audit-advance", crate::engine::tests::input()))
                .unwrap()
        });
        let written = received
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        assert_eq!(written.commit_seq, head + 1);
        writer.join().unwrap();
        let during = parent.usage().used;
        pause.release();
        let error = worker.join().unwrap().unwrap_err();
        assert!(
            matches!(error, Error::Backpressure { ref code, .. } if code == "ENCRYPTION_DEPENDENCY_AUDIT_STALE"),
            "{error:?}"
        );
        assert_eq!(parent.usage().used + retained, during);
    });
    assert_eq!(
        f.db.key_dependency_snapshot().unwrap().snapshot_seq,
        head + 1
    );
    f.db.ready().unwrap();
}
