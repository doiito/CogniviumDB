use super::*;
mod trace;
use trace::{Stage, Trace};

#[test]
fn real_register_fail_and_ready_expiry_after_storage_prepare_is_before_wal_and_retryable() {
    for operation in ["register", "fail", "build"] {
        let (_root, db) = fixture(true);
        let before = durable(&db);
        let (entered, release) = db.arm_integration_storage_prepared_pause();
        let deadline = Deadline::after(Duration::from_secs(5));
        let trace = Trace::new(operation, deadline);
        std::thread::scope(|threads| {
            let running = threads.spawn(|| {
                trace.emit(Stage::Started, None, None);
                let manage = scope();
                match operation {
                    "register" => {
                        let request: RetentionRegisterRequest = serde_json::from_str(
                            r#"{"provider":"retention.paged","options":{"version":1},"deadline_ms":30000}"#,
                        ).unwrap();
                        let error = db.register_retention_generation(
                            "system", "after-prepare", &request, &manage, deadline,
                        ).unwrap_err();
                        trace.emit(Stage::Returned, Some(&error), None);
                        assert!(matches!(error, Error::DeadlineExceeded));
                    }
                    "fail" => {
                        let request = RetentionFailRequest {
                            failure_code: "BUILD_FAILED".into(), deadline_ms: 30_000,
                        };
                        let error = db.fail_retention_generation(
                            "system", 1, "after-prepare", &request, &manage, deadline,
                        ).unwrap_err();
                        trace.emit(Stage::Returned, Some(&error), None);
                        assert!(matches!(error, Error::DeadlineExceeded));
                    }
                    _ => {
                        let error = db.build_retention_generation(
                            "system", 1, "after-prepare", &request(), &manage, deadline,
                        ).unwrap_err();
                        trace.emit(Stage::Returned, Some(error.error()), Some(error.progress()));
                        assert!(matches!(error.error(), Error::DeadlineExceeded));
                    }
                }
            });
            // Bounded fixture wait, never mistake a missing boundary for success.
            entered.recv_timeout(Duration::from_secs(30)).unwrap();
            trace.emit(Stage::Entered, None, None);
            assert_eq!(durable(&db), before);
            assert_eq!(db.storage.head().unwrap(), CommitSeq(2));
            assert!(
                db.storage
                    .maintenance_snapshot()
                    .unwrap()
                    .prepared_write_pending
            );
            std::thread::sleep(deadline.remaining() + Duration::from_millis(5));
            release.send(()).unwrap();
            trace.emit(Stage::Released, None, None);
            running.join().unwrap();
        });
        assert_eq!(durable(&db), before);
        assert_eq!(db.storage.head().unwrap(), CommitSeq(2));
        assert!(
            !db.storage
                .maintenance_snapshot()
                .unwrap()
                .prepared_write_pending
        );
        assert!(db.is_ready());
        assert_eq!(control_memory(&db).usage().used, 0);
        match operation {
            "register" => {
                let request: RetentionRegisterRequest = serde_json::from_str(
                    r#"{"provider":"retention.paged","options":{"version":1},"deadline_ms":30000}"#,
                )
                .unwrap();
                assert_eq!(
                    db.register_retention_generation(
                        "system",
                        "after-prepare",
                        &request,
                        &scope(),
                        Deadline::unbounded()
                    )
                    .unwrap()
                    .view()
                    .commit_seq,
                    3
                );
            }
            "fail" => assert_eq!(
                db.fail_retention_generation(
                    "system",
                    1,
                    "after-prepare",
                    &RetentionFailRequest {
                        failure_code: "BUILD_FAILED".into(),
                        deadline_ms: 30_000
                    },
                    &scope(),
                    Deadline::unbounded()
                )
                .unwrap()
                .view()
                .commit_seq,
                3
            ),
            _ => {
                let result = build(&db, "after-prepare").unwrap();
                assert_eq!(result.view().commit_seq, 3);
                assert!(result.progress().recovered_publication_bytes > 0);
            }
        }
        println!("POST_STORAGE_PREPARE operation={operation} cancelled_head=2 retry_head=3");
    }
}
