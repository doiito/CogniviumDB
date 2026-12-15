use super::*;
use cognivium_wal::{FaultAction, FaultPoint};

fn complete(point: FaultPoint) -> bool {
    matches!(
        point,
        FaultPoint::FrameWritten
            | FaultPoint::BeforeDataSync
            | FaultPoint::DataSynced
            | FaultPoint::BeforeInstall
            | FaultPoint::Installed
    )
}

fn assert_recovered(root: &Path, point: FaultPoint) {
    let db = Database::open(test_config::bounded_database_fixture(root)).unwrap();
    let admin = principal("tenant-a", "admin-a", true);
    let expected = 1 + u64::from(complete(point));
    let state = db
        .current_object_policy(&admin, 30_000)
        .unwrap()
        .security_state(&db)
        .unwrap();
    assert_eq!(state.generation(), expected, "{point:?}");
    let head = db.state.read().unwrap().commit_seq;
    let snapshot =
        authority::AuthorityRepository::capture_authority(&db.storage, head, head).unwrap();
    assert_eq!(
        snapshot
            .security_history_link(
                "tenant-a",
                state.generation(),
                Deadline::after(Duration::from_secs(30))
            )
            .unwrap()
            .unwrap()
            .current,
        state.chain_state()
    );
    assert!(
        snapshot
            .security_history_link(
                "tenant-a",
                state.generation() + 1,
                Deadline::after(Duration::from_secs(30))
            )
            .unwrap()
            .is_none()
    );
    assert_eq!(
        state.labels_root(),
        cognivium_authenticated_map::empty_root()
    );
    assert_eq!(
        db.current_object_policy(&admin, 30_000)
            .unwrap()
            .generation(),
        expected,
        "{point:?}"
    );
    let response = db
        .publish_object_policy(&admin, "next", &request("tenant-a", 2, Some(1), "admin-a"))
        .unwrap();
    assert_eq!(response.commit_seq, 2);
    assert_eq!(response.idempotent_replay, complete(point));
    assert_eq!(
        db.current_object_policy(&admin, 30_000)
            .unwrap()
            .security_state(&db)
            .unwrap()
            .generation(),
        2
    );
    assert!(
        db.publish_object_policy(&admin, "next", &request("tenant-a", 2, Some(1), "admin-a"))
            .unwrap()
            .idempotent_replay
    );
    assert_eq!(db.audit("tenant-a", 0, 10).unwrap().len(), 2);
    assert_eq!(db.outbox("tenant-a", 0, 10).unwrap().len(), 2);
    assert_eq!(db.verify().unwrap().commit_seq, 2);
}

#[test]
fn all_wal_append_error_and_panic_boundaries_recover_one_policy_transaction() {
    for point in FaultPoint::APPEND {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let root = tempfile::tempdir().unwrap();
            let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
            let admin = principal("tenant-a", "admin-a", true);
            db.publish_object_policy(&admin, "first", &request("tenant-a", 1, None, "admin-a"))
                .unwrap();
            let controller = db.wal_faults().unwrap();
            let lease = db.current_object_policy(&admin, 30_000).unwrap();
            controller.arm(point, 1, action).unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                db.publish_object_policy(
                    &admin,
                    "next",
                    &request("tenant-a", 2, Some(1), "admin-a"),
                )
            }));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err()),
                FaultAction::Panic => assert!(result.is_err()),
                FaultAction::Exit => unreachable!(),
            }
            assert!(controller.was_triggered());
            assert!(!db.is_ready());
            assert!(matches!(
                lease.verify_current(&db),
                Err(Error::RecoveryRequired { .. })
            ));
            assert_eq!(db.state.read().unwrap().commit_seq, 1);
            drop(db);
            assert_recovered(root.path(), point);
        }
    }
}

#[test]
fn all_wal_append_process_exit_boundaries_recover_one_policy_transaction() {
    const CHILD_ROOT: &str = "COGNIVIUM_OBJECT_POLICY_FAULT_ROOT";
    const CHILD_INDEX: &str = "COGNIVIUM_OBJECT_POLICY_FAULT_INDEX";
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        let index = std::env::var(CHILD_INDEX)
            .unwrap()
            .parse::<usize>()
            .unwrap();
        let db = Database::open(test_config::bounded_database_fixture(Path::new(&root))).unwrap();
        db.wal_faults()
            .unwrap()
            .arm(FaultPoint::APPEND[index], 1, FaultAction::Exit)
            .unwrap();
        let _ = db.publish_object_policy(
            &principal("tenant-a", "admin-a", true),
            "next",
            &request("tenant-a", 2, Some(1), "admin-a"),
        );
        std::process::exit(91);
    }
    for (index, point) in FaultPoint::APPEND.into_iter().enumerate() {
        let root = tempfile::tempdir().unwrap();
        let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
        db.publish_object_policy(
            &principal("tenant-a", "admin-a", true),
            "first",
            &request("tenant-a", 1, None, "admin-a"),
        )
        .unwrap();
        drop(db);
        let status=cognivium_testkit::process::run(std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact","engine::object_policy::tests::faults::all_wal_append_process_exit_boundaries_recover_one_policy_transaction","--nocapture"])
            .env(CHILD_ROOT,root.path()).env(CHILD_INDEX,index.to_string())).unwrap();
        assert_eq!(status.code(), Some(86), "{point:?}");
        assert_recovered(root.path(), point);
    }
}
