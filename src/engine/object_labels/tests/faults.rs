use super::*;
use cognivium_wal::{FaultAction, FaultPoint};

#[test]
fn atomic_creation_wal_error_and_panic_never_split_business_and_labels() {
    for point in FaultPoint::APPEND {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let (db, root, record) = atomic_create::published_first_create();
            let controller = db.wal_faults().unwrap();
            controller.arm(point, 1, action).unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                atomic_create::try_commit_created(&db, record.clone())
            }));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(result.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!(),
            }
            assert!(controller.was_triggered(), "{point:?}");
            assert!(!db.is_ready());
            drop(db);
            let reopened = Database::open(test_config::bounded_database_fixture(
                &root.path().join("source"),
            ))
            .unwrap();
            let committed = complete(point);
            assert_eq!(
                reopened.metrics().unwrap().commit_seq,
                1 + u64::from(committed)
            );
            assert_eq!(
                reopened
                    .state
                    .read()
                    .unwrap()
                    .resource
                    .resources
                    .contains_key("r"),
                committed,
            );
            let target = ObjectLabelTarget {
                kind: ObjectKind::Resource,
                id: "r".into(),
            };
            let labels = reopened.current_object_labels(&admin(), &target, 30_000);
            assert_eq!(labels.is_ok(), committed, "{point:?}");
            if let Ok(labels) = labels {
                assert_eq!(labels.labels(&reopened).unwrap().object_commit, 2);
            }
            assert_eq!(
                reopened.outbox("tenant-a", 1, 1).unwrap().len(),
                if committed { 2 } else { 0 },
                "{point:?}"
            );
            assert_eq!(
                reopened
                    .integration_replay_for_request(
                        "tenant-a",
                        &record.idempotency_key,
                        record.request_digest.as_deref().unwrap(),
                    )
                    .unwrap()
                    .is_some(),
                committed,
                "{point:?}"
            );
            assert_eq!(
                reopened.verify().unwrap().security_labels_checked,
                u64::from(committed)
            );
        }
    }
}

#[test]
fn atomic_creation_process_exit_recovers_one_business_and_label_commit() {
    const ROOT: &str = "COGNIVIUM_ATOMIC_CREATE_FAULT_ROOT";
    const INDEX: &str = "COGNIVIUM_ATOMIC_CREATE_FAULT_INDEX";
    if let Some(root) = std::env::var_os(ROOT) {
        let root = Path::new(&root);
        let index = std::env::var(INDEX).unwrap().parse::<usize>().unwrap();
        let record: IntegrationRecord =
            serde_json::from_slice(&fs::read(root.join("record.json")).unwrap()).unwrap();
        let db =
            Database::open(test_config::bounded_database_fixture(&root.join("source"))).unwrap();
        db.wal_faults()
            .unwrap()
            .arm(FaultPoint::APPEND[index], 1, FaultAction::Exit)
            .unwrap();
        let _ = atomic_create::try_commit_created(&db, record);
        std::process::exit(91);
    }
    for (index, point) in FaultPoint::APPEND.into_iter().enumerate() {
        let (db, root, record) = atomic_create::published_first_create();
        fs::write(
            root.path().join("record.json"),
            serde_json::to_vec(&record).unwrap(),
        )
        .unwrap();
        drop(db);
        let status = cognivium_testkit::process::run(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "engine::object_labels::tests::faults::atomic_creation_process_exit_recovers_one_business_and_label_commit", "--nocapture"])
                .env(ROOT, root.path())
                .env(INDEX, index.to_string()),
        )
        .unwrap();
        assert_eq!(status.code(), Some(86), "{point:?}");
        let reopened = Database::open(test_config::bounded_database_fixture(
            &root.path().join("source"),
        ))
        .unwrap();
        let committed = complete(point);
        assert_eq!(
            reopened.metrics().unwrap().commit_seq,
            1 + u64::from(committed)
        );
        assert_eq!(
            reopened
                .state
                .read()
                .unwrap()
                .resource
                .resources
                .contains_key("r"),
            committed
        );
        let target = ObjectLabelTarget {
            kind: ObjectKind::Resource,
            id: "r".into(),
        };
        assert_eq!(
            reopened
                .current_object_labels(&admin(), &target, 30_000)
                .is_ok(),
            committed
        );
        assert_eq!(
            reopened.outbox("tenant-a", 1, 1).unwrap().len(),
            if committed { 2 } else { 0 }
        );
        assert_eq!(
            reopened.verify().unwrap().security_labels_checked,
            u64::from(committed)
        );
    }
}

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
fn baseline(root: &Path) {
    let db = Database::open(test_config::bounded_database_fixture(root)).unwrap();
    policy(&db, 1, None, true);
    let object = resource(&db, None);
    assert_eq!(object.commit_seq, 2);
    db.update_object_labels(&admin(), "first-label", &request(1, 2, None, false))
        .unwrap();
}
fn recovered(root: &Path, point: FaultPoint) {
    let db = Database::open(test_config::bounded_database_fixture(root)).unwrap();
    let expected = 1 + u64::from(complete(point));
    let target = request(1, 2, Some(1), true);
    let labels = db
        .current_object_labels(&admin(), &target.target, 30_000)
        .unwrap();
    assert_eq!(labels.labels(&db).unwrap().revision, expected, "{point:?}");
    assert_eq!(labels.labels(&db).unwrap().metadata.denied, complete(point));
    let state = labels.security_state(&db).unwrap();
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
    assert_eq!(state.generation(), expected + 1);
    assert_ne!(
        state.labels_root(),
        cognivium_authenticated_map::empty_root()
    );
    let operator =
        ObjectPolicyPrincipal::bootstrap("tenant-a", "operator", 7, [0x51; 32], scope(None))
            .unwrap();
    assert_eq!(
        db.current_object_policy(&operator, 30_000)
            .unwrap()
            .generation(),
        1
    );
    let response = db
        .update_object_labels(&admin(), "revoke", &target)
        .unwrap()
        .result;
    assert_eq!(response.commit_seq, 4);
    assert_eq!(response.idempotent_replay, complete(point));
    assert!(
        db.update_object_labels(&admin(), "revoke", &target)
            .unwrap()
            .result
            .idempotent_replay
    );
    let labels = db
        .current_object_labels(&admin(), &target.target, 30_000)
        .unwrap();
    assert_eq!(labels.security_state(&db).unwrap().generation(), 3);
    assert!(labels.labels(&db).unwrap().metadata.denied);
    assert_eq!(db.audit("tenant-a", 0, 10).unwrap().len(), 4);
    assert_eq!(db.outbox("tenant-a", 0, 10).unwrap().len(), 4);
    assert_eq!(db.verify().unwrap().security_labels_checked, 1);
}
#[test]
fn all_wal_append_error_and_panic_boundaries_recover_one_label_transaction() {
    for point in FaultPoint::APPEND {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let root = tempfile::tempdir().unwrap();
            baseline(root.path());
            let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
            let target = request(1, 2, Some(1), true);
            let lease = db
                .current_object_labels(&admin(), &target.target, 30_000)
                .unwrap();
            let controller = db.wal_faults().unwrap();
            controller.arm(point, 1, action).unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                db.update_object_labels(&admin(), "revoke", &target)
            }));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err()),
                FaultAction::Panic => assert!(result.is_err()),
                FaultAction::Exit => unreachable!(),
            }
            assert!(controller.was_triggered());
            assert!(!db.is_ready());
            assert!(matches!(
                lease.labels(&db),
                Err(Error::RecoveryRequired { .. })
            ));
            assert_eq!(db.state.read().unwrap().commit_seq, 3);
            drop(lease);
            drop(db);
            recovered(root.path(), point);
        }
    }
}
#[test]
fn all_wal_append_process_exit_boundaries_recover_one_label_transaction() {
    const ROOT: &str = "COGNIVIUM_LABEL_FAULT_ROOT";
    const INDEX: &str = "COGNIVIUM_LABEL_FAULT_INDEX";
    if let Some(root) = std::env::var_os(ROOT) {
        let index = std::env::var(INDEX).unwrap().parse::<usize>().unwrap();
        let db = Database::open(test_config::bounded_database_fixture(Path::new(&root))).unwrap();
        db.wal_faults()
            .unwrap()
            .arm(FaultPoint::APPEND[index], 1, FaultAction::Exit)
            .unwrap();
        let _ = db.update_object_labels(&admin(), "revoke", &request(1, 2, Some(1), true));
        std::process::exit(91);
    }
    for (index, point) in FaultPoint::APPEND.into_iter().enumerate() {
        let root = tempfile::tempdir().unwrap();
        baseline(root.path());
        let status = cognivium_testkit::process::run(std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "engine::object_labels::tests::faults::all_wal_append_process_exit_boundaries_recover_one_label_transaction", "--nocapture"])
            .env(ROOT, root.path()).env(INDEX, index.to_string())).unwrap();
        assert_eq!(status.code(), Some(86), "{point:?}");
        recovered(root.path(), point);
    }
}
