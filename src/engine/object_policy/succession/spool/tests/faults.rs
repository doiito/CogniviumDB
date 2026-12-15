use super::*;
use cognivium_external_sort::{FaultAction, FaultController, FaultPoint};

fn config(root: &Path, controller: Option<FaultController>) -> DatabaseConfig {
    let mut config = test_config::bounded_database_fixture(root);
    // Tighten this small new fixture only to reach every merge/remove boundary.
    config
        .projection_migration
        .sort_policy
        .maximum_records_per_run = 2;
    config.projection_migration.sort_policy.fan_in = 2;
    config.projection_migration.scratch_fault_controller = controller;
    config
}
fn assert_recovered(root: &Path, target: PolicyFloor) {
    let db = Database::open(config(root, None)).unwrap();
    let current = floor(&db);
    assert_eq!(current.security, target.security);
    assert_eq!(current.policy_generation, target.policy_generation);
    assert_eq!(current.policy_digest, target.policy_digest);
    db.verify().unwrap();
    assert!(
        fs::read_dir(root.join("projection-scratch"))
            .unwrap()
            .next()
            .is_none()
    );
}
#[test]
fn every_sort_error_and_panic_boundary_leaves_native_history_unchanged_and_scratch_recoverable() {
    for point in FaultPoint::SORT_MUTATIONS {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let root = tempfile::tempdir().unwrap();
            let controller = FaultController::default();
            let db = Database::open(config(root.path(), Some(controller.clone()))).unwrap();
            let base = populate(&db, 4);
            db.checkpoint().unwrap();
            let target = floor(&db);
            let provider = Arc::new(Floors {
                value: Mutex::new(base),
                available: AtomicBool::new(true),
            });
            controller.arm(point, 1, action).unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                db.prepare_object_security_history(
                    &db.trusted_host_security_history_maintenance(),
                    &principal(),
                    &authority(),
                    provider,
                    work(),
                )
            }));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(result.is_err(), "{point:?}"),
                _ => unreachable!(),
            }
            assert!(controller.was_triggered(), "{point:?}");
            assert_eq!(floor(&db).security, target.security);
            drop(db);
            assert_recovered(root.path(), target);
        }
    }
}
#[test]
#[ignore = "runs 13 independently observed process exits"]
fn each_sort_process_exit_recovers_native_history_without_publishing_any_prefix() {
    const CHILD: &str = "COGNIVIUM_SECURITY_SPOOL_EXIT_ROOT";
    const INDEX: &str = "COGNIVIUM_SECURITY_SPOOL_EXIT_INDEX";
    if let Some(root) = std::env::var_os(CHILD) {
        let root = PathBuf::from(root);
        let index = std::env::var(INDEX).unwrap().parse::<usize>().unwrap();
        let controller = FaultController::default();
        let db = Database::open(config(&root.join("db"), Some(controller.clone()))).unwrap();
        let provider = db
            .private_file_object_policy_floors(
                &root.join("floor.json"),
                "control-a",
                Duration::from_secs(30),
                30_000,
            )
            .unwrap();
        controller
            .arm(FaultPoint::SORT_MUTATIONS[index], 1, FaultAction::Exit)
            .unwrap();
        let _ = db.prepare_object_security_history(
            &db.trusted_host_security_history_maintenance(),
            &principal(),
            &authority(),
            provider,
            work(),
        );
        std::process::exit(92);
    }
    for index in 0..FaultPoint::SORT_MUTATIONS.len() {
        let root = tempfile::tempdir().unwrap();
        let db = Database::open(config(&root.path().join("db"), None)).unwrap();
        let base = populate(&db, 4);
        db.checkpoint().unwrap();
        let target = floor(&db);
        write_floor(&root.path().join("floor.json"), base);
        drop(db);
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("engine::object_policy::succession::spool::tests::faults::each_sort_process_exit_recovers_native_history_without_publishing_any_prefix")
            .args(["--ignored", "--exact", "--nocapture"]).env(CHILD, root.path())
            .env(INDEX, index.to_string()).status().unwrap();
        assert_eq!(status.code(), Some(86), "sort[{index}]");
        assert_recovered(&root.path().join("db"), target);
    }
}
