use super::*;
use cognivium_external_sort::{FaultAction, FaultController, FaultPoint};
fn baseline() -> PathBuf {
    PathBuf::from(
        std::env::var_os("COGNIVIUM_SECURITY_HISTORY_BASELINE").expect("bound actual old baseline"),
    )
}
fn config(root: &Path) -> DatabaseConfig {
    let mut config = test_config::bounded_database_fixture(root);
    // Tighten only this new small fixture to force multiple spill/merge runs.
    config
        .projection_migration
        .sort_policy
        .maximum_records_per_run = 2;
    config.projection_migration.sort_policy.fan_in = 2;
    config
}
fn assert_recovered(root: &Path) {
    let db = Database::open(config(root)).unwrap();
    assert_eq!(
        (security(&db).generation(), security(&db).commit_seq()),
        (4, 5)
    );
    assert_eq!(db.verify().unwrap().security_labels_checked, 1);
    for generation in 1..=4 {
        assert_eq!(
            link(&db, generation).unwrap().current.generation,
            generation
        );
    }
    assert!(
        fs::read_dir(root.join("projection-scratch"))
            .unwrap()
            .next()
            .is_none()
    );
}
#[test]
#[ignore = "requires actual source-bound multi-policy predecessor fixture"]
fn actual_old_backfill_all_sort_error_and_panic_boundaries_leave_recoverable_history() {
    let baseline = baseline();
    for point in FaultPoint::SORT_MUTATIONS {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let root = tempfile::tempdir().unwrap();
            copy_tree(&baseline, root.path()).unwrap();
            let controller = FaultController::default();
            controller.arm(point, 1, action).unwrap();
            let mut config = config(root.path());
            config.projection_migration.scratch_fault_controller = Some(controller.clone());
            let result =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| Database::open(config)));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(result.is_err(), "{point:?}"),
                _ => unreachable!(),
            }
            assert!(controller.was_triggered(), "{point:?}");
            assert_recovered(root.path());
        }
    }
}
#[test]
#[ignore = "requires actual source-bound multi-policy predecessor fixture and independent exits"]
fn actual_old_backfill_each_sort_process_exit_recovers_and_reconciles_once() {
    const CHILD: &str = "COGNIVIUM_SECURITY_HISTORY_EXIT_ROOT";
    const INDEX: &str = "COGNIVIUM_SECURITY_HISTORY_EXIT_INDEX";
    if let Some(root) = std::env::var_os(CHILD) {
        let index = std::env::var(INDEX).unwrap().parse::<usize>().unwrap();
        let controller = FaultController::default();
        controller
            .arm(FaultPoint::SORT_MUTATIONS[index], 1, FaultAction::Exit)
            .unwrap();
        let mut config = config(Path::new(&root));
        config.projection_migration.scratch_fault_controller = Some(controller);
        let _ = Database::open(config);
        std::process::exit(92);
    }
    let baseline = baseline();
    for index in 0..FaultPoint::SORT_MUTATIONS.len() {
        let root = tempfile::tempdir().unwrap();
        copy_tree(&baseline, root.path()).unwrap();
        let status=std::process::Command::new(std::env::current_exe().unwrap())
            .arg("engine::object_labels::tests::security_anchor::history::faults::actual_old_backfill_each_sort_process_exit_recovers_and_reconciles_once")
            .args(["--ignored","--exact","--nocapture"]).env(CHILD,root.path()).env(INDEX,index.to_string()).status().unwrap();
        assert_eq!(status.code(), Some(86), "sort[{index}]");
        assert_recovered(root.path());
    }
}
