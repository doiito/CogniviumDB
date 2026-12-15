use super::*;
use cognivium_policy_floor::directory::DirectoryAnchorConfig;
fn await_marker(path: &Path) {
    let until = Instant::now() + Duration::from_secs(120);
    while !path.exists() {
        assert!(Instant::now() < until, "publication pause expired");
        std::thread::sleep(Duration::from_millis(2));
    }
}
#[test]
#[ignore = "observes actual source I/O with a paused writer, then exits independently"]
fn actual_source_io_holds_no_database_lock_and_interrupted_prefix_recovers_against_current_native_head()
 {
    const CHILD: &str = "COGNIVIUM_NATIVE_ANCHOR_LOCK_ROOT";
    if let Some(root) = std::env::var_os(CHILD) {
        let root = PathBuf::from(root);
        let db = Arc::new(
            Database::open(test_config::bounded_database_fixture(&root.join("db"))).unwrap(),
        );
        let controller = FaultController::default();
        let source = controlled(&db, &root, controller.clone());
        let marker = root.join("source-io-paused");
        controller
            .arm_pause(
                FaultPoint::BeforeRename,
                1,
                marker.clone(),
                b"source-io".to_vec(),
            )
            .unwrap();
        let writer = db.clone();
        std::thread::spawn(move || {
            let _ = writer.activate_object_security_anchor(
                &principal(),
                &authority(),
                source,
                &mut work(),
                30_000,
            );
        });
        await_marker(&marker);
        drop(
            db.state
                .try_write()
                .expect("source I/O holds native state lock"),
        );
        drop(
            db.commit_lock
                .try_lock()
                .expect("source I/O holds native commit lock"),
        );
        publish(&db, 3);
        std::process::exit(86);
    }
    let (root, db, source) = fixture();
    publish(&db, 2);
    drop(source);
    drop(db);
    let status=std::process::Command::new(std::env::current_exe().unwrap()).arg("engine::object_policy::activation::tests::faults::actual_source_io_holds_no_database_lock_and_interrupted_prefix_recovers_against_current_native_head").args(["--ignored","--exact","--nocapture"]).env(CHILD,root.path()).status().unwrap();
    assert_eq!(status.code(), Some(86));
    let db = Database::open(test_config::bounded_database_fixture(
        &root.path().join("db"),
    ))
    .unwrap();
    let source = db
        .open_object_security_anchor_source(
            &root.path().join("source"),
            &authority(),
            Duration::from_secs(30),
            &mut work(),
        )
        .unwrap();
    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    assert_eq!(
        source
            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
            .unwrap()
            .policy_generation,
        1
    );
    assert_eq!(
        db.current_object_policy(&principal(), 30_000)
            .unwrap()
            .generation(),
        3
    );
    db.activate_object_security_anchor(&principal(), &authority(), source, &mut work(), 30_000)
        .unwrap();
    db.verify().unwrap();
}
#[test]
#[ignore = "runs eight native activation publication exits"]
fn each_native_source_publication_exit_recovers_actual_progress_and_activates_the_same_native_head()
{
    const CHILD: &str = "COGNIVIUM_NATIVE_ANCHOR_EXIT_ROOT";
    const INDEX: &str = "COGNIVIUM_NATIVE_ANCHOR_EXIT_INDEX";
    if let Some(root) = std::env::var_os(CHILD) {
        let root = PathBuf::from(root);
        let db = Database::open(test_config::bounded_database_fixture(&root.join("db"))).unwrap();
        let controller = FaultController::default();
        let source = controlled(&db, &root, controller.clone());
        let index: usize = std::env::var(INDEX).unwrap().parse().unwrap();
        controller
            .arm(FaultPoint::PUBLICATION[index], 1, FaultAction::Exit)
            .unwrap();
        let _ = db.activate_object_security_anchor(
            &principal(),
            &authority(),
            source,
            &mut work(),
            30_000,
        );
        std::process::exit(92);
    }
    for index in 0..FaultPoint::PUBLICATION.len() {
        let (root, db, source) = fixture();
        publish(&db, 2);
        drop(source);
        drop(db);
        let status=std::process::Command::new(std::env::current_exe().unwrap()).arg("engine::object_policy::activation::tests::faults::each_native_source_publication_exit_recovers_actual_progress_and_activates_the_same_native_head").args(["--ignored","--exact","--nocapture"]).env(CHILD,root.path()).env(INDEX,index.to_string()).status().unwrap();
        assert_eq!(status.code(), Some(86), "head[{index}]");
        let db = Database::open(test_config::bounded_database_fixture(
            &root.path().join("db"),
        ))
        .unwrap();
        let source = db
            .open_object_security_anchor_source(
                &root.path().join("source"),
                &authority(),
                Duration::from_secs(30),
                &mut work(),
            )
            .unwrap();
        source.refresh_tenant("tenant-a", &mut work()).unwrap();
        let seen = source
            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
            .unwrap()
            .policy_generation;
        assert!(seen == 1 || seen == 2);
        let active = db
            .activate_object_security_anchor(
                &principal(),
                &authority(),
                source,
                &mut work(),
                30_000,
            )
            .unwrap();
        assert_eq!(active.policy_generation(), 2);
    }
}
use cognivium_policy_floor::directory::faults::{FaultAction, FaultController, FaultPoint};
fn controlled(
    db: &Database,
    root: &Path,
    controller: FaultController,
) -> Arc<DirectorySecurityAnchors> {
    let path = root.join("source");
    let config = DirectoryAnchorConfig::trusted_host(
        path.clone(),
        db.config.data_dir.clone(),
        "control-a".into(),
        Duration::from_secs(30),
        db.config.backup_capacity_emergency_reserve_bytes,
    )
    .with_fault_controller(controller);
    let governor = db
        .device_io_runtime
        .acquire_existing_directory(&path, &db.resource_governor.config().io)
        .unwrap();
    let source = Arc::new(
        DirectorySecurityAnchors::open(
            config,
            db.resource_governor.retained_memory().clone(),
            governor,
            &mut work(),
        )
        .unwrap(),
    );
    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    source
}
#[test]
fn long_publication_unwind_poisoning_releases_the_original_cursor_immediately() {
    let (root, db, _source) = fixture();
    publish(&db, 2);
    let controller = FaultController::default();
    let source = controlled(&db, root.path(), controller.clone());
    let mut job = db
        .prepare_object_security_history(
            &db.trusted_host_security_history_maintenance(),
            &principal(),
            &authority(),
            source.clone(),
            work(),
        )
        .unwrap();
    let chunk = job.next_chunk(&db).unwrap().unwrap();
    controller
        .arm(FaultPoint::Renamed, 1, FaultAction::Panic)
        .unwrap();
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || job.publish_chunk(&db, &source, chunk)
        ))
        .is_err()
    );
    assert!(controller.was_triggered());
    assert!(
        fs::read_dir(db.config.data_dir.join("projection-scratch"))
            .unwrap()
            .next()
            .is_none(),
        "unwind retained authenticated scratch after a consumed chunk"
    );
    assert!(job.next_chunk(&db).is_err());
}
#[test]
fn native_short_activation_all_actual_source_error_and_panic_boundaries_never_return_active() {
    for point in FaultPoint::PUBLICATION {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let (root, db, _) = fixture();
            publish(&db, 2);
            let controller = FaultController::default();
            let source = controlled(&db, root.path(), controller.clone());
            controller.arm(point, 1, action).unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                db.activate_object_security_anchor(
                    &principal(),
                    &authority(),
                    source.clone(),
                    &mut work(),
                    30_000,
                )
            }));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(result.is_err(), "{point:?}"),
                _ => unreachable!(),
            };
            assert!(controller.was_triggered());
            assert!(
                db.current_active_object_security(&principal(), source.clone(), 30_000)
                    .is_err()
            );
            source.refresh_tenant("tenant-a", &mut work()).unwrap();
            db.activate_object_security_anchor(
                &principal(),
                &authority(),
                source,
                &mut work(),
                30_000,
            )
            .unwrap();
        }
    }
}
