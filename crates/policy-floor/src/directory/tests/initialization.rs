use super::*;
use crate::directory::faults::{FaultAction, FaultController, FaultPoint};
fn empty() -> (tempfile::TempDir, SharedMemoryBudget, DeviceIoGovernor) {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join("db")).unwrap();
    fs::create_dir(root.path().join("source")).unwrap();
    fs::set_permissions(
        root.path().join("source"),
        fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    (
        root,
        SharedMemoryBudget::new(128 * 1024 * 1024),
        DeviceIoGovernor::new(Default::default()).unwrap(),
    )
}
fn recover(root: &Path, memory: SharedMemoryBudget, governor: DeviceIoGovernor) {
    let source =
        DirectorySecurityAnchors::initialize(config(root), memory, governor, &mut work()).unwrap();
    source
        .bootstrap_tenant("tenant-a", state(), &mut work())
        .unwrap();
    assert_eq!(
        floor(&source).security.unwrap().digest,
        state().security.digest
    );
    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    assert_eq!(floor(&source).catalog_generation, 1);
    let d = tenant_path(&source);
    assert!(d.join("READY").is_file());
    assert_eq!(
        fs::read(d.join("SEED")).unwrap(),
        fs::read(d.join("HEAD")).unwrap()
    );
}
#[test]
fn every_root_and_tenant_initialization_error_and_panic_recovers_only_the_original_seed() {
    for (root_phase, points) in [
        (true, FaultPoint::ROOT_INITIALIZATION.as_slice()),
        (false, FaultPoint::TENANT_INITIALIZATION.as_slice()),
    ] {
        for point in points {
            for action in [FaultAction::Error, FaultAction::Panic] {
                let (root, memory, governor) = empty();
                let controller = FaultController::default();
                let config = config(root.path()).with_fault_controller(controller.clone());
                if root_phase {
                    controller.arm(*point, 1, action).unwrap();
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        DirectorySecurityAnchors::initialize(
                            config,
                            memory.clone(),
                            governor.clone(),
                            &mut work(),
                        )
                    }));
                    match action {
                        FaultAction::Error => assert!(result.unwrap().is_err(), "{point:?}"),
                        FaultAction::Panic => assert!(result.is_err(), "{point:?}"),
                        _ => unreachable!(),
                    };
                } else {
                    let source = DirectorySecurityAnchors::initialize(
                        config,
                        memory.clone(),
                        governor.clone(),
                        &mut work(),
                    )
                    .unwrap();
                    controller.arm(*point, 1, action).unwrap();
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        source.bootstrap_tenant("tenant-a", state(), &mut work())
                    }));
                    match action {
                        FaultAction::Error => assert!(result.unwrap().is_err(), "{point:?}"),
                        FaultAction::Panic => assert!(result.is_err(), "{point:?}"),
                        _ => unreachable!(),
                    };
                    assert!(
                        source
                            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
                            .is_err()
                    );
                    drop(source);
                }
                assert!(controller.was_triggered(), "{point:?}");
                recover(root.path(), memory, governor);
            }
        }
    }
}
#[test]
#[ignore = "runs 35 independently observed root/tenant initialization exits"]
fn every_root_and_tenant_initialization_process_exit_resumes_without_resetting_history() {
    const CHILD: &str = "COGNIVIUM_ANCHOR_INIT_ROOT";
    const INDEX: &str = "COGNIVIUM_ANCHOR_INIT_INDEX";
    if let Some(root) = std::env::var_os(CHILD) {
        let index: usize = std::env::var(INDEX).unwrap().parse().unwrap();
        let root_phase = index < FaultPoint::ROOT_INITIALIZATION.len();
        let point = if root_phase {
            FaultPoint::ROOT_INITIALIZATION[index]
        } else {
            FaultPoint::TENANT_INITIALIZATION[index - FaultPoint::ROOT_INITIALIZATION.len()]
        };
        let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let controller = FaultController::default();
        let config = config(Path::new(&root)).with_fault_controller(controller.clone());
        if root_phase {
            controller.arm(point, 1, FaultAction::Exit).unwrap();
            let _ = DirectorySecurityAnchors::initialize(config, memory, governor, &mut work());
        } else {
            let source =
                DirectorySecurityAnchors::initialize(config, memory, governor, &mut work())
                    .unwrap();
            controller.arm(point, 1, FaultAction::Exit).unwrap();
            let _ = source.bootstrap_tenant("tenant-a", state(), &mut work());
        }
        std::process::exit(92);
    }
    for index in 0..FaultPoint::ROOT_INITIALIZATION.len() + FaultPoint::TENANT_INITIALIZATION.len()
    {
        let (root, memory, governor) = empty();
        let status=std::process::Command::new(std::env::current_exe().unwrap()).arg("directory::cache::tests::initialization::every_root_and_tenant_initialization_process_exit_resumes_without_resetting_history").args(["--ignored","--exact","--nocapture"]).env(CHILD,root.path()).env(INDEX,index.to_string()).status().unwrap();
        assert_eq!(status.code(), Some(86), "boundary{index}");
        recover(root.path(), memory, governor);
    }
}
