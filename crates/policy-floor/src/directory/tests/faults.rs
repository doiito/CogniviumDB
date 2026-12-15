use super::*;
use crate::directory::faults::{FaultAction, FaultController, FaultPoint};
#[test]
fn every_head_publication_error_and_unwind_preserves_a_durable_old_or_exact_target_head() {
    for point in FaultPoint::PUBLICATION {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let (root, mut source, memory) = setup();
            source
                .bootstrap_tenant("tenant-a", state(), &mut work())
                .unwrap();
            let controller = FaultController::default();
            source.hooks.controller = controller.clone();
            controller.arm(point, 1, action).unwrap();
            let (next, p) = proof(&memory, state(), 4);
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                source.compare_and_publish("tenant-a", next, &p, &mut work())
            }));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(result.is_err(), "{point:?}"),
                _ => unreachable!(),
            };
            assert!(controller.was_triggered(), "{point:?}");
            assert!(
                source
                    .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
                    .is_err()
            );
            drop(source);
            let reopened = DirectorySecurityAnchors::open(
                config(root.path()),
                memory,
                DeviceIoGovernor::new(Default::default()).unwrap(),
                &mut work(),
            )
            .unwrap();
            reopened.refresh_tenant("tenant-a", &mut work()).unwrap();
            let actual = floor(&reopened).security.unwrap().digest;
            assert!(actual == state().security.digest || actual == next.security.digest);
            assert!(
                reopened
                    .compare_and_publish("tenant-a", next, &p, &mut work())
                    .is_ok()
            );
        }
    }
}
#[test]
#[ignore = "runs eight independently observed publication process exits"]
fn every_head_publication_process_exit_reopens_and_confirms_actual_durable_progress() {
    const CHILD: &str = "COGNIVIUM_ANCHOR_SOURCE_EXIT_ROOT";
    const INDEX: &str = "COGNIVIUM_ANCHOR_SOURCE_EXIT_INDEX";
    if let Some(root) = std::env::var_os(CHILD) {
        let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
        let mut source = DirectorySecurityAnchors::open(
            config(Path::new(&root)),
            memory.clone(),
            DeviceIoGovernor::new(Default::default()).unwrap(),
            &mut work(),
        )
        .unwrap();
        source.refresh_tenant("tenant-a", &mut work()).unwrap();
        let controller = FaultController::default();
        source.hooks.controller = controller.clone();
        let index: usize = std::env::var(INDEX).unwrap().parse().unwrap();
        controller
            .arm(FaultPoint::PUBLICATION[index], 1, FaultAction::Exit)
            .unwrap();
        let (next, p) = proof(&memory, state(), 4);
        let _ = source.compare_and_publish("tenant-a", next, &p, &mut work());
        std::process::exit(92);
    }
    for index in 0..FaultPoint::PUBLICATION.len() {
        let (root, source, memory) = setup();
        source
            .bootstrap_tenant("tenant-a", state(), &mut work())
            .unwrap();
        drop(source);
        let status=std::process::Command::new(std::env::current_exe().unwrap()).arg("directory::cache::tests::fault_matrix::every_head_publication_process_exit_reopens_and_confirms_actual_durable_progress").args(["--ignored","--exact","--nocapture"]).env(CHILD,root.path()).env(INDEX,index.to_string()).status().unwrap();
        assert_eq!(status.code(), Some(86), "point{index}");
        let source = DirectorySecurityAnchors::open(
            config(root.path()),
            memory.clone(),
            DeviceIoGovernor::new(Default::default()).unwrap(),
            &mut work(),
        )
        .unwrap();
        source.refresh_tenant("tenant-a", &mut work()).unwrap();
        let (next, p) = proof(&memory, state(), 4);
        let actual = floor(&source).security.unwrap().digest;
        assert!(actual == state().security.digest || actual == next.security.digest);
        source
            .compare_and_publish("tenant-a", next, &p, &mut work())
            .unwrap();
    }
}
