use super::*;
use cognivium_testkit::process::{ChildGuard, ChildSignal, signal_and_wait, wait_for_pause_marker};
use std::{os::unix::process::ExitStatusExt, process::Command};

const CHILD: &str = "reclamation_recovery::tests::process::namespace_recovery_child_harness";
const ROOT: &str = "COGNIVIUM_NAMESPACE_RECOVERY_CHILD_ROOT";
const CONTROL: &str = "COGNIVIUM_NAMESPACE_RECOVERY_CHILD_CONTROL";
const ACTION: &str = "COGNIVIUM_NAMESPACE_RECOVERY_CHILD_ACTION";

#[test]
#[ignore = "explicit owned namespace child: requires canonical roots and action"]
fn namespace_recovery_child_harness() {
    let root = std::path::PathBuf::from(std::env::var_os(ROOT).unwrap());
    let control = std::path::PathBuf::from(std::env::var_os(CONTROL).unwrap());
    assert_eq!(root, fs::canonicalize(&root).unwrap());
    assert_eq!(control, fs::canonicalize(&control).unwrap());
    assert_ne!(root, control);
    let action = std::env::var(ACTION).unwrap();
    assert!(matches!(action.as_str(), "exit" | "term" | "kill"));
    let store = LocalArtifactStore::open(root).unwrap();
    let faults = store.reclamation_faults();
    if action == "exit" {
        faults
            .arm(
                crate::ReclamationFaultPoint::GenerationsSynced,
                1,
                FaultAction::Exit,
            )
            .unwrap();
    } else {
        faults
            .arm_pause(
                crate::ReclamationFaultPoint::GenerationsSynced,
                1,
                control.join("ready"),
                b"namespace-held".to_vec(),
            )
            .unwrap();
    }
    let mut budget = ResourceBudget::new(1, 0, Deadline::after(Duration::from_secs(10)));
    let _ = store.begin_reclamation_recovery(&mut budget);
    panic!("child must exit/pause at the actual first parent sync boundary");
}

#[test]
fn namespace_owner_exit_term_kill_release_kernel_protection_and_preserve_content() {
    let mut scenes = 0;
    for action in ["exit", "term", "kill"] {
        let fixture = Fixture::new();
        let control = tempfile::tempdir().unwrap();
        let mut child = ChildGuard::start(
            Command::new(std::env::current_exe().unwrap())
                .args(["--ignored", "--exact", CHILD, "--nocapture"])
                .env(ROOT, fixture.root.path())
                .env(CONTROL, control.path())
                .env(ACTION, action),
        )
        .unwrap();
        if action != "exit" {
            wait_for_pause_marker(&mut child, &control.path().join("ready")).unwrap();
            assert_eq!(
                fs::read(control.path().join("ready")).unwrap(),
                b"namespace-held"
            );
            assert!(child.0.try_wait().unwrap().is_none());
            assert_eq!(
                fixture
                    .store
                    .begin_reclamation_recovery(&mut fixture.budget(1))
                    .unwrap_err()
                    .code,
                "ARTIFACT_NAMESPACE_BUSY"
            );
            let mut budget = fixture.budget(1);
            let claim = fixture
                .store
                .claim_reclamation(
                    &artifact_key(1),
                    &fixture.manifest.manifest_digest,
                    &mut budget,
                )
                .unwrap();
            assert_eq!(
                claim.quarantine("busy").unwrap_err().code,
                "ARTIFACT_NAMESPACE_BUSY"
            );
            fixture.quiet();
        }
        let status = match action {
            "exit" => child.wait().unwrap(),
            "term" => signal_and_wait(&mut child, ChildSignal::Terminate).unwrap(),
            "kill" => signal_and_wait(&mut child, ChildSignal::Kill).unwrap(),
            _ => unreachable!(),
        };
        match action {
            "exit" => assert_eq!(status.code(), Some(86)),
            "term" => assert_eq!(status.signal(), Some(15)),
            "kill" => assert_eq!(status.signal(), Some(9)),
            _ => unreachable!(),
        }
        let verified = fixture
            .store
            .open(&artifact_key(1), &fixture.manifest.manifest_digest)
            .unwrap();
        assert_eq!(verified.files, files());
        drop(verified);
        let mut budget = fixture.budget(1);
        let mut session = fixture
            .store
            .begin_reclamation_recovery(&mut budget)
            .unwrap();
        assert!(matches!(
            session
                .reconcile(
                    &artifact_key(1),
                    &fixture.manifest.manifest_digest,
                    "durable reclaimed"
                )
                .unwrap(),
            ArtifactReclamationOutcome::Quarantined(_)
        ));
        drop(session);
        for (name, bytes) in files() {
            assert_eq!(fixture.moved_files()[&name], bytes);
        }
        fixture.quiet();
        scenes += 1;
    }
    assert_eq!(scenes, 3);
}
