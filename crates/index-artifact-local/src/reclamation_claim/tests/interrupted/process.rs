//! Actual process death at every physical recovery transition.
use super::*;
use cognivium_testkit::process::{ChildGuard, ChildSignal, signal_and_wait, wait_for_pause_marker};
use std::{os::unix::process::ExitStatusExt, path::PathBuf, process::Command};

const CHILD: &str = "reclamation_claim::tests::interrupted::process::interrupted_claim_child";

#[test]
#[ignore = "owned process fixture requires explicit canonical root and fault inputs"]
fn interrupted_claim_child() {
    let root = PathBuf::from(std::env::var_os("COGNIVIUM_INTERRUPTED_ROOT").unwrap());
    let control = PathBuf::from(std::env::var_os("COGNIVIUM_INTERRUPTED_CONTROL").unwrap());
    assert!(root.is_absolute() && control.is_absolute());
    assert_eq!(fs::canonicalize(&root).unwrap(), root);
    assert_eq!(fs::canonicalize(&control).unwrap(), control);
    assert_ne!(root, control);
    let point: Point =
        serde_json::from_str(&std::env::var("COGNIVIUM_INTERRUPTED_POINT").unwrap()).unwrap();
    let mode = std::env::var("COGNIVIUM_INTERRUPTED_MODE").unwrap();
    let store = LocalArtifactStore::open(&root).unwrap();
    let faults = store.reclamation_faults();
    if mode == "exit" {
        faults.arm(point, 1, FaultAction::Exit).unwrap();
    } else {
        assert_eq!(mode, "pause");
        faults
            .arm_pause(
                point,
                1,
                control.join("ready"),
                serde_json::to_vec(&point).unwrap(),
            )
            .unwrap();
    }
    let mut budget = ResourceBudget::new(1, 4 * 1024 * 1024 + 1, deadline());
    let _ = store
        .claim_interrupted_publication(&seed(1), &mut budget)
        .unwrap()
        .quarantine("interrupted before Ready");
    panic!("must stop at the real fault boundary");
}

fn matrix(action: &str) {
    let mut scenes = 0;
    for point in POINTS {
        let fixture = Fixture::new();
        let control = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let preserved = fixture.store.publish(seed(2), files()).unwrap();
        let original = inventory(fixture.root.path()).0;
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--ignored", "--exact", CHILD, "--nocapture"])
            .env(
                "COGNIVIUM_INTERRUPTED_ROOT",
                fs::canonicalize(fixture.root.path()).unwrap(),
            )
            .env(
                "COGNIVIUM_INTERRUPTED_CONTROL",
                fs::canonicalize(control.path()).unwrap(),
            )
            .env(
                "COGNIVIUM_INTERRUPTED_POINT",
                serde_json::to_string(&point).unwrap(),
            )
            .env(
                "COGNIVIUM_INTERRUPTED_MODE",
                if action == "exit" { "exit" } else { "pause" },
            );
        let mut child = ChildGuard::start(&mut command).unwrap();
        let status = if action == "exit" {
            child.wait().unwrap()
        } else {
            wait_for_pause_marker(&mut child, &control.path().join("ready")).unwrap();
            assert!(child.0.try_wait().unwrap().is_none());
            assert_eq!(
                fs::read(control.path().join("ready")).unwrap(),
                serde_json::to_vec(&point).unwrap()
            );
            signal_and_wait(
                &mut child,
                if action == "term" {
                    ChildSignal::Terminate
                } else {
                    ChildSignal::Kill
                },
            )
            .unwrap()
        };
        match action {
            "exit" => assert_eq!(status.code(), Some(86)),
            "term" => assert_eq!(status.signal(), Some(15)),
            "kill" => assert_eq!(status.signal(), Some(9)),
            _ => unreachable!(),
        }
        let (content, moved) = inventory(fixture.root.path());
        assert_eq!(content, original);
        assert_eq!(
            moved,
            if matches!(point, Point::ClaimBound | Point::BeforeRename) {
                BTreeSet::new()
            } else {
                BTreeSet::from([1])
            }
        );
        if moved.is_empty() {
            drop(claim(&fixture, &mut fixture.budget()).unwrap());
        }
        let reopened = LocalArtifactStore::open(fixture.root.path()).unwrap();
        assert_eq!(inventory(fixture.root.path()).0, original);
        drop(
            reopened
                .open_range(&artifact_key(2), &preserved.manifest_digest)
                .unwrap(),
        );
        fixture.quiet();
        scenes += 1;
    }
    assert_eq!(scenes, 7);
}

#[test]
fn actual_exit_preserves_exact_content_and_releases_recovery_claim() {
    matrix("exit");
}
#[test]
fn actual_sigterm_preserves_exact_content_and_releases_recovery_claim() {
    matrix("term");
}
#[test]
fn actual_sigkill_preserves_exact_content_and_releases_recovery_claim() {
    matrix("kill");
}
