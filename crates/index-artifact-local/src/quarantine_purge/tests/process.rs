use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Command, Stdio};

use cognivium_testkit::process::{ChildGuard, ChildSignal, signal_and_wait, wait_for_pause_marker};

use super::*;

const CHILD: &str = "COGNIVIUM_TREE_PURGE_CHILD";
const ROOT: &str = "COGNIVIUM_TREE_PURGE_ROOT";
const MARKER: &str = "COGNIVIUM_TREE_PURGE_MARKER";
const POINT: &str = "COGNIVIUM_TREE_PURGE_POINT";
const CHILD_TEST: &str = "quarantine_purge::tests::process::tree_purge_process_child";

fn selected(index: usize) -> (Event, usize) {
    match index {
        0 => (Event::MemberRemoved, 65),
        1 => (Event::MarkerRemoved, 1),
        2 => (Event::RootRemoved, 1),
        _ => panic!("invalid process test point"),
    }
}

#[test]
#[ignore = "child harness invoked explicitly by the owned process parent"]
fn tree_purge_process_child() {
    let root = std::env::var_os(ROOT).expect("explicit child root");
    let store = LocalArtifactStore::open(Path::new(&root)).unwrap();
    let (point, occurrence) = selected(std::env::var(POINT).unwrap().parse().unwrap());
    if std::env::var(CHILD).unwrap() == "exit" {
        store
            .tree_cleanup_fault
            .arm(point, occurrence, FaultAction::Exit)
            .unwrap();
    } else {
        store
            .tree_cleanup_fault
            .arm_pause(
                point,
                occurrence,
                std::env::var_os(MARKER).unwrap().into(),
                b"paused".to_vec(),
            )
            .unwrap();
    }
    store.sweep_quarantine(1_000_000, 1).unwrap();
    panic!("child must stop at the selected real purge boundary");
}

#[test]
fn real_exit_term_and_kill_during_tree_purge_recover_only_remaining_work() {
    for index in 0..3 {
        for mode in ["exit", "term", "kill"] {
            let (root, store, tree) = fixture(130);
            drop(store);
            let marker = root.path().join("pause-marker");
            let mut child = ChildGuard(
                Command::new(std::env::current_exe().unwrap())
                    .args(["--ignored", "--exact", CHILD_TEST, "--nocapture"])
                    .env(CHILD, mode)
                    .env(ROOT, root.path())
                    .env(POINT, index.to_string())
                    .env(MARKER, &marker)
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
                    .unwrap(),
            );
            if mode == "exit" {
                assert_eq!(child.wait().unwrap().code(), Some(86));
            } else {
                wait_for_pause_marker(&mut child, &marker).unwrap();
                let signal = if mode == "term" {
                    ChildSignal::Terminate
                } else {
                    ChildSignal::Kill
                };
                let status = signal_and_wait(&mut child, signal).unwrap();
                assert_eq!(status.signal(), Some(if mode == "term" { 15 } else { 9 }));
            }
            drop(child);
            match index {
                0 => {
                    assert!(tree.join(MANIFEST_FILE).is_file());
                    assert_eq!(fs::read_dir(tree.join("nested/deep")).unwrap().count(), 65);
                }
                1 => {
                    assert!(tree.is_dir());
                    assert_eq!(fs::read_dir(&tree).unwrap().count(), 0);
                }
                2 => assert!(!tree.exists()),
                _ => unreachable!(),
            }
            let reopened = LocalArtifactStore::open(root.path()).unwrap();
            let report = reopened.sweep_quarantine(1_000_000, 1).unwrap();
            let expected = match index {
                0 => (1, 330),
                1 => (1, 0),
                2 => (0, 0),
                _ => unreachable!(),
            };
            assert_eq!((report.purged, report.purged_bytes), expected);
            assert!(!tree.exists());
            assert_eq!(
                fs::read(root.path().join("generations/sentinel")).unwrap(),
                b"keep"
            );
            assert_eq!(reopened.load_memory_snapshot().memory.used, 0);
        }
    }
}
