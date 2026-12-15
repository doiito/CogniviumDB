//! Public entrypoints in real independent processes at every WAL append cut.
use super::*;
use cognivium_testkit::{
    fault::FaultAction,
    process::{ChildGuard, ChildSignal, signal_and_wait, wait_for_pause_marker},
};
use cognivium_wal::FaultPoint;
use std::{
    os::unix::process::ExitStatusExt,
    process::{Command, Stdio},
};

const CHILD: &str = "engine::retention_control::terminal::tests::process::terminal_process_child";
#[test]
#[ignore = "owned public terminal child; explicit process matrix only"]
fn terminal_process_child() {
    let root = std::path::PathBuf::from(std::env::var_os("COGNIVIUM_TERMINAL_CHILD_ROOT").unwrap());
    assert!(root.is_absolute());
    let db = Database::open(test_config::bounded_database_fixture(&root)).unwrap();
    let point: usize = std::env::var("COGNIVIUM_TERMINAL_CHILD_POINT")
        .unwrap()
        .parse()
        .unwrap();
    let discard = std::env::var("COGNIVIUM_TERMINAL_CHILD_DISCARD").unwrap() == "true";
    let mode = std::env::var("COGNIVIUM_TERMINAL_CHILD_MODE").unwrap();
    let hook = db.wal_faults().unwrap();
    if mode == "exit" {
        hook.arm(FaultPoint::APPEND[point], 1, FaultAction::Exit)
            .unwrap();
    } else {
        hook.arm_pause(
            FaultPoint::APPEND[point],
            1,
            std::env::var_os("COGNIVIUM_TERMINAL_CHILD_MARKER")
                .unwrap()
                .into(),
            b"public-terminal-wal".to_vec(),
        )
        .unwrap();
    }
    let _ = apply(&db, discard, "terminal-process");
    panic!("child must terminate at actual public WAL boundary");
}

#[test]
fn both_public_terminal_exit_term_kill_matrices_recover_exact_original_sets() {
    let _intensive_io =
        crate::engine::retention_control::tests::intensive_io_permit("terminal.public_process");
    for discard in [false, true] {
        for index in 0..FaultPoint::APPEND.len() {
            for mode in ["exit", "term", "kill"] {
                let (root, db) = fixture(discard);
                let reclaim = reclaim_request(&db);
                let failed = discard_request(&db);
                let before = db.metrics().unwrap().commit_seq;
                drop(db);
                let markers = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
                let marker = markers.path().join("paused");
                let mut command = Command::new(std::env::current_exe().unwrap());
                command
                    .args([CHILD, "--exact", "--ignored", "--nocapture"])
                    .env("COGNIVIUM_TERMINAL_CHILD_ROOT", root.path())
                    .env("COGNIVIUM_TERMINAL_CHILD_POINT", index.to_string())
                    .env("COGNIVIUM_TERMINAL_CHILD_DISCARD", discard.to_string())
                    .env("COGNIVIUM_TERMINAL_CHILD_MODE", mode)
                    .env("COGNIVIUM_TERMINAL_CHILD_MARKER", &marker)
                    .stdout(Stdio::null())
                    .stderr(Stdio::inherit());
                let mut child = ChildGuard(command.spawn().unwrap());
                let status = if mode == "exit" {
                    child.wait().unwrap()
                } else {
                    wait_for_pause_marker(&mut child, &marker).unwrap();
                    signal_and_wait(
                        &mut child,
                        if mode == "term" {
                            ChildSignal::Terminate
                        } else {
                            ChildSignal::Kill
                        },
                    )
                    .unwrap()
                };
                match mode {
                    "exit" => assert_eq!(status.code(), Some(86)),
                    "term" => assert_eq!(status.signal(), Some(15)),
                    _ => assert_eq!(status.signal(), Some(9)),
                }
                let db =
                    Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
                let recovered = db.metrics().unwrap().commit_seq;
                assert!([before, before + 1].contains(&recovered));
                let receipt = if discard {
                    db.discard_failed_retention_generations(
                        "system",
                        "terminal-process",
                        &failed,
                        &physical::manage(),
                        Deadline::unbounded(),
                    )
                } else {
                    db.reclaim_retention_generations(
                        "system",
                        "terminal-process",
                        &reclaim,
                        &physical::manage(),
                        Deadline::unbounded(),
                    )
                }
                .unwrap();
                assert_eq!(receipt.view().commit_seq, before + 1);
                assert_eq!(receipt.view().idempotent_replay, recovered == before + 1);
                assert_eq!(
                    receipt.view().generations,
                    if discard { vec![1, 2] } else { vec![1] }
                );
                assert_eq!(db.metrics().unwrap().commit_seq, before + 1);
                println!(
                    "TERMINAL_PROCESS discard={discard} index={index} mode={mode} recovered={recovered} final={}",
                    before + 1
                );
            }
        }
    }
}
