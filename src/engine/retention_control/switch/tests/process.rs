//! Actual independent processes interrupted at observed production boundaries.
use super::*;
use cognivium_testkit::fault::{FaultAction, FaultController};
use cognivium_testkit::process::{ChildGuard, ChildSignal, signal_and_wait, wait_for_pause_marker};
use cognivium_wal::FaultPoint;
use std::{
    os::unix::process::ExitStatusExt,
    process::{Command, Stdio},
};

const ROOT: &str = "COGNIVIUM_SWITCH_CHILD_ROOT";
const POINT: &str = "COGNIVIUM_SWITCH_CHILD_POINT";
const MODE: &str = "COGNIVIUM_SWITCH_CHILD_MODE";
const ROLLBACK: &str = "COGNIVIUM_SWITCH_CHILD_ROLLBACK";
const MARKER: &str = "COGNIVIUM_SWITCH_CHILD_MARKER";
const PREPARED: &str = "COGNIVIUM_SWITCH_CHILD_PREPARED";
const CHILD: &str = "engine::retention_control::switch::tests::process::switch_process_child";

fn invoke(db: &Database, rollback: bool) -> RetentionWriteReceipt {
    if rollback {
        db.rollback_retention_generation(
            "system",
            "process-switch",
            &request(1, Some(2)),
            &scope(),
            Deadline::unbounded(),
        )
        .unwrap()
    } else {
        activate(db, "process-switch", 1, None)
    }
}

#[test]
#[ignore = "child entry, executed explicitly by the real process matrix"]
fn switch_process_child() {
    let root = std::env::var_os(ROOT).expect("owned child root required");
    let db = Database::open(test_config::bounded_database_fixture(std::path::Path::new(
        &root,
    )))
    .unwrap();
    let index: usize = std::env::var(POINT).unwrap().parse().unwrap();
    let rollback = std::env::var(ROLLBACK).unwrap() == "true";
    let exit = std::env::var(MODE).unwrap() == "exit";
    let marker: std::path::PathBuf = std::env::var_os(MARKER).unwrap().into();
    if std::env::var(PREPARED).as_deref() == Ok("true") {
        let manage = scope();
        let caught = db
            .catch_up_retention_generation(
                "system",
                &crate::RetentionCatchUpRequest {
                    generation: 1,
                    limits: Default::default(),
                },
                &manage,
                Deadline::unbounded(),
            )
            .unwrap();
        if index == FaultPoint::APPEND.len() {
            let hook: FaultController<u8> = FaultController::default();
            if exit {
                hook.arm(1, 1, FaultAction::Exit).unwrap();
            } else {
                hook.arm_pause(1, 1, marker, b"verified-catch-up-candidate".to_vec())
                    .unwrap();
            }
            hook.hit(1).unwrap();
            panic!("prepared interruption must terminate child");
        }
        let hook = db.wal_faults().unwrap();
        if exit {
            hook.arm(FaultPoint::APPEND[index], 1, FaultAction::Exit)
                .unwrap();
        } else {
            hook.arm_pause(
                FaultPoint::APPEND[index],
                1,
                marker,
                b"prepared-wal-paused".to_vec(),
            )
            .unwrap();
        }
        let result = if rollback {
            caught.rollback("process-switch", 2, &manage)
        } else {
            caught.activate("process-switch", None, &manage)
        };
        panic!("prepared WAL interruption must terminate child: {result:?}");
    }
    if index == FaultPoint::APPEND.len() {
        let manage = scope();
        let req = request(1, rollback.then_some(2));
        let mut session = match db
            .begin_retention_switch(
                "system",
                "process-switch",
                req,
                &manage,
                Deadline::unbounded(),
                rollback,
            )
            .unwrap()
        {
            SwitchStart::Pending(session) => session,
            SwitchStart::Replay(_) => panic!("unexpected child replay"),
        };
        session.prepare().unwrap();
        let hook: FaultController<u8> = FaultController::default();
        if exit {
            hook.arm(1, 1, FaultAction::Exit).unwrap();
        } else {
            hook.arm_pause(1, 1, marker, b"verified-switch-candidate".to_vec())
                .unwrap();
        }
        hook.hit(1).unwrap();
        panic!("candidate interruption must terminate child");
    }
    let hook = db.wal_faults().unwrap();
    if exit {
        hook.arm(FaultPoint::APPEND[index], 1, FaultAction::Exit)
            .unwrap();
    } else {
        hook.arm_pause(
            FaultPoint::APPEND[index],
            1,
            marker,
            b"switch-wal-paused".to_vec(),
        )
        .unwrap();
    }
    let result = invoke(&db, rollback);
    panic!("WAL interruption must terminate child: {result:?}");
}

#[test]
fn native_activate_and_rollback_all_append_and_candidate_exit_term_kill_recover_exactly_once() {
    let _intensive_io =
        crate::engine::retention_control::tests::intensive_io_permit("switch.native_process");
    run_matrix(false);
}

pub(in crate::engine::retention_control) fn run_matrix(prepared: bool) {
    for rollback in [false, true] {
        for index in 0..=FaultPoint::APPEND.len() {
            for mode in ["exit", "term", "kill"] {
                // The matrix repeatedly rebuilds a ready fixture while
                // exercising process exits. Its setup gets a larger finite
                // deadline so incidental device stalls do not masquerade as
                // WAL recovery failures.
                let (root, db) = fixture_with_build_deadline(120_000);
                if rollback {
                    activate(&db, "first", 1, None);
                    ready_with_build_deadline(&db, 2, 120_000);
                    activate(&db, "second", 2, Some(1));
                }
                let previous_head = db.metrics().unwrap().commit_seq;
                let previous_generation = db.retention_runtime.snapshot().unwrap().generation;
                drop(db);
                let markers = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
                let marker = markers.path().join("paused");
                let mut command = Command::new(std::env::current_exe().unwrap());
                command
                    .args([CHILD, "--ignored", "--exact", "--nocapture"])
                    .env(ROOT, root.path())
                    .env(POINT, index.to_string())
                    .env(MODE, mode)
                    .env(ROLLBACK, rollback.to_string())
                    .env(MARKER, &marker)
                    .env(PREPARED, prepared.to_string())
                    .stdout(Stdio::null())
                    .stderr(Stdio::inherit());
                let mut child = ChildGuard(command.spawn().unwrap());
                assert_ne!(child.0.id(), std::process::id());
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
                let recovered_head = db.metrics().unwrap().commit_seq;
                assert!([previous_head, previous_head + 1].contains(&recovered_head));
                if index == FaultPoint::APPEND.len() {
                    assert_eq!(recovered_head, previous_head);
                    assert_eq!(
                        db.retention_runtime.snapshot().unwrap().generation,
                        previous_generation
                    );
                }
                let receipt = invoke(&db, rollback);
                assert_eq!(receipt.view().commit_seq, previous_head + 1);
                assert_eq!(
                    receipt.view().idempotent_replay,
                    recovered_head == previous_head + 1
                );
                assert_eq!(db.retention_runtime.snapshot().unwrap().generation, Some(1));
                assert!(db.is_ready());
                assert_eq!(due(&db), ["original"]);
                assert!(invoke(&db, rollback).view().idempotent_replay);
                assert_eq!(db.metrics().unwrap().commit_seq, previous_head + 1);
                db.verify().unwrap();
                println!(
                    "SWITCH_PROCESS prepared={prepared} rollback={rollback} index={index} mode={mode} recovered_head={recovered_head} final_head={}",
                    previous_head + 1
                );
            }
        }
    }
}
