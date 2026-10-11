//! Real native API child processes, not a loss-of-volatile-handle simulation.
use super::*;
use cognivium_testkit::fault::{FaultAction, FaultController};
use cognivium_testkit::process::{ChildGuard, ChildSignal, signal_and_wait, wait_for_pause_marker};
use cognivium_wal::FaultPoint;
use std::{
    os::unix::process::ExitStatusExt,
    process::{Command, Stdio},
};

const ROOT: &str = "COGNIVIUM_READY_CHILD_ROOT";
const POINT: &str = "COGNIVIUM_READY_CHILD_POINT";
const MODE: &str = "COGNIVIUM_READY_CHILD_MODE";
const MARKER: &str = "COGNIVIUM_READY_CHILD_MARKER";
const CHILD: &str = "engine::retention_control::build::tests::process::ready_process_child";
const SYNC: &str = "COGNIVIUM_READY_CHILD_SYNC_PARTICIPANTS";

#[test]
#[ignore = "child entry, executed explicitly by the process matrix"]
fn ready_process_child() {
    let root = std::env::var_os(ROOT).expect("owned child root required");
    let participants = std::env::var(SYNC)
        .ok()
        .map(|value| value.parse::<usize>().unwrap());
    let db = Database::open(sync_config(std::path::Path::new(&root), participants)).unwrap();
    let index: usize = std::env::var(POINT).unwrap().parse().unwrap();
    let exit = std::env::var(MODE).unwrap() == "exit";
    let marker: std::path::PathBuf = std::env::var_os(MARKER).unwrap().into();
    if index == FaultPoint::APPEND.len() {
        let manage = scope();
        let mut session = pending(&db, &manage, "process-ready");
        session.prepare().unwrap();
        session.publish().unwrap();
        let hook: FaultController<u8> = FaultController::default();
        if exit {
            hook.arm(1, 1, FaultAction::Exit).unwrap();
        } else {
            hook.arm_pause(1, 1, marker, b"final-open-complete".to_vec())
                .unwrap();
        }
        hook.hit(1).unwrap();
        panic!("final-open interruption must terminate child");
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
            b"ready-wal-paused".to_vec(),
        )
        .unwrap();
    }
    let result = build(&db, "process-ready");
    panic!("WAL interruption must terminate child: {result:?}");
}

#[test]
fn native_ready_all_append_and_final_open_exit_term_kill_recover_exact_generation_and_key() {
    let _intensive_io =
        crate::engine::retention_control::tests::intensive_io_permit("build.native_ready_process");
    ready_process_matrix(None);
}

#[test]
fn batched_ready_all_append_and_final_open_exit_term_kill_recover_exact_generation_and_key() {
    let _intensive_io =
        crate::engine::retention_control::tests::intensive_io_permit("build.batched_ready_process");
    ready_process_matrix(Some(4));
}

fn ready_process_matrix(participants: Option<usize>) {
    for index in 0..=FaultPoint::APPEND.len() {
        for mode in ["exit", "term", "kill"] {
            let (root, db) = fixture_with_sync(true, participants);
            let building = record(&db);
            drop(db);
            let markers = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let marker = markers.path().join("paused");
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .args([CHILD, "--ignored", "--exact", "--nocapture"])
                .env(ROOT, root.path())
                .env(POINT, index.to_string())
                .env(MODE, mode)
                .env(MARKER, &marker)
                .stdout(Stdio::null())
                .stderr(Stdio::inherit());
            command.env_remove(SYNC);
            if let Some(participants) = participants {
                command.env(SYNC, participants.to_string());
            }
            let mut child = ChildGuard(command.spawn().unwrap());
            let pid = child.0.id();
            assert_ne!(pid, std::process::id());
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
            let db = Database::open(sync_config(root.path(), participants)).unwrap();
            let head = db.metrics().unwrap().commit_seq;
            assert!([2, 3].contains(&head));
            if index == FaultPoint::APPEND.len() {
                assert_eq!(head, 2);
            }
            if head == 2 {
                assert_eq!(record(&db), building);
            }
            let receipt = build(&db, "process-ready").unwrap();
            assert_eq!(receipt.view().generation, 1);
            assert_eq!(receipt.view().commit_seq, 3);
            assert_eq!(receipt.view().idempotent_replay, head == 3);
            if head == 2 {
                assert!(receipt.progress().recovered_publication_bytes > 0);
            }
            let ready = record(&db);
            assert_eq!(ready.target_seq, CommitSeq(1));
            assert!(open_base(&db, &ready).verification.full_artifact);
            db.verify().unwrap();
            println!(
                "READY_PROCESS index={index} mode={mode} child_pid={pid} status={status} recovered_head={head} final_head=3"
            );
        }
    }
}
