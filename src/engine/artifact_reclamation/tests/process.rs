//! Actual child ownership and signal status; no simulated RAII-drop substitute.
use super::{fault_fixture::*, *};
use cognivium_index_artifact_local::ArtifactLoadMemory;
use cognivium_testkit::{
    fault::FaultAction,
    process::{ChildGuard, ChildSignal, signal_and_wait, wait_for_pause_marker},
};
use std::{io::Write, os::unix::process::ExitStatusExt, process::Command, time::Instant};

const ROOT_ENV: &str = "COGNIVIUM_RECLAMATION_CHILD_ROOT";
const CONTROL_ENV: &str = "COGNIVIUM_RECLAMATION_CHILD_CONTROL";
const MODE_ENV: &str = "COGNIVIUM_RECLAMATION_CHILD_MODE";
const POINT_ENV: &str = "COGNIVIUM_RECLAMATION_CHILD_POINT";
const OCCURRENCE_ENV: &str = "COGNIVIUM_RECLAMATION_CHILD_OCCURRENCE";
const DIGEST_ENV: &str = "COGNIVIUM_RECLAMATION_CHILD_DIGEST";
const CHILD_TEST: &str = "engine::artifact_reclamation::tests::process::reclamation_child_harness";

fn explicit_root(name: &str) -> PathBuf {
    let path = PathBuf::from(std::env::var_os(name).expect("explicit child root required"));
    assert!(path.is_absolute());
    assert_eq!(path, fs::canonicalize(&path).unwrap());
    path
}

fn marker_payload(point: Point, occurrence: usize) -> Vec<u8> {
    serde_json::to_vec(&(point, occurrence)).unwrap()
}

#[test]
#[ignore = "owned child harness: only explicit --ignored --exact and canonical env inputs"]
fn reclamation_child_harness() {
    let root = explicit_root(ROOT_ENV);
    let control = explicit_root(CONTROL_ENV);
    assert_ne!(root, control);
    let mode = std::env::var(MODE_ENV).expect("explicit child mode required");
    let marker = control.join("ready");
    match mode.as_str() {
        "writer-exit" | "writer-pause" => {
            let point: Point = serde_json::from_str(&std::env::var(POINT_ENV).unwrap()).unwrap();
            let occurrence: usize = std::env::var(OCCURRENCE_ENV).unwrap().parse().unwrap();
            assert!((1..=2).contains(&occurrence));
            let db = Database::open(test_config::bounded_database_fixture(&root)).unwrap();
            assert_failed_terminal(&db, false);
            let faults = db.artifact_store.reclamation_faults();
            if mode == "writer-exit" {
                faults.arm(point, occurrence, FaultAction::Exit).unwrap();
            } else {
                faults
                    .arm_pause(point, occurrence, marker, marker_payload(point, occurrence))
                    .unwrap();
            }
            let _ = write_with_report(&db);
            panic!("writer must stop at the actual armed boundary");
        }
        "reader-release" | "reader-exit" | "reader-pause" => {
            let expected: Digest =
                serde_json::from_str(&std::env::var(DIGEST_ENV).unwrap()).unwrap();
            let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
            let store = LocalArtifactStore::open_existing_read_only_with_resources(
                root.join("index-artifacts"),
                DeviceIoGovernor::new(Default::default()).unwrap(),
                ArtifactLoadMemory::new(parent.clone()),
            )
            .unwrap();
            let range = store.open_range(&failed_key(2), &expected).unwrap();
            let source = range.files["fixture.bin"].source.clone();
            drop(range);
            drop(store);
            let mut actual = [0; b"generation-2".len()];
            source.read_exact_at(0, &mut actual).unwrap();
            assert_eq!(&actual, b"generation-2");
            assert!(parent.usage().used > 0);
            // Publish a durable atomic handshake outside the database tree.
            let mut pending = tempfile::NamedTempFile::new_in(&control).unwrap();
            pending.write_all(b"escaped-source-held").unwrap();
            pending.as_file().sync_all().unwrap();
            pending.persist_noclobber(&marker).unwrap();
            fs::File::open(&control).unwrap().sync_all().unwrap();
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                if control.join("release").try_exists().unwrap() {
                    source.read_exact_at(0, &mut actual).unwrap();
                    assert_eq!(&actual, b"generation-2");
                    if mode == "reader-release" {
                        drop(source);
                        assert_eq!(parent.usage().used, 0);
                        return;
                    }
                    assert_eq!(mode, "reader-exit");
                    std::process::exit(86);
                }
                assert!(
                    Instant::now() < deadline,
                    "child control deadline exhausted"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        _ => panic!("invalid child mode"),
    }
}

fn child_command(root: &Path, control: &Path, mode: &str) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--ignored", "--exact", CHILD_TEST, "--nocapture"])
        .env(ROOT_ENV, root)
        .env(CONTROL_ENV, control)
        .env(MODE_ENV, mode);
    command
}

fn writer_matrix(action: &str) {
    let mut scenes = 0;
    for point in POINTS {
        for occurrence in 1..=2 {
            let directory = tempfile::tempdir().unwrap();
            let control = tempfile::tempdir().unwrap();
            let config = test_config::bounded_database_fixture(directory.path());
            let db = bound_failed_db(directory.path());
            let before = snapshot(&db);
            let original = inventory(directory.path(), failed_key(1).index_id.as_str()).0;
            let bindings = [digest(&db, 1), digest(&db, 2), digest(&db, 3)];
            drop(db);
            let mode = if action == "exit" {
                "writer-exit"
            } else {
                "writer-pause"
            };
            let mut command = child_command(directory.path(), control.path(), mode);
            command
                .env(POINT_ENV, serde_json::to_string(&point).unwrap())
                .env(OCCURRENCE_ENV, occurrence.to_string());
            let mut child = ChildGuard::start(&mut command).unwrap();
            let status = if action == "exit" {
                child.wait().unwrap()
            } else {
                let marker = control.path().join("ready");
                wait_for_pause_marker(&mut child, &marker).unwrap();
                assert_eq!(
                    fs::read(&marker).unwrap(),
                    marker_payload(point, occurrence)
                );
                assert!(child.0.try_wait().unwrap().is_none());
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
            let (files, moved) = inventory(directory.path(), failed_key(1).index_id.as_str());
            assert_eq!(files, original);
            assert_eq!(moved, moved_before_stop(point, occurrence as u64));
            let reopened = Database::open(config).unwrap();
            let committed = point != Point::ClaimBound;
            assert_failed_terminal(&reopened, committed);
            if !committed {
                assert_eq!(snapshot(&reopened), before);
            }
            // Verify the actual canonical binding and contents after all child
            // FDs were abandoned, including the unselected Failed generation.
            for generation in 1..=3 {
                if !moved.contains(&generation) {
                    let artifact = reopened
                        .artifact_store
                        .open(
                            &failed_key(generation),
                            &bindings[(generation - 1) as usize],
                        )
                        .unwrap();
                    assert_eq!(
                        artifact.files["fixture.bin"],
                        format!("generation-{generation}").as_bytes()
                    );
                    drop(artifact);
                }
            }
            quiet(&reopened);
            if !committed {
                let (response, report) = write_with_report(&reopened).unwrap();
                assert_eq!(response.commit_seq, 8);
                assert_eq!(report.quarantined, 2);
                assert_eq!(report.physical_pending, 0);
                assert_eq!(
                    inventory(directory.path(), failed_key(1).index_id.as_str()).0,
                    original
                );
            }
            scenes += 1;
        }
    }
    assert_eq!(scenes, 14);
}

#[test]
fn generic_child_exit_at_each_real_transition_releases_all_claims() {
    writer_matrix("exit");
}

#[test]
fn generic_child_sigterm_at_each_real_transition_preserves_committed_prefix() {
    writer_matrix("term");
}

#[test]
fn generic_child_sigkill_at_each_real_transition_preserves_committed_prefix() {
    writer_matrix("kill");
}

#[test]
fn independent_child_reader_release_exit_term_kill_keeps_batch_atomic() {
    let mut scenes = 0;
    for action in ["release", "exit", "term", "kill"] {
        let directory = tempfile::tempdir().unwrap();
        let control = tempfile::tempdir().unwrap();
        let db = bound_failed_db(directory.path());
        let before = snapshot(&db);
        let original = inventory(directory.path(), failed_key(1).index_id.as_str()).0;
        let mode = match action {
            "release" => "reader-release",
            "exit" => "reader-exit",
            _ => "reader-pause",
        };
        let mut command = child_command(directory.path(), control.path(), mode);
        command.env(DIGEST_ENV, serde_json::to_string(&digest(&db, 2)).unwrap());
        let mut child = ChildGuard::start(&mut command).unwrap();
        wait_for_pause_marker(&mut child, &control.path().join("ready")).unwrap();
        assert!(child.0.try_wait().unwrap().is_none());
        assert_eq!(
            fs::read(control.path().join("ready")).unwrap(),
            b"escaped-source-held"
        );
        let error = write_with_report(&db).unwrap_err();
        assert!(
            matches!(error, Error::Backpressure { code, .. } if code == "ARTIFACT_GENERATION_BUSY")
        );
        assert_eq!(snapshot(&db), before);
        assert_eq!(
            inventory(directory.path(), failed_key(1).index_id.as_str()).0,
            original
        );
        quiet(&db);
        // First claim released, and another independent pin survives the child.
        drop(
            db.artifact_store
                .open_range(&failed_key(1), &digest(&db, 1))
                .unwrap(),
        );
        let independent =
            LocalArtifactStore::open(directory.path().join("index-artifacts")).unwrap();
        let range = independent
            .open_range(&failed_key(2), &digest(&db, 2))
            .unwrap();
        let survivor = range.files["fixture.bin"].source.clone();
        drop(range);
        drop(independent);
        let status = match action {
            "term" => signal_and_wait(&mut child, ChildSignal::Terminate).unwrap(),
            "kill" => signal_and_wait(&mut child, ChildSignal::Kill).unwrap(),
            _ => {
                fs::write(control.path().join("release"), action).unwrap();
                child.wait().unwrap()
            }
        };
        match action {
            "release" => assert!(status.success(), "child failed: {status}"),
            "exit" => assert_eq!(status.code(), Some(86)),
            "term" => assert_eq!(status.signal(), Some(15)),
            "kill" => assert_eq!(status.signal(), Some(9)),
            _ => unreachable!(),
        }
        let error = write_with_report(&db).unwrap_err();
        assert!(
            matches!(error, Error::Backpressure { code, .. } if code == "ARTIFACT_GENERATION_BUSY")
        );
        assert_eq!(snapshot(&db), before);
        let mut bytes = [0; b"generation-2".len()];
        survivor.read_exact_at(0, &mut bytes).unwrap();
        assert_eq!(&bytes, b"generation-2");
        drop(survivor);
        let (response, report) = write_with_report(&db).unwrap();
        assert_eq!(response.commit_seq, 8);
        assert_eq!(report.quarantined, 2);
        assert_eq!(report.physical_pending, 0);
        assert_eq!(
            inventory(directory.path(), failed_key(1).index_id.as_str()).0,
            original
        );
        quiet(&db);
        scenes += 1;
    }
    assert_eq!(scenes, 4);
}
