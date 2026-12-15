use super::*;

use cognivium_index_artifact_local::{PublishFailurePoint, ReclamationFaultPoint};
use cognivium_testkit::{
    fault::FaultAction,
    process::{ChildGuard, ChildSignal, copy_tree, signal_and_wait},
};
use cogniviumdb::{EncryptedIndexReencryptionFaults, IndexReencryptionCommitFaultPoint};
use std::{
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

const CHILD: &str = "index_reencryption_recovery_tests::index_reencryption_recovery_child_harness";
const ROOT_ENV: &str = "COGNIVIUM_INDEX_REENCRYPT_RECOVERY_ROOT";
const CONTROL_ENV: &str = "COGNIVIUM_INDEX_REENCRYPT_RECOVERY_CONTROL";
const BOUNDARY_ENV: &str = "COGNIVIUM_INDEX_REENCRYPT_RECOVERY_BOUNDARY";
const ACTION_ENV: &str = "COGNIVIUM_INDEX_REENCRYPT_RECOVERY_ACTION";

#[derive(Clone, Copy, Debug)]
enum Boundary {
    Publication(PublishFailurePoint),
    Commit(IndexReencryptionCommitFaultPoint),
    Reclamation(ReclamationFaultPoint),
}

const BOUNDARIES: [Boundary; 12] = [
    Boundary::Publication(PublishFailurePoint::TemporaryDirectorySync),
    Boundary::Publication(PublishFailurePoint::Rename),
    Boundary::Publication(PublishFailurePoint::ParentDirectorySync),
    Boundary::Publication(PublishFailurePoint::StagingDirectorySync),
    Boundary::Commit(IndexReencryptionCommitFaultPoint::AfterArtifactHandoff),
    Boundary::Commit(IndexReencryptionCommitFaultPoint::AfterWalAppend),
    Boundary::Commit(IndexReencryptionCommitFaultPoint::AfterStateApply),
    Boundary::Commit(IndexReencryptionCommitFaultPoint::AfterActiveHandleInstall),
    Boundary::Reclamation(ReclamationFaultPoint::BeforeRename),
    Boundary::Reclamation(ReclamationFaultPoint::Renamed),
    Boundary::Reclamation(ReclamationFaultPoint::GenerationsSynced),
    Boundary::Reclamation(ReclamationFaultPoint::QuarantineSynced),
];

impl Boundary {
    fn name(self) -> &'static str {
        match self {
            Self::Publication(PublishFailurePoint::TemporaryDirectorySync) => {
                "publication-staging-sync"
            }
            Self::Publication(PublishFailurePoint::Rename) => "publication-rename",
            Self::Publication(PublishFailurePoint::ParentDirectorySync) => {
                "publication-generations-sync"
            }
            Self::Publication(PublishFailurePoint::StagingDirectorySync) => {
                "publication-staging-parent-sync"
            }
            Self::Commit(IndexReencryptionCommitFaultPoint::AfterArtifactHandoff) => {
                "commit-artifact-handoff"
            }
            Self::Commit(IndexReencryptionCommitFaultPoint::AfterWalAppend) => {
                "commit-wal-appended"
            }
            Self::Commit(IndexReencryptionCommitFaultPoint::AfterStateApply) => {
                "commit-state-applied"
            }
            Self::Commit(IndexReencryptionCommitFaultPoint::AfterActiveHandleInstall) => {
                "commit-active-handle-installed"
            }
            Self::Reclamation(ReclamationFaultPoint::BeforeRename) => "cleanup-before-rename",
            Self::Reclamation(ReclamationFaultPoint::Renamed) => "cleanup-renamed",
            Self::Reclamation(ReclamationFaultPoint::GenerationsSynced) => {
                "cleanup-generations-synced"
            }
            Self::Reclamation(ReclamationFaultPoint::QuarantineSynced) => {
                "cleanup-quarantine-synced"
            }
            Self::Publication(_) | Self::Reclamation(_) => {
                unreachable!("matrix contains only reencryption boundaries")
            }
        }
    }

    fn parse(value: &str) -> Self {
        BOUNDARIES
            .into_iter()
            .find(|boundary| boundary.name() == value)
            .expect("known Index reencryption recovery boundary")
    }

    fn arm(self, faults: &EncryptedIndexReencryptionFaults, action: &str, marker: &Path) {
        let payload = self.name().as_bytes().to_vec();
        match self {
            Self::Publication(point) => {
                arm_controller(faults.publication(), point, action, marker, payload)
            }
            Self::Commit(point) => arm_controller(faults.commit(), point, action, marker, payload),
            Self::Reclamation(point) => {
                arm_controller(faults.reclamation(), point, action, marker, payload)
            }
        }
    }
}

fn arm_controller<P: Copy + Eq + std::fmt::Debug>(
    controller: cognivium_testkit::fault::FaultController<P>,
    point: P,
    action: &str,
    marker: &Path,
    payload: Vec<u8>,
) {
    match action {
        "error" => controller.arm(point, 1, FaultAction::Error).unwrap(),
        "panic" => controller.arm(point, 1, FaultAction::Panic).unwrap(),
        "term" | "kill" => controller
            .arm_pause(point, 1, marker.to_path_buf(), payload)
            .unwrap(),
        _ => panic!("unknown child action"),
    }
}

fn explicit_root(name: &str) -> PathBuf {
    let path = PathBuf::from(std::env::var_os(name).expect("explicit child root required"));
    assert!(path.is_absolute());
    assert_eq!(path, std::fs::canonicalize(&path).unwrap());
    path
}

fn runtime() -> DatabaseRuntime {
    DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(RotatingProvider::default()))
        .unwrap()
}

fn rotated_config(root: &Path, faults: Option<EncryptedIndexReencryptionFaults>) -> DatabaseConfig {
    let mut config = rotation_config(root, DATABASE_ID, ROTATION_KEY_B, &[ROTATION_KEY_A]);
    config.index_reencryption.enabled = true;
    config.index_reencryption.catalog_scan_candidates = 1;
    config.index_reencryption.timeout_millis = 60_000;
    config.index_reencryption_faults = faults;
    config
}

fn create_template(root: &Path) {
    let database = EncryptedDatabase::open(
        rotation_config(root, DATABASE_ID, ROTATION_KEY_A, &[]),
        runtime(),
    )
    .unwrap();
    let mut observation = input("entity:index-reencryption-process");
    observation.text = "encrypted index recoveryprocessneedle".into();
    assert_eq!(
        database
            .ingest(
                "tenant-index-reencryption-process",
                "index-reencryption-process-ingest",
                observation,
            )
            .unwrap()
            .commit_seq,
        1
    );
    let generation = database
        .build_index_generation(
            "system",
            "index-reencryption-process-build",
            &IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25.paged".into(),
                config: paged_fulltext_config(),
            },
        )
        .unwrap();
    assert_eq!((generation.commit_seq, generation.version), (2, 2));
    database
        .activate_index_generation(
            "system",
            "claim-fulltext",
            "index-reencryption-process-activate",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )
        .unwrap();
    assert_eq!(database.commit_seq().unwrap(), 3);
}

#[test]
#[ignore = "owned recovery child: requires exact ignored invocation and canonical roots"]
fn index_reencryption_recovery_child_harness() {
    let root = explicit_root(ROOT_ENV);
    let control = explicit_root(CONTROL_ENV);
    assert_ne!(root, control);
    let boundary = Boundary::parse(&std::env::var(BOUNDARY_ENV).unwrap());
    let action = std::env::var(ACTION_ENV).unwrap();
    let faults = EncryptedIndexReencryptionFaults::default();
    boundary.arm(&faults, &action, &control.join("ready"));
    let database = EncryptedDatabase::open(rotated_config(&root, Some(faults)), runtime()).unwrap();
    for _ in 0..128 {
        match database.run_background_maintenance() {
            Ok(Some(_)) => {}
            Ok(None) => panic!("enabled Index maintenance returned no progress"),
            Err(error) if action == "error" => {
                assert!(
                    matches!(
                        error,
                        cogniviumdb::Error::RecoveryRequired { .. }
                            | cogniviumdb::Error::Corruption { .. }
                    ),
                    "unexpected injected error at {}: {error}",
                    boundary.name()
                );
                return;
            }
            Err(error) => panic!("fault boundary {} returned early: {error}", boundary.name()),
        }
    }
    panic!("fault boundary {} was not reached", boundary.name());
}

fn child_command(root: &Path, control: &Path, boundary: Boundary, action: &str) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--ignored",
            "--exact",
            CHILD,
            "--nocapture",
            "--test-threads=1",
        ])
        .env(ROOT_ENV, root)
        .env(CONTROL_ENV, control)
        .env(BOUNDARY_ENV, boundary.name())
        .env(ACTION_ENV, action);
    command
}

fn wait_for_child(child: &mut ChildGuard) -> std::io::Result<std::process::ExitStatus> {
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        if let Some(status) = child.0.try_wait()? {
            return Ok(status);
        }
        if Instant::now() >= deadline {
            return Err(std::io::ErrorKind::TimedOut.into());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn wait_for_marker(child: &mut ChildGuard, marker: &Path) -> std::io::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        if marker.try_exists()? {
            return Ok(());
        }
        if let Some(status) = child.0.try_wait()? {
            return Err(std::io::Error::other(format!(
                "child exited before pause: {status}"
            )));
        }
        if Instant::now() >= deadline {
            return Err(std::io::ErrorKind::TimedOut.into());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn assert_recovered(root: &Path, boundary: Boundary, action: &str) {
    let database = EncryptedDatabase::open(rotated_config(root, None), runtime()).unwrap();
    assert!(matches!(database.commit_seq().unwrap(), 3 | 4));
    let before = database
        .retrieve(
            "tenant-index-reencryption-process",
            &RetrievalRequest {
                query: "recoveryprocessneedle".into(),
                valid_time: Some(1),
                ..RetrievalRequest::default()
            },
        )
        .unwrap();
    assert_eq!(before.trace.text_index_generation, 2);
    assert_eq!(before.facts.len(), 1);
    drop(before);

    let mut observation = input("entity:index-reencryption-recovered");
    observation.text = "encrypted recovery continued write".into();
    database
        .ingest(
            "tenant-index-reencryption-process",
            &format!("recovered-{}-{action}", boundary.name()),
            observation,
        )
        .unwrap();

    let mut ready = false;
    for _ in 0..128 {
        let progress = database
            .run_background_maintenance()
            .unwrap()
            .expect("enabled Index maintenance reports progress");
        if progress.index_retirement_ready == Some(true) {
            ready = true;
            break;
        }
    }
    assert!(ready, "{} {action} did not converge", boundary.name());
    let dependencies = database.key_dependency_snapshot().unwrap();
    assert_eq!(dependencies.index_historical_generations, 0);
    assert_eq!(dependencies.index_historical_files, 0);
    let after = database
        .retrieve(
            "tenant-index-reencryption-process",
            &RetrievalRequest {
                query: "recoveryprocessneedle".into(),
                valid_time: Some(1),
                ..RetrievalRequest::default()
            },
        )
        .unwrap();
    assert_eq!(after.trace.text_index_generation, 2);
    assert_eq!(after.facts.len(), 1);
    drop((after, database));
    assert_tree_not_plaintext(root, b"recoveryprocessneedle");
}

fn run_matrix(actions: &[&str]) -> usize {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let template = parent.path().join("template");
    create_template(&template);
    let mut scenes = 0usize;
    for boundary in BOUNDARIES {
        for action in actions {
            let root = parent.path().join(format!("{}-{action}", boundary.name()));
            copy_tree(&template, &root).unwrap();
            let control = tempfile::tempdir_in(parent.path()).unwrap();
            let mut command = child_command(&root, control.path(), boundary, action);
            let mut child = ChildGuard::start(&mut command).unwrap();
            let status = match *action {
                "error" | "panic" => wait_for_child(&mut child).unwrap(),
                "term" | "kill" => {
                    let marker = control.path().join("ready");
                    wait_for_marker(&mut child, &marker).unwrap();
                    assert_eq!(std::fs::read(marker).unwrap(), boundary.name().as_bytes());
                    signal_and_wait(
                        &mut child,
                        if *action == "term" {
                            ChildSignal::Terminate
                        } else {
                            ChildSignal::Kill
                        },
                    )
                    .unwrap()
                }
                _ => unreachable!(),
            };
            match *action {
                "error" => assert!(status.success(), "{}: {status}", boundary.name()),
                "panic" => assert_eq!(status.code(), Some(101), "{}", boundary.name()),
                "term" => assert_eq!(status.signal(), Some(15), "{}", boundary.name()),
                "kill" => assert_eq!(status.signal(), Some(9), "{}", boundary.name()),
                _ => unreachable!(),
            }
            assert_recovered(&root, boundary, action);
            scenes += 1;
        }
    }
    scenes
}

#[test]
fn index_reencryption_error_process_matrix_recovers() {
    assert_eq!(run_matrix(&["error"]), 12);
}

#[test]
fn index_reencryption_panic_process_matrix_recovers() {
    assert_eq!(run_matrix(&["panic"]), 12);
}

#[test]
fn index_reencryption_term_kill_process_matrix_recovers() {
    assert_eq!(run_matrix(&["term", "kill"]), 24);
}
