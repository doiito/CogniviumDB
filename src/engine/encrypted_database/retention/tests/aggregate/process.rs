//! Each child executes the real public encrypted producer before interruption.
use super::*;
use cognivium_testkit::fault::{FaultAction, FaultController};
use cognivium_testkit::process::{ChildGuard, ChildSignal, signal_and_wait, wait_for_pause_marker};
use std::{
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

const ROOT: &str = "COGNIVIUM_ENCRYPTED_RETENTION_AGGREGATE_ROOT";
const EVIDENCE: &str = "COGNIVIUM_ENCRYPTED_RETENTION_AGGREGATE_EVIDENCE";
const POINT: &str = "COGNIVIUM_ENCRYPTED_RETENTION_AGGREGATE_POINT";
const MODE: &str = "COGNIVIUM_ENCRYPTED_RETENTION_AGGREGATE_MODE";
const SYNC: &str = "COGNIVIUM_ENCRYPTED_RETENTION_AGGREGATE_SYNC";
const CHILD: &str = "engine::encrypted_database::retention::tests::aggregate::process::encrypted_retention_aggregate_child";
const KEY: &str = "aggregate-original-build";
const POINTS: &[&str] = &[
    "verified-publication",
    "durable-before-apply",
    "public-receipt",
    #[cfg(feature = "fault-injection")]
    "v4-record-written",
    #[cfg(feature = "fault-injection")]
    "v4-record-file-synced",
    #[cfg(feature = "fault-injection")]
    "v4-witness-frame-written",
    #[cfg(feature = "fault-injection")]
    "v4-witness-frame-synced",
    #[cfg(feature = "fault-injection")]
    "v4-record-before-install",
];

#[cfg(feature = "fault-injection")]
mod wal;

fn expected_commit(point: usize) -> bool {
    match point {
        0 => false,
        1 | 2 => true,
        // These hooks follow a complete AEAD frame write. Process termination
        // preserves that kernel-visible frame; existing V4 recovery verifies
        // its suffix and repairs the witness even before acknowledgement.
        #[cfg(feature = "fault-injection")]
        3..=7 => true,
        _ => panic!("unknown actual interruption boundary"),
    }
}

struct Interrupt {
    point: usize,
    evidence: PathBuf,
    control: FaultController<u8>,
}
impl Interrupt {
    fn reach(&self) {
        std::fs::write(
            self.evidence.join("hit.json"),
            serde_json::to_vec(&serde_json::json!({
                "point": POINTS[self.point], "child_pid": std::process::id(),
            }))
            .unwrap(),
        )
        .unwrap();
        self.control.hit(1).unwrap();
        panic!("actual process interruption must not return");
    }
}

fn public_build(db: &EncryptedDatabase) -> RetentionBuildReceipt {
    db.build_retention_generation("system", 1, KEY, &build(), &scope(), Deadline::unbounded())
        .unwrap()
}

#[test]
#[ignore = "internal process child; actual parent owns physical admission and fixture"]
fn encrypted_retention_aggregate_child() {
    let root = std::env::var_os(ROOT).expect("owned child database required");
    let evidence: PathBuf = std::env::var_os(EVIDENCE).unwrap().into();
    let point: usize = std::env::var(POINT).unwrap().parse().unwrap();
    assert!(point < POINTS.len());
    let mode = std::env::var(MODE).unwrap();
    assert!(["exit", "term", "kill"].contains(&mode.as_str()));
    let mut config = DatabaseConfig::new(root)
        .with_encryption(DatabaseEncryptionConfig::new([51; 16], [52; 16], fixture::KEY).unwrap());
    config.retention_runtime.build_sync_participants = match std::env::var(SYNC).unwrap().as_str() {
        "immediate" => None,
        "batched4" => Some(4),
        _ => panic!("unknown original synchronization policy"),
    };
    config
        .projection_migration
        .sort_policy
        .maximum_records_per_run = 1;
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(fixture::Provider::default()))
        .unwrap();
    let db = EncryptedDatabase::open(config, runtime).unwrap();
    #[cfg(feature = "fault-injection")]
    if point >= 3 {
        wal::arm(&db, point, &evidence, &mode);
    }
    let control = FaultController::default();
    if mode == "exit" {
        control.arm(1, 1, FaultAction::Exit).unwrap();
    } else {
        control
            .arm_pause(
                1,
                1,
                evidence.join("paused"),
                POINTS[point].as_bytes().to_vec(),
            )
            .unwrap();
    }
    let interrupt = Arc::new(Interrupt {
        point,
        evidence: evidence.clone(),
        control,
    });
    let durable = interrupt.clone();
    let _durable = (point == 1).then(|| {
        db.runtime
            .test_retention_durable_scope(Arc::new(move |_| durable.reach()))
    });
    let published = interrupt.clone();
    let receipt = if point == 0 {
        db.runtime
            .test_at_retention_publication(move || published.reach(), || public_build(&db))
    } else {
        public_build(&db)
    };
    assert_eq!(point, 2, "the selected actual boundary was never reached");
    std::fs::write(
        evidence.join("logical-receipt.json"),
        serde_json::to_vec(&receipt).unwrap(),
    )
    .unwrap();
    interrupt.reach();
}

#[test]
fn public_encrypted_build_immediate_interruption_recovers_original_generation_and_key() {
    let _physical = physical();
    matrix(None);
}

#[test]
fn public_encrypted_build_batched_interruption_recovers_original_generation_and_key() {
    let _physical = physical();
    matrix(Some(4));
}

fn snapshot(root: &Path, directory: &Path, files: &mut Vec<serde_json::Value>) {
    let mut paths = std::fs::read_dir(directory)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect::<Vec<_>>();
    paths.sort();
    for path in paths {
        let metadata = path.symlink_metadata().unwrap();
        if metadata.is_dir() {
            snapshot(root, &path, files);
        } else {
            assert!(
                metadata.is_file(),
                "original fixture contains a non-regular entry"
            );
            let bytes = std::fs::read(&path).unwrap();
            files.push(serde_json::json!({"path":path.strip_prefix(root).unwrap(), "bytes":bytes.len(), "blake3":blake3::hash(&bytes).to_hex().as_str()}));
        }
    }
}

/// Startup owns unbound quarantine before the next public build request.
fn startup_custody(root: &Path, original: &[serde_json::Value], unbound: bool) -> u64 {
    let files = original
        .iter()
        .filter(|f| {
            f["path"]
                .as_str()
                .unwrap()
                .starts_with("index-artifacts/generations/")
        })
        .collect::<Vec<_>>();
    assert_eq!(files.len(), 9, "eight actual files and encrypted Manifest");
    let mut quarantined = Vec::new();
    if unbound {
        snapshot(
            root,
            &root.join("index-artifacts/quarantine"),
            &mut quarantined,
        );
    }
    let mut moved = 0;
    for file in files {
        let relative = Path::new(file["path"].as_str().unwrap());
        let retained = if unbound {
            assert!(!root.join(relative).exists());
            let matches = quarantined
                .iter()
                .filter(|q| {
                    Path::new(q["path"].as_str().unwrap()).file_name() == relative.file_name()
                })
                .collect::<Vec<_>>();
            assert_eq!(matches.len(), 1, "startup preserves each opaque file");
            moved += file["bytes"].as_u64().unwrap();
            root.join(matches[0]["path"].as_str().unwrap())
        } else {
            root.join(relative)
        };
        let bytes = std::fs::read(retained).unwrap();
        assert_eq!(bytes.len() as u64, file["bytes"].as_u64().unwrap());
        assert_eq!(
            blake3::hash(&bytes).to_hex().as_str(),
            file["blake3"].as_str().unwrap()
        );
    }
    moved
}

fn matrix(participants: Option<usize>) {
    for (point, name) in POINTS.iter().enumerate() {
        for mode in ["exit", "term", "kill"] {
            let f = Fixture::new(false, participants, false);
            let config = f.config.clone();
            let runtime = f.runtime.clone();
            let provider = f.provider.clone();
            let registered =
                f.db.register_retention_generation(
                    "system",
                    "aggregate-register",
                    &register(),
                    &scope(),
                    Deadline::unbounded(),
                )
                .unwrap();
            let building_head = registered.view().commit_seq;
            let target = f.head;
            drop(registered);
            // The original TempDir owner remains live while only its DB closes.
            drop(f.db);
            let evidence = tempfile::tempdir().unwrap();
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .args(["--ignored", "--exact", CHILD, "--nocapture"])
                .env(ROOT, &config.data_dir)
                .env(EVIDENCE, evidence.path())
                .env(POINT, point.to_string())
                .env(MODE, mode)
                .env(
                    SYNC,
                    if participants.is_some() {
                        "batched4"
                    } else {
                        "immediate"
                    },
                )
                .stdin(Stdio::null())
                .stdout(std::fs::File::create(evidence.path().join("child.stdout")).unwrap())
                .stderr(std::fs::File::create(evidence.path().join("child.stderr")).unwrap());
            let mut child = ChildGuard(command.spawn().unwrap());
            let pid = child.0.id();
            assert_ne!(pid, std::process::id());
            let status = if mode == "exit" {
                child.wait().unwrap()
            } else {
                wait_for_pause_marker(&mut child, &evidence.path().join("paused")).unwrap();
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
            std::fs::write(evidence.path().join("child.exit"), status.to_string()).unwrap();
            match mode {
                "exit" => assert_eq!(status.code(), Some(86)),
                "term" => assert_eq!(status.signal(), Some(15)),
                _ => assert_eq!(status.signal(), Some(9)),
            }
            if point < 3 {
                let hit: serde_json::Value = serde_json::from_slice(
                    &std::fs::read(evidence.path().join("hit.json")).unwrap(),
                )
                .unwrap();
                assert_eq!(hit["point"], *name);
                assert_eq!(hit["child_pid"], pid);
            } else if mode != "exit" {
                assert_eq!(
                    std::fs::read(evidence.path().join("paused")).unwrap(),
                    name.as_bytes(),
                    "actual V4 hook marker"
                );
            }
            let mut files = Vec::new();
            snapshot(&config.data_dir, &config.data_dir, &mut files);
            eprintln!(
                "ENCRYPTED_RETENTION_AGGREGATE_INPUT {}",
                serde_json::json!({"point":name,"mode":mode,"participants":participants,"child_pid":pid,"root":config.data_dir,"evidence":evidence.path(),"files":files})
            );
            provider
                .deny_outputs
                .store(expected_commit(point), Ordering::SeqCst);
            let output_keys = provider.outputs.load(Ordering::SeqCst);
            let db = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
            assert_eq!(
                provider.outputs.load(Ordering::SeqCst),
                output_keys,
                "authenticated startup creates no replacement artifact keys"
            );
            let recovered = db.commit_seq().unwrap();
            assert!([building_head, building_head + 1].contains(&recovered));
            let committed = recovered == building_head + 1;
            assert_eq!(
                committed,
                expected_commit(point),
                "actual durability boundary {name}"
            );
            provider.deny_outputs.store(committed, Ordering::SeqCst);
            let startup_quarantined_bytes = startup_custody(&config.data_dir, &files, !committed);
            let control = db.resources.retention_control_memory.clone();
            let parent = db.runtime.test_retention_catalog_memory().unwrap();
            let first = public_build(&db);
            let logical = first.view().clone();
            let progress = first.progress();
            assert_eq!(logical.generation, 1);
            assert_eq!(logical.commit_seq, building_head + 1);
            assert_eq!(logical.state, RetentionLifecycleState::Ready);
            assert_eq!(logical.idempotent_replay, committed);
            // New request progress never claims startup's completed work.
            assert_eq!(progress.recovered_publication_bytes, 0);
            if !committed {
                assert!(startup_quarantined_bytes > 0);
            } else {
                assert_eq!(progress, RetentionBuildProgress::default());
            }
            if point == 2 {
                let original: serde_json::Value = serde_json::from_slice(
                    &std::fs::read(evidence.path().join("logical-receipt.json")).unwrap(),
                )
                .unwrap();
                assert_eq!(original["trace_id"], logical.trace_id);
                assert_eq!(original["commit_seq"], logical.commit_seq);
            }
            let record = db
                .runtime
                .test_integration_record(logical.commit_seq)
                .unwrap();
            assert_eq!(record.format_version, 15);
            match &record.operation {
                crate::model::IntegrationOperation::PublishRetentionGeneration { generation } => {
                    assert_eq!(generation.target_seq.0, target);
                    assert!(generation.artifact.as_ref().unwrap().encryption.is_some());
                    assert!(
                        generation
                            .artifact
                            .as_ref()
                            .unwrap()
                            .verification
                            .full_artifact
                    );
                }
                _ => panic!("actual Ready must own the original Some15 operation"),
            }
            drop(record);
            let replay = public_build(&db);
            assert!(replay.view().idempotent_replay);
            assert_eq!(replay.view().trace_id, logical.trace_id);
            assert_eq!(replay.view().commit_seq, logical.commit_seq);
            assert_eq!(control.usage().used, 2048);
            drop((first, replay));
            assert_eq!(control.usage().used, 0);
            db.ready().unwrap();
            drop(db);
            assert_eq!(parent.usage().used, 0);
            provider.deny_outputs.store(true, Ordering::SeqCst);
            let db = EncryptedDatabase::open(config, runtime).unwrap();
            let reopened = public_build(&db);
            assert!(reopened.view().idempotent_replay);
            assert_eq!(reopened.view().trace_id, logical.trace_id);
            assert_eq!(db.commit_seq().unwrap(), building_head + 1);
            eprintln!(
                "ENCRYPTED_RETENTION_AGGREGATE_RESULT {}",
                serde_json::json!({"point":name,"mode":mode,"participants":participants,"child_pid":pid,"status":status.to_string(),"recovered_head":recovered,"final_head":logical.commit_seq,"generation":logical.generation,"trace_id":logical.trace_id,"progress":progress,"startup_quarantined_bytes":startup_quarantined_bytes,"authenticated_reopen":true})
            );
        }
    }
}
