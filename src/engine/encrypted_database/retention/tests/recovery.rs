//! Interrupted inputs are always real original encrypted Storage publications.
use super::*;
use cognivium_common::Digest;
use cognivium_index_api::ArtifactKey;
use cognivium_types::{Generation, IndexId};

fn key() -> ArtifactKey {
    ArtifactKey {
        index_id: IndexId::parse("retention").unwrap(),
        generation: Generation(1),
    }
}
fn legacy(f: &Fixture) -> std::path::PathBuf {
    f.config
        .data_dir
        .join("index-artifacts/generations")
        .join(format!(
            "i-{}-g-{:020}",
            Digest::blake3(b"retention").value,
            1
        ))
}
fn disk_bytes(path: &std::path::Path) -> u64 {
    std::fs::read_dir(path)
        .unwrap()
        .map(|e| e.unwrap().metadata().unwrap().len())
        .sum()
}
fn outer(f: &Fixture) -> Digest {
    let value: serde_json::Value =
        serde_json::from_slice(&std::fs::read(legacy(f).join("MANIFEST.json")).unwrap()).unwrap();
    serde_json::from_value(value["manifest_digest"].clone()).unwrap()
}
fn interrupted(f: &Fixture, scope: &RetentionManageScope) {
    drop(
        f.db.register_retention_generation(
            "system",
            "register-recovery",
            &register(),
            scope,
            Deadline::unbounded(),
        )
        .unwrap(),
    );
    let request = build();
    let digest = write::build_digest(scope, 1, request);
    let failure =
        f.db.runtime
            .build_ready_retention_generation(
                BuildRequest {
                    authorization: None,
                    generation: 1,
                    key: "recover-and-build",
                    subject: scope.subject(),
                    digest: &digest,
                    limits: request,
                    deadline: Deadline::unbounded(),
                },
                BuildFault::LeaveInterrupted,
            )
            .err()
            .expect("real interrupted publication remains before Ready");
    assert!(matches!(failure, Error::Conflict(_)));
    assert_eq!(f.db.commit_seq().unwrap(), f.head + 1);
    assert!(legacy(f).is_dir());
    f.db.ready().unwrap();
}
fn finish(
    f: &Fixture,
    scope: &RetentionManageScope,
) -> std::result::Result<RetentionBuildReceipt, RetentionBuildFailure> {
    f.db.build_retention_generation(
        "system",
        1,
        "recover-and-build",
        &build(),
        scope,
        Deadline::unbounded(),
    )
}

#[test]
fn real_interrupted_ciphertext_recovers_all_source_sync_modes_and_replays_without_new_io() {
    let _physical = physical();
    for (empty, participants) in [
        (false, None),
        (false, Some(4)),
        (true, None),
        (true, Some(4)),
    ] {
        let f = Fixture::new(empty, participants, false);
        let scope = scope();
        interrupted(&f, &scope);
        let bytes = disk_bytes(&legacy(&f));
        let old = outer(&f);
        let weak = Arc::downgrade(&f.db);
        f.provider.set(move |_, _| {
            if let Some(db) = weak.upgrade() {
                assert!(db.runtime.test_retention_engine_available());
            }
        });
        let built = finish(&f, &scope).unwrap();
        assert_eq!(built.progress().recovered_publication_bytes, bytes);
        assert_eq!(built.view().commit_seq, f.head + 2);
        assert_ne!(old, outer(&f));
        let quarantine = f.config.data_dir.join("index-artifacts/quarantine");
        let moved: Vec<_> = std::fs::read_dir(quarantine)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        assert_eq!(moved.len(), 1);
        assert_eq!(disk_bytes(&moved[0]), bytes);
        let outputs = f.provider.outputs.load(Ordering::Relaxed);
        let replay =
            f.db.build_retention_generation(
                "system",
                1,
                "recover-and-build",
                &build(),
                &scope,
                Deadline::after(std::time::Duration::ZERO),
            )
            .unwrap();
        assert!(replay.view().idempotent_replay);
        assert_eq!(replay.view().trace_id, built.view().trace_id);
        assert_eq!(replay.progress(), RetentionBuildProgress::default());
        assert_eq!(f.provider.outputs.load(Ordering::Relaxed), outputs);
        drop((built, replay));
        let head = f.head + 2;
        f.reopen(head);
    }
}

#[test]
fn successful_recovery_progress_and_original_response_fees_survive_later_real_kms_refusal() {
    let _physical = physical();
    let f = Fixture::new(false, Some(4), false);
    let scope = scope();
    interrupted(&f, &scope);
    let bytes = disk_bytes(&legacy(&f));
    let memory = f.db.resources.retention_control_memory.clone();
    let initial = memory.usage().used;
    f.provider.deny_outputs.store(true, Ordering::Relaxed);
    let failure = finish(&f, &scope).unwrap_err();
    assert_eq!(failure.progress().recovered_publication_bytes, bytes);
    assert!(failure.progress().io.is_some());
    assert!(failure.progress().remaining_candidates.is_some());
    assert!(!legacy(&f).exists());
    assert_eq!(f.db.commit_seq().unwrap(), f.head + 1);
    f.db.ready().unwrap();
    f.provider.deny_outputs.store(false, Ordering::Relaxed);
    let built = finish(&f, &scope).unwrap();
    assert_eq!(built.progress().recovered_publication_bytes, 0);
    assert_eq!(built.view().commit_seq, f.head + 2);
    assert_eq!(memory.usage().used, initial + 2048);
    drop(f.db);
    assert_eq!(memory.usage().used, initial + 2048);
    drop(failure);
    assert_eq!(memory.usage().used, initial + 1024);
    drop(built);
    assert_eq!(memory.usage().used, initial);
}

#[test]
fn actual_escaped_reader_blocks_interrupted_recovery_without_output_or_logical_mutation() {
    let _physical = physical();
    let f = Fixture::new(false, None, false);
    let scope = scope();
    interrupted(&f, &scope);
    let bytes = disk_bytes(&legacy(&f));
    let manifest = outer(&f);
    let store = f.db.runtime.test_retention_artifact_store().unwrap();
    let snapshot = store.open_range(&key(), &manifest).unwrap();
    let source = snapshot.files.values().next().unwrap().source.clone();
    drop(snapshot);
    let outputs = f.provider.outputs.load(Ordering::Relaxed);
    let failure = finish(&f, &scope).unwrap_err();
    assert_eq!(failure.progress().recovered_publication_bytes, 0);
    assert!(!matches!(failure.error(), Error::RecoveryRequired { .. }));
    assert_eq!(f.db.commit_seq().unwrap(), f.head + 1);
    assert_eq!(f.provider.outputs.load(Ordering::Relaxed), outputs);
    assert_eq!(outer(&f), manifest);
    assert_eq!(disk_bytes(&legacy(&f)), bytes);
    f.db.ready().unwrap();
    drop((source, failure));
    let built = finish(&f, &scope).unwrap();
    assert_eq!(built.progress().recovered_publication_bytes, bytes);
    drop((built, store));
    let head = f.head + 2;
    f.reopen(head);
}

#[cfg(feature = "fault-injection")]
#[test]
fn real_interrupted_rename_errors_unwind_and_expiry_preserve_progress_and_fence_only_uncertainty() {
    use cognivium_index_artifact_local::ReclamationFaultPoint as Point;
    let _physical = physical();
    for (point, panic, expiry) in [
        (Point::BeforeRename, false, false),
        (Point::Renamed, false, false),
        (Point::BeforeGenerationsSync, false, false),
        (Point::BeforeQuarantineSync, false, false),
        (Point::Renamed, true, false),
        (Point::Renamed, false, true),
    ] {
        let f = Fixture::new(false, None, false);
        let scope = scope();
        interrupted(&f, &scope);
        let bytes = disk_bytes(&legacy(&f));
        let store = f.db.runtime.test_retention_artifact_store().unwrap();
        let deadline = Deadline::after(std::time::Duration::from_secs(5));
        let call = || {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                f.db.build_retention_generation(
                    "system",
                    1,
                    "recover-and-build",
                    &build(),
                    &scope,
                    deadline,
                )
            }))
        };
        let faults = store.reclamation_faults();
        let result = if expiry {
            let pause = faults.arm_releasable_pause(point, 1).unwrap();
            std::thread::scope(|threads| {
                let worker = threads.spawn(call);
                let pause = pause;
                if !pause
                    .wait_until_entered(std::time::Duration::from_secs(5))
                    .unwrap()
                {
                    pause.release();
                    panic!("actual rename pause not reached: {:?}", worker.join());
                }
                assert!(f.db.runtime.test_retention_engine_available());
                std::thread::sleep(deadline.remaining());
                pause.release();
                worker.join().unwrap()
            })
        } else {
            faults
                .arm(
                    point,
                    1,
                    if panic {
                        cognivium_testkit::fault::FaultAction::Panic
                    } else {
                        cognivium_testkit::fault::FaultAction::Error
                    },
                )
                .unwrap();
            call()
        };
        assert!(faults.was_triggered());
        if panic {
            assert!(result.is_err());
        } else {
            let failure = result.unwrap().unwrap_err();
            if point == Point::BeforeRename {
                assert_eq!(failure.progress().recovered_publication_bytes, 0);
                assert!(!matches!(failure.error(), Error::RecoveryRequired { .. }));
                f.db.ready().unwrap();
            } else {
                assert_eq!(failure.progress().recovered_publication_bytes, bytes);
                assert!(matches!(failure.error(), Error::RecoveryRequired { .. }));
            }
        }
        if point != Point::BeforeRename {
            assert!(matches!(f.db.ready(), Err(Error::RecoveryRequired { .. })));
        }
        drop(store);
        // Full authenticated restart, then a fresh public build from Building.
        let config = f.config.clone();
        let runtime = f.runtime.clone();
        let head = f.head + 1;
        drop(f.db);
        let db = EncryptedDatabase::open(config, runtime).unwrap();
        assert_eq!(db.commit_seq().unwrap(), head);
        let built = db
            .build_retention_generation(
                "system",
                1,
                "recover-and-build",
                &build(),
                &scope,
                Deadline::unbounded(),
            )
            .unwrap();
        assert_eq!(built.view().commit_seq, head + 1);
    }
}
