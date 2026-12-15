//! Actual public Some producer, original backup owner and authenticated restore.
use super::*;
use cognivium_backup_local::{BackupLimits, BackupPlan};
use cognivium_envelope_crypto::ObjectKind;
use std::{sync::atomic::AtomicBool, time::Duration};

fn prepared(empty: bool, participants: Option<usize>) -> Fixture {
    let f = Fixture::new(empty, participants, false);
    drop(
        f.db.register_retention_generation(
            "system",
            "backup-register",
            &register(),
            &scope(),
            Deadline::unbounded(),
        )
        .unwrap(),
    );
    drop(
        f.db.build_retention_generation(
            "system",
            1,
            "backup-build",
            &build(),
            &scope(),
            Deadline::unbounded(),
        )
        .unwrap(),
    );
    f
}

fn restored(f: &Fixture, backup: &std::path::Path, target: &std::path::Path, head: u64) {
    let mut config = f.config.clone();
    config.data_dir = target.to_owned();
    let manifest = EncryptedDatabase::restore(backup, config.clone(), f.runtime.clone()).unwrap();
    assert_eq!(manifest.commit_seq, head);
    assert_eq!(
        EncryptedDatabase::finalize_restore(backup, config.clone(), f.runtime.clone()).unwrap(),
        manifest
    );
    let db = EncryptedDatabase::open(config.clone(), f.runtime.clone()).unwrap();
    assert_eq!(db.commit_seq().unwrap(), head);
    let original = f.db.runtime.test_integration_record(f.head + 2).unwrap();
    let actual = db.runtime.test_integration_record(f.head + 2).unwrap();
    assert_eq!(
        serde_json::to_value(&actual).unwrap(),
        serde_json::to_value(&original).unwrap()
    );
    assert_eq!(actual.format_version, 15);
    let crate::model::IntegrationOperation::PublishRetentionGeneration { generation } =
        actual.operation
    else {
        panic!("actual Some Ready");
    };
    assert!(generation.artifact.unwrap().encryption.is_some());
    assert_eq!(generation.target_seq.0, f.head);
    let replay = db
        .build_retention_generation(
            "system",
            1,
            "backup-build",
            &build(),
            &scope(),
            Deadline::unbounded(),
        )
        .unwrap();
    assert!(replay.view().idempotent_replay);
    assert_eq!(replay.view().commit_seq, f.head + 2);
    drop((replay, db));
    assert_eq!(
        EncryptedDatabase::open(config, f.runtime.clone())
            .unwrap()
            .commit_seq()
            .unwrap(),
        head
    );
}

#[test]
fn public_some_backup_verify_restore_and_reopen_preserve_empty_and_populated_generations() {
    let _physical = physical();
    for (empty, participants) in [
        (false, None),
        (false, Some(4)),
        (true, None),
        (true, Some(4)),
    ] {
        let f = prepared(empty, participants);
        let directory = tempfile::tempdir().unwrap();
        let output = directory.path().join("backup");
        let head = f.db.commit_seq().unwrap();
        let outputs = f.provider.outputs.load(Ordering::SeqCst);
        let manifest = f.db.backup(&output).unwrap();
        assert_eq!(manifest.commit_seq, head);
        let files: Vec<_> = manifest
            .files
            .keys()
            .filter(|n| n.starts_with("index-artifacts/"))
            .collect();
        assert_eq!(
            files.len(),
            10,
            "FORMAT + authenticated Manifest + eight cipher files"
        );
        cognivium_backup_local::verify(&output, &BackupLimits::default()).unwrap();
        restored(&f, &output, &directory.path().join("restored"), head);
        assert_eq!(f.provider.outputs.load(Ordering::SeqCst), outputs);
        assert_eq!(f.db.commit_seq().unwrap(), head);
        eprintln!(
            "ENCRYPTED_RETENTION_BACKUP {}",
            serde_json::json!({"empty":empty,"participants":participants,"head":head,"cipher_files":8,"restored_original_receipt":true})
        );
    }
}

#[test]
fn real_backup_kms_reentry_advances_source_but_restores_the_original_captured_head() {
    let _physical = physical();
    let f = prepared(false, None);
    let directory = tempfile::tempdir().unwrap();
    let output = directory.path().join("backup");
    let head = f.db.commit_seq().unwrap();
    let weak = Arc::downgrade(&f.db);
    let fired = Arc::new(AtomicBool::new(false));
    let observed = fired.clone();
    f.provider.set(move |context, generate| {
        if !generate
            && context[64] == ObjectKind::Index as u8
            && !observed.swap(true, Ordering::SeqCst)
        {
            let db = weak.upgrade().unwrap();
            assert!(db.runtime.test_retention_engine_available());
            db.ready().unwrap();
            db.ingest(
                "tenant",
                "advance-during-retention-backup",
                crate::engine::tests::input(),
            )
            .unwrap();
            drop(
                db.runtime
                    .capture_index_artifact_backup_for_test(Deadline::after(Duration::from_secs(
                        30,
                    )))
                    .unwrap(),
            );
        }
    });
    assert_eq!(f.db.backup(&output).unwrap().commit_seq, head);
    assert!(fired.load(Ordering::SeqCst));
    assert_eq!(f.db.commit_seq().unwrap(), head + 1);
    restored(&f, &output, &directory.path().join("restored"), head);
}

#[test]
fn original_backup_parent_deadline_plan_failure_and_last_owner_release_are_enforced() {
    let _physical = physical();
    let f = prepared(false, None);
    let parent = f.db.runtime.test_retention_catalog_memory().unwrap();
    drop(
        f.db.runtime
            .capture_index_artifact_backup_for_test(Deadline::unbounded())
            .unwrap(),
    );
    let before = parent.usage().used;
    let outputs = f.provider.outputs.load(Ordering::SeqCst);
    let held = parent.reserve(parent.available_bytes()).unwrap();
    assert!(matches!(
        f.db.runtime
            .capture_index_artifact_backup_for_test(Deadline::unbounded()),
        Err(Error::Backpressure { .. })
    ));
    drop(held);
    assert_eq!(parent.usage().used, before);
    assert!(matches!(
        f.db.runtime
            .capture_index_artifact_backup_for_test(Deadline::after(Duration::ZERO)),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(parent.usage().used, before);
    assert_eq!(f.provider.outputs.load(Ordering::SeqCst), outputs);
    let captured =
        f.db.runtime
            .capture_index_artifact_backup_for_test(Deadline::after(Duration::from_secs(30)))
            .unwrap();
    let authenticated = captured.clone().authenticate().unwrap();
    let mut plan = BackupPlan::new(BackupLimits::default())
        .unwrap()
        .with_source_owner_memory(&parent)
        .unwrap();
    let held = parent.reserve(parent.available_bytes() - 1).unwrap();
    assert!(authenticated.add_to_plan(&mut plan).is_err());
    assert!(plan.sources().is_empty());
    drop((held, captured, plan));
    assert_eq!(parent.usage().used, before);
    let captured =
        f.db.runtime
            .capture_index_artifact_backup_for_test(Deadline::after(Duration::from_secs(30)))
            .unwrap();
    let mut plan = BackupPlan::new(BackupLimits::default())
        .unwrap()
        .with_source_owner_memory(&parent)
        .unwrap();
    captured
        .clone()
        .authenticate()
        .unwrap()
        .add_to_plan(&mut plan)
        .unwrap();
    assert_eq!(plan.sources().len(), 10);
    let plan = Arc::new(plan);
    let clone = plan.clone();
    drop((captured, plan));
    assert!(parent.usage().used > before);
    let crate::model::IntegrationOperation::PublishRetentionGeneration { generation } =
        f.db.runtime
            .test_integration_record(f.head + 2)
            .unwrap()
            .operation
    else {
        panic!("Ready");
    };
    let artifact = generation.artifact.unwrap();
    let encryption = artifact.encryption.unwrap();
    let physical = cognivium_index_artifact_local::EncryptedArtifactPhysicalBinding::new(
        encryption.format_version,
        encryption.encrypted_manifest_digest,
    )
    .unwrap();
    let store = f.db.runtime.test_retention_artifact_store().unwrap();
    let key = cognivium_index_api::ArtifactKey {
        index_id: cognivium_types::IndexId::parse("retention").unwrap(),
        generation: generation.descriptor.generation,
    };
    let claim = || {
        store.prepare_reclamation_bound(
            &key,
            &artifact.manifest_digest,
            &physical,
            &mut cognivium_common::ResourceBudget::new(
                100,
                64 * 1024 * 1024,
                Deadline::after(Duration::from_secs(30)),
            ),
        )
    };
    assert_eq!(
        claim()
            .expect_err("actual generation must remain leased")
            .code,
        "ARTIFACT_GENERATION_BUSY"
    );
    for source in clone.sources().values() {
        assert_eq!(
            cognivium_common::Digest::blake3(&std::fs::read(&source.source).unwrap()),
            *source.expected_digest.as_ref().unwrap()
        );
    }
    drop(clone);
    assert_eq!(parent.usage().used, before);
    drop(claim().unwrap());
}

#[test]
fn backup_rejects_denied_missing_and_corrupt_some_files_without_repairing_source() {
    let _physical = physical();
    for case in 0..3 {
        let f = prepared(false, None);
        let directory = tempfile::tempdir().unwrap();
        let output = directory.path().join("backup");
        let head = f.db.commit_seq().unwrap();
        if case == 0 {
            f.provider.deny_index_decrypt.store(true, Ordering::SeqCst);
        } else {
            let generations = f.config.data_dir.join("index-artifacts/generations");
            fn payload(path: &std::path::Path) -> Option<std::path::PathBuf> {
                for entry in std::fs::read_dir(path).unwrap() {
                    let path = entry.unwrap().path();
                    if path.is_dir() {
                        if let Some(p) = payload(&path) {
                            return Some(p);
                        }
                    } else if path.file_name().unwrap() == "schedule.data" {
                        return Some(path);
                    }
                }
                None
            }
            let path = payload(&generations).unwrap();
            if case == 1 {
                std::fs::remove_file(path).unwrap();
            } else {
                use std::os::unix::fs::PermissionsExt;
                let original = std::fs::metadata(&path).unwrap().permissions();
                let mut bytes = std::fs::read(&path).unwrap();
                *bytes.last_mut().unwrap() ^= 1;
                std::fs::set_permissions(
                    &path,
                    std::fs::Permissions::from_mode(original.mode() | 0o200),
                )
                .unwrap();
                std::fs::write(&path, bytes).unwrap();
                std::fs::set_permissions(path, original).unwrap();
            }
        }
        let before = super::key_audit::tree(&f.config.data_dir);
        let error = f.db.backup(&output).unwrap_err();
        assert!(
            matches!(error, Error::Corruption { .. }),
            "case {case}: {error:?}"
        );
        assert!(!output.exists());
        assert_eq!(f.db.commit_seq().unwrap(), head);
        assert_eq!(super::key_audit::tree(&f.config.data_dir), before);
    }
}
