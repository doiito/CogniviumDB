#![cfg(feature = "fault-injection")]
use cognivium_backup_local::{
    BackupLimits, FaultAction, FaultController, FaultPoint, MANIFEST, verify,
};
use cognivium_testkit::process::run;
use cogniviumdb::{Database, DatabaseConfig, model::ResourceWriteRequest};
use serde_json::json;
use std::{path::Path, process::Command, sync::Mutex};

// These tests share one harness process. A sibling fork may briefly inherit an
// unrelated database lock before exec closes CLOEXEC descriptors, so process
// spawning and in-process lock assertions must not overlap.
static PROCESS_TEST_LOCK: Mutex<()> = Mutex::new(());

fn serial_process_test() -> std::sync::MutexGuard<'static, ()> {
    PROCESS_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn add(db: &Database, ordinal: usize) {
    let request: ResourceWriteRequest = serde_json::from_value(json!({
        "id":format!("resource-{ordinal}"),
        "payload":{"kind":"resource","iri":format!("urn:resource-{ordinal}"),"scope":"test"}
    }))
    .unwrap();
    assert_eq!(
        db.upsert_resource("tenant", &format!("key-{ordinal}"), &request)
            .unwrap()
            .commit_seq,
        ordinal as u64
    );
}
fn seed(source: &Path) {
    let db = Database::open(DatabaseConfig::new(source)).unwrap();
    add(&db, 1);
    db.checkpoint().unwrap();
    add(&db, 2);
}
fn published(point: FaultPoint) -> bool {
    matches!(
        point,
        FaultPoint::ManifestRenamed | FaultPoint::RootSynced | FaultPoint::ParentSynced
    )
}

#[test]
fn backup_independent_exit_at_each_publication_boundary_keeps_source_recoverable() {
    let _serial = serial_process_test();
    for (point, occurrence) in FaultPoint::ALL
        .into_iter()
        .map(|p| (p, 1))
        .chain(FaultPoint::REPEATABLE.into_iter().map(|p| (p, 2)))
    {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        let output = root.path().join("backup");
        seed(&source);
        let value = serde_json::to_value(point).unwrap();
        let status = run(Command::new(env!("CARGO_BIN_EXE_cognivium-backup-probe"))
            .arg("--source")
            .arg(&source)
            .arg("--output")
            .arg(&output)
            .args([
                "--point",
                value.as_str().unwrap(),
                "--occurrence",
                &occurrence.to_string(),
            ]))
        .unwrap();
        assert_eq!(status.code(), Some(86), "{point:?}");
        assert_eq!(output.join(MANIFEST).exists(), published(point));
        assert_eq!(
            verify(&output, &BackupLimits::default()).is_ok(),
            published(point)
        );
        if published(point) {
            let backup = Database::open(DatabaseConfig::new(&output)).unwrap();
            assert_eq!(backup.verify().unwrap().commit_seq, 2);
        }
        let db = Database::open(DatabaseConfig::new(&source)).unwrap();
        assert_eq!(db.verify().unwrap().commit_seq, 2);
        add(&db, 3);
        let retry = root.path().join("fresh-backup");
        assert_eq!(db.backup(&retry).unwrap().commit_seq, 3);
        assert!(verify(&retry, &BackupLimits::default()).is_ok());
    }
}

#[test]
fn backup_errors_and_unwind_do_not_poison_source_locks_or_revoke_prior_commits() {
    let _serial = serial_process_test();
    for point in FaultPoint::ALL {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let root = tempfile::tempdir().unwrap();
            let source = root.path().join("source");
            seed(&source);
            let db = Database::open(DatabaseConfig::new(&source)).unwrap();
            let controller = FaultController::default();
            controller.arm(point, 1, action).unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                db.backup_with_faults(&root.path().join("backup"), controller.clone())
            }));
            assert!(result.is_err() || result.unwrap().is_err());
            assert!(controller.was_triggered());
            assert!(db.is_ready());
            assert_eq!(db.verify().unwrap().commit_seq, 2);
            add(&db, 3);
            assert_eq!(
                db.backup(&root.path().join("new-target"))
                    .unwrap()
                    .commit_seq,
                3
            );
        }
    }
}
