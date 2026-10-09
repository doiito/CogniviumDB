use std::fs;
#[cfg(feature = "fault-injection")]
use std::panic::{AssertUnwindSafe, catch_unwind};

#[cfg(feature = "fault-injection")]
use cognivium_index_artifact_local::ReclamationFaultPoint;
#[cfg(feature = "fault-injection")]
use cognivium_testkit::fault::FaultAction;

use super::*;

fn fixture() -> (tempfile::TempDir, Database) {
    let root = tempfile::tempdir().unwrap();
    let mut config = test_config::bounded_database_fixture(root.path());
    config.artifact_purge.enabled = true;
    config.artifact_purge.window_candidates = 1;
    config.artifact_purge.batch_limit = 2;
    let db = Database::open(config).unwrap();
    (root, db)
}

fn tree(db: &Database, id: u64, age: u64) -> PathBuf {
    let path = db
        .config
        .data_dir
        .join("index-artifacts/quarantine")
        .join(format!(
            "q-{}-g-{id:020}-{}-t-{age:020}",
            "a".repeat(64),
            "b".repeat(16)
        ));
    fs::create_dir(&path).unwrap();
    fs::write(path.join("data"), b"bytes").unwrap();
    path
}

fn finish(db: &Database) -> ArtifactSweepProgress {
    for _ in 0..10_000 {
        if let Some(progress) = db.run_artifact_purge_window().unwrap()
            && progress.complete
        {
            return progress;
        }
    }
    panic!("maintenance windows did not finish");
}

#[test]
fn all_config_bounds_reject_before_any_database_filesystem_creation() {
    let root = tempfile::tempdir().unwrap();
    for change in 0..8 {
        let path = root.path().join(format!("invalid-{change}"));
        let mut config = test_config::bounded_database_fixture(&path);
        match change {
            0 => config.artifact_purge.grace_seconds = 3599,
            1 => config.artifact_purge.grace_seconds = 31_536_001,
            2 => config.artifact_purge.window_candidates = 0,
            3 => config.artifact_purge.window_candidates = 65_537,
            4 => config.artifact_purge.batch_limit = 0,
            5 => config.artifact_purge.batch_limit = 4097,
            6 => config.artifact_purge.cycle_interval_millis = 999,
            7 => config.artifact_purge.cycle_interval_millis = 86_400_001,
            _ => unreachable!(),
        }
        assert!(matches!(
            Database::open(config),
            Err(Error::InvalidInput(_))
        ));
        assert!(!path.exists());
    }
    for grace_seconds in [3600, 31_536_000] {
        for window_candidates in [1, 65_536] {
            for batch_limit in [1, 4096] {
                for cycle_interval_millis in [1000, 86_400_000] {
                    assert!(
                        ArtifactPurgeConfig {
                            enabled: true,
                            grace_seconds,
                            window_candidates,
                            batch_limit,
                            cycle_interval_millis
                        }
                        .validate()
                        .is_ok()
                    );
                }
            }
        }
    }
}

#[test]
fn disabled_policy_does_not_create_an_owner_charge_or_filesystem_work() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let path = tree(&db, 1, 100);
    let before = db.resource_governor.device_io().snapshot();
    let used = db.artifact_store.load_memory_budget().usage().used;
    assert!(db.run_artifact_purge_window().unwrap().is_none());
    assert!(db.artifact_purge.lock().unwrap().owner.is_none());
    assert_eq!(db.artifact_store.load_memory_budget().usage().used, used);
    assert_eq!(db.resource_governor.device_io().snapshot(), before);
    assert_eq!(fs::read(path.join("data")).unwrap(), b"bytes");
}

#[test]
fn empty_rebuild_queue_drives_retained_windows_and_credits_each_receipt_once() {
    let (_root, db) = fixture();
    let paths = (1..=20).map(|id| tree(&db, id, 100)).collect::<Vec<_>>();
    let before = db.metrics().unwrap();
    assert!(db.rebuild_queue.lock().unwrap().is_empty());
    for _ in 0..5000 {
        let response = db.run_index_maintenance("system").unwrap();
        assert!(!response.attempted && response.success);
        if db.artifact_purge.lock().unwrap().owner.is_none() {
            break;
        }
    }
    assert!(paths.iter().all(|path| !path.exists()));
    let after = db.metrics().unwrap();
    assert_eq!(after.commit_seq, before.commit_seq);
    assert_eq!(
        after.index_quarantine_purged_total,
        before.index_quarantine_purged_total + 20
    );
    assert_eq!(
        after.index_quarantine_purged_bytes_total,
        before.index_quarantine_purged_bytes_total + 100
    );
    assert_eq!(db.artifact_store.load_memory_budget().usage().used, 0);
    let before = db.resource_governor.device_io().snapshot();
    assert!(
        db.run_artifact_purge_window().unwrap().is_none(),
        "cooldown performs no root scan"
    );
    assert_eq!(db.resource_governor.device_io().snapshot(), before);
    let after = db.metrics().unwrap();
    assert_eq!(after.index_quarantine_purged_total, 20);
    assert_eq!(after.index_quarantine_purged_bytes_total, 100);
}

#[test]
fn default_year_grace_preserves_recent_quarantine_then_explicit_policy_can_shorten_it() {
    let (_root, mut db) = fixture();
    let age = u64::try_from(now_millis()).unwrap() - 2 * 86_400_000;
    let recent = tree(&db, 1, age);
    let old = tree(&db, 2, 100);
    let complete = finish(&db);
    assert_eq!(
        (complete.report.purged, complete.report.purged_bytes),
        (1, 5)
    );
    assert!(!old.exists() && recent.exists());
    db.config.artifact_purge.grace_seconds = 3600;
    db.artifact_purge.lock().unwrap().next_cycle = None;
    let complete = finish(&db);
    assert_eq!(complete.report.purged, 1);
    assert!(!recent.exists());
    assert_eq!(db.metrics().unwrap().index_quarantine_purged_total, 2);
}

#[test]
fn real_maintenance_keeps_a_partial_tree_exclusive_until_its_exact_receipt() {
    let (_root, db) = fixture();
    let paths = [tree(&db, 1, 100), tree(&db, 2, 100)];
    let mut observed = false;
    for _ in 0..2000 {
        db.run_index_maintenance("system").unwrap();
        if let Some(path) = paths
            .iter()
            .find(|path| path.is_dir() && !path.join("data").exists())
        {
            let file = fs::File::open(path).unwrap();
            assert!(matches!(
                file.try_lock_shared(),
                Err(fs::TryLockError::WouldBlock)
            ));
            assert!(matches!(file.try_lock(), Err(fs::TryLockError::WouldBlock)));
            assert_eq!(db.metrics().unwrap().commit_seq, 0);
            observed = true;
            break;
        }
    }
    assert!(
        observed,
        "maintenance must expose an actual retained partial window"
    );
    for _ in 0..2000 {
        db.run_index_maintenance("system").unwrap();
        if db.artifact_purge.lock().unwrap().owner.is_none() {
            break;
        }
    }
    assert!(paths.iter().all(|path| !path.exists()));
    let metrics = db.metrics().unwrap();
    assert_eq!(
        (
            metrics.index_quarantine_purged_total,
            metrics.index_quarantine_purged_bytes_total
        ),
        (2, 10)
    );
    assert_eq!(metrics.commit_seq, 0);
    assert_eq!(db.artifact_store.load_memory_budget().usage().used, 0);
}

#[test]
fn permissions_readonly_and_private_busy_are_not_bypassed() {
    let (root, db) = fixture();
    let path = tree(&db, 1, 100);
    assert!(matches!(
        db.run_index_maintenance("tenant"),
        Err(Error::Forbidden)
    ));
    let guard = db.artifact_purge.lock().unwrap();
    assert!(
        db.run_artifact_purge_window()
            .unwrap_err()
            .to_string()
            .contains("ARTIFACT_PURGE_BUSY")
    );
    assert!(path.join("data").is_file());
    drop(guard);
    drop(db);
    let mut config = test_config::bounded_database_fixture(root.path());
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    config.artifact_purge.enabled = true;
    let readonly = Database::open(config).unwrap();
    assert!(readonly.run_index_maintenance("system").is_err());
    assert!(readonly.artifact_purge.lock().unwrap().owner.is_none());
    assert!(path.join("data").is_file());
}

#[test]
#[cfg(feature = "fault-injection")]
fn actual_purge_sync_error_retains_owner_uses_backoff_and_retries_without_double_bytes() {
    let (_root, db) = fixture();
    tree(&db, 1, 100);
    db.artifact_store
        .reclamation_faults()
        .arm(
            ReclamationFaultPoint::BeforeQuarantineSync,
            1,
            FaultAction::Error,
        )
        .unwrap();
    let error = loop {
        match db.run_artifact_purge_window() {
            Ok(Some(progress)) => assert!(!progress.complete),
            Ok(None) => panic!("unexpected cooldown before original error"),
            Err(error) => break error,
        }
    };
    assert!(error.to_string().contains("ARTIFACT_IO"));
    assert!(db.artifact_purge.lock().unwrap().owner.is_some());
    assert_eq!(db.metrics().unwrap().index_quarantine_purged_total, 0);
    let before = db.resource_governor.device_io().snapshot();
    assert!(db.run_artifact_purge_window().unwrap().is_none());
    assert_eq!(db.resource_governor.device_io().snapshot(), before);
    db.artifact_purge.lock().unwrap().next_cycle = None;
    let complete = finish(&db);
    assert_eq!(
        (complete.report.purged, complete.report.purged_bytes),
        (1, 5)
    );
    let after = db.metrics().unwrap();
    assert_eq!(
        (
            after.index_quarantine_purged_total,
            after.index_quarantine_purged_bytes_total
        ),
        (1, 5)
    );
    assert_eq!(after.index_artifact_physical_pending_total, 1);
    assert_eq!(db.artifact_store.load_memory_budget().usage().used, 0);
}

#[test]
#[cfg(feature = "fault-injection")]
fn worker_unwind_recovers_only_cursor_poison_and_finishes_the_original_barrier() {
    let (_root, db) = fixture();
    tree(&db, 1, 100);
    db.artifact_store
        .reclamation_faults()
        .arm(
            ReclamationFaultPoint::QuarantineSynced,
            1,
            FaultAction::Panic,
        )
        .unwrap();
    let unwind = loop {
        match catch_unwind(AssertUnwindSafe(|| db.run_artifact_purge_window())) {
            Ok(result) => assert!(!result.unwrap().unwrap().complete),
            Err(unwind) => break unwind,
        }
    };
    drop(unwind);
    assert!(db.artifact_purge.is_poisoned());
    assert!(db.is_ready());
    assert_eq!(db.metrics().unwrap().index_quarantine_purged_total, 0);
    let complete = finish(&db);
    assert_eq!(
        (complete.report.purged, complete.report.purged_bytes),
        (1, 5)
    );
    assert!(!db.artifact_purge.is_poisoned());
    assert_eq!(db.metrics().unwrap().index_quarantine_purged_bytes_total, 5);
    assert_eq!(db.artifact_store.load_memory_budget().usage().used, 0);
}
