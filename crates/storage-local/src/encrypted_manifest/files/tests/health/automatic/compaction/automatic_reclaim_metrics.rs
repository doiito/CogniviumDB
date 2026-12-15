//! Compare owner-lifetime counters to the actual encrypted files.
use super::continuous_support::Fixture;
use super::*;
use std::collections::BTreeMap;

fn inputs(f: &Fixture) -> BTreeMap<String, u64> {
    let dir = f.root.path().join("base");
    let inputs: BTreeMap<_, _> = f
        .storage
        .read_state()
        .unwrap()
        .file_view
        .manifest
        .runs
        .iter()
        .map(|run| {
            (
                run.file.name.clone(),
                fs::metadata(dir.join(&run.file.name)).unwrap().len(),
            )
        })
        .collect();
    assert_eq!(inputs.len(), 4);
    inputs
}

fn verify_files(f: &Fixture, inputs: &BTreeMap<String, u64>, expected_removed: usize, skips: u64) {
    let dir = f.root.path().join("base");
    let mut moved = 0;
    let mut moved_bytes = 0;
    let mut purged = 0;
    let mut purged_bytes = 0;
    let names: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    for (name, bytes) in inputs {
        if !dir.join(name).exists() {
            moved += 1;
            moved_bytes += bytes;
            if !names
                .iter()
                .any(|p| p.starts_with(".retired-") && p.ends_with(name))
            {
                purged += 1;
                purged_bytes += bytes;
            }
        }
    }
    let m = f.storage.encrypted_operational_snapshot().unwrap();
    if f.storage.is_write_healthy() {
        let audit = f.storage.maintenance_snapshot().unwrap();
        assert_eq!(
            (
                audit.lease_skips_total,
                audit.quarantined_files_total,
                audit.quarantined_bytes_total,
                audit.purged_files_total,
                audit.purged_bytes_total
            ),
            (
                m.lease_skips_total,
                m.quarantined_files_total,
                m.quarantined_bytes_total,
                m.purged_files_total,
                m.purged_bytes_total
            )
        );
    } else {
        assert_eq!(
            f.storage.maintenance_snapshot().unwrap_err().code,
            "STORAGE_RECOVERY_REQUIRED"
        );
    }
    assert_eq!(purged as usize, expected_removed);
    assert_eq!(m.lease_skips_total, skips);
    assert_eq!(
        (m.quarantined_files_total, m.quarantined_bytes_total),
        (moved, moved_bytes)
    );
    assert_eq!(
        (m.purged_files_total, m.purged_bytes_total),
        (purged, purged_bytes)
    );
}

#[test]
fn maintenance_counters_follow_skips_renames_unlinks_and_no_work() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let f = Fixture::with_config(LocalStorageConfig {
        max_purge_files: 2,
        ..Default::default()
    });
    let files = inputs(&f);
    let pinned = f.storage.snapshot(CommitSeq(1)).unwrap();
    assert_eq!(f.storage.compact_delta().unwrap(), 1);
    commit(&f.storage, &batch(5), 5);
    f.storage.finish_encrypted_commit_maintenance().unwrap();
    verify_files(&f, &files, 0, 4);
    drop(pinned);
    commit(&f.storage, &batch(6), 6);
    f.storage.finish_encrypted_commit_maintenance().unwrap();
    verify_files(&f, &files, 2, 4);
    assert_eq!(f.storage.reclaim_storage().unwrap().purged_files, 2);
    verify_files(&f, &files, 4, 4);
    assert_eq!(f.storage.reclaim_storage().unwrap().purged_files, 0);
    verify_files(&f, &files, 4, 4);
}

#[test]
fn physical_counters_include_completed_namespace_changes_on_publication_error() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for (point, purged) in [
        (StorageFaultPoint::EncryptedReclaimMoved, 0),
        (StorageFaultPoint::EncryptedReclaimPurged, 1),
    ] {
        let f = Fixture::with_config(LocalStorageConfig::default());
        let files = inputs(&f);
        assert_eq!(f.storage.compact_delta().unwrap(), 1);
        commit(&f.storage, &batch(5), 5);
        f.storage
            .publication_hooks
            .controller
            .arm(point, 1, FaultAction::Error)
            .unwrap();
        f.storage.finish_encrypted_commit_maintenance().unwrap();
        assert!(f.storage.publication_hooks.controller.was_triggered());
        assert!(f.storage.publication_status().recovery_required);
        verify_files(&f, &files, purged, 0);
    }
}
