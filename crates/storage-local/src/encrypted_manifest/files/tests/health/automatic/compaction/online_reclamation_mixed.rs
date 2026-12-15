//! Actual mixed debt, owned cursor handoff, physical byte caps and backup FDs.
use super::*;
use crate::encrypted_manifest::retired::{RetirementPhase, RetirementRecord};
use cognivium_common::{Deadline, ResourceBudget, SharedResourceBudget};
use cognivium_storage_api::GovernedIdRangeRequest;
use std::collections::BTreeMap;

fn catalog(storage: &LocalStorage) -> Vec<RetirementRecord> {
    storage
        .lock_encrypted_runtime()
        .unwrap()
        .manifest
        .retired
        .iter()
        .cloned()
        .collect()
}

fn quarantine(root: &Path, record: &RetirementRecord) -> std::path::PathBuf {
    root.join("base").join(format!(
        ".retired-{:020}-{}",
        record.retired_generation, record.name
    ))
}

fn phases(storage: &LocalStorage) -> BTreeMap<String, RetirementPhase> {
    catalog(storage)
        .into_iter()
        .map(|r| (r.name, r.phase))
        .collect()
}

fn namespace(root: &Path) -> BTreeMap<std::ffi::OsString, Vec<u8>> {
    super::guards::names(root)
        .into_iter()
        .map(|name| {
            let bytes = fs::read(root.join("base").join(&name)).unwrap();
            (name, bytes)
        })
        .collect()
}

fn coalescing_pair(storage: &LocalStorage) -> CommitSeq {
    let state = storage.read_state().unwrap();
    let view = &state.file_view;
    assert_eq!(view.range_sources.peak, 5);
    let plan = crate::source_policy::select_scoped(
        &view.runs,
        view.range_sources,
        &storage.config,
        &view.coverage,
    )
    .unwrap()
    .plan
    .unwrap();
    assert_eq!(plan.kind, crate::source_policy::MergeKind::Coalesce);
    assert_eq!(plan.end - plan.start, 2);
    view.runs[plan.start].coverage_start()
}

#[test]
fn cursor_leases_only_its_generation_while_missing_and_quarantined_debt_progresses() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        max_purge_files: 1,
        ..Default::default()
    };
    let resources = StorageResources::isolated(&config).unwrap();
    let account = resources.metadata_memory().clone();
    let baseline = account.usage().used;
    let provider = Arc::new(PausedProvider::new());
    let storage = super::origins::open_shared(root.path(), &config, resources, provider);
    assert_eq!(storage.compact_delta().unwrap(), 1);
    let first = storage.reclaim_storage().unwrap();
    assert_eq!(
        (
            first.quarantined_files,
            first.purged_files,
            first.retired_pending
        ),
        (4, 1, 3)
    );
    let old = catalog(&storage);
    assert_eq!(old.len(), 3);
    for value in 5..=8 {
        publish(&storage, value);
        assert!(storage.flush_delta().unwrap());
    }
    let work = SharedResourceBudget::new(
        ResourceBudget::new(10_000, 8 * 1024 * 1024, Deadline::unbounded()),
        &account,
    )
    .unwrap();
    let request = GovernedIdRangeRequest {
        lower_inclusive: ResourceId::parse("a").unwrap(),
        upper_exclusive: ResourceId::parse("z").unwrap(),
        after: None,
        max_rows: 1,
        max_scanned_ids: 1,
        max_materialized_bytes: 1024 * 1024,
        max_row_payload_bytes: None,
        work: work.clone(),
        memory: account.clone(),
        observer: None,
    };
    let snapshot_seq = coalescing_pair(&storage);
    let expected_row = vec![u8::try_from(snapshot_seq.0).unwrap(); 8];
    let snapshot = storage.snapshot(snapshot_seq).unwrap();
    let mut cursor = snapshot.open_governed_id_range(&request).unwrap();
    drop(snapshot);
    drop(request);
    assert_eq!(storage.compact_delta().unwrap(), 1);
    assert_eq!(catalog(&storage).len(), 5);
    // A legal already-deleted/unconfirmed object must not consume purge quota.
    fs::remove_file(quarantine(root.path(), &old[0])).unwrap();
    fs::File::open(root.path().join("base"))
        .unwrap()
        .sync_all()
        .unwrap();
    let partial = storage.reclaim_storage().unwrap();
    assert_eq!(
        (
            partial.quarantined_files,
            partial.purged_files,
            partial.leased_skipped,
            partial.retired_pending
        ),
        (0, 1, 2, 3)
    );
    let retained = catalog(&storage);
    assert_eq!(
        retained
            .iter()
            .filter(|r| r.phase == RetirementPhase::Published)
            .count(),
        2
    );
    assert_eq!(
        retained
            .iter()
            .filter(|r| matches!(r.phase, RetirementPhase::Quarantined { .. }))
            .count(),
        1
    );
    let page = cursor.next_page().unwrap().unwrap();
    assert_eq!(page.rows().len(), 1);
    assert_eq!(page.rows()[0].payload, expected_row);
    assert!(cursor.next_page().unwrap().is_none());
    // The exhausted cursor object and owned page remain live, but no source pin.
    let unpinned = storage.reclaim_storage().unwrap();
    assert_eq!(
        (
            unpinned.quarantined_files,
            unpinned.purged_files,
            unpinned.leased_skipped,
            unpinned.retired_pending
        ),
        (2, 1, 0, 2)
    );
    for remaining in (0..2).rev() {
        let report = storage.reclaim_storage().unwrap();
        assert_eq!(
            (
                report.quarantined_files,
                report.purged_files,
                report.retired_pending
            ),
            (0, 1, remaining)
        );
    }
    assert_eq!(page.rows()[0].payload, expected_row);
    assert_eq!(storage.head().unwrap(), CommitSeq(8));
    assert!(storage.is_write_healthy());
    eprintln!(
        "reclaim-mixed-cursor writes=8 coalesce=2 leased=2 missing_ack=1 independent_purge=1 eof_unpinned=true debt=0 retired_version_read=true page_read=true"
    );
    drop(page);
    drop(cursor);
    drop(work);
    drop(storage);
    assert_eq!(account.usage().used, baseline);
}

#[test]
fn exact_physical_purge_byte_cap_deletes_one_and_one_byte_less_deletes_none() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for exact in [false, true] {
        let root = Root::new();
        let fixture = LocalStorageConfig {
            freeze_rows: 1,
            max_purge_bytes: 1,
            ..Default::default()
        };
        let provider = Arc::new(PausedProvider::new());
        write_root(root.path());
        let storage = LocalStorage::initialize_empty_encrypted_writable_with_resources(
            root.path(),
            fixture.clone(),
            StorageResources::isolated(&fixture).unwrap(),
            provider.clone(),
            trusted_root(),
        )
        .unwrap();
        storage
            .finish_encrypted_writable_replay_verified(CommitSeq(0))
            .unwrap();
        for value in 1..=4 {
            let mut changes = batch(value);
            changes.mutations[0].payload = vec![value; (5 - usize::from(value)) * 1024];
            commit(&storage, &changes, value);
            assert!(storage.flush_delta().unwrap());
        }
        assert_eq!(storage.compact_delta().unwrap(), 1);
        let seeded = storage.reclaim_storage().unwrap();
        assert_eq!(
            (
                seeded.quarantined_files,
                seeded.purged_files,
                seeded.retired_pending
            ),
            (4, 0, 4)
        );
        let records = catalog(&storage);
        let minimum = records
            .iter()
            .map(|r| r.physical.physical_bytes)
            .min()
            .unwrap();
        assert!(records.iter().any(|r| r.physical.physical_bytes > minimum));
        let original = records
            .iter()
            .map(|r| {
                (
                    r.name.clone(),
                    fs::read(quarantine(root.path(), r)).unwrap(),
                )
            })
            .collect::<BTreeMap<_, _>>();
        drop(storage);
        let config = LocalStorageConfig {
            max_purge_bytes: minimum - u64::from(!exact),
            ..fixture
        };
        config.validate().unwrap();
        let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
            root.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
            provider.as_ref(),
            trusted_root(),
        )
        .unwrap();
        assert_eq!(readonly.maintenance_snapshot().unwrap().retired_pending, 4);
        drop(readonly);
        let writable = LocalStorage::open_existing_encrypted_writable_with_resources(
            root.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
            provider.clone(),
            trusted_root(),
        )
        .unwrap();
        writable
            .finish_encrypted_writable_replay_verified(CommitSeq(4))
            .unwrap();
        assert!(records.iter().all(|r| quarantine(root.path(), r).is_file()));
        let calls = provider.calls.load(Ordering::SeqCst);
        let report = writable.reclaim_storage().unwrap();
        assert_eq!(report.quarantined_files, 0);
        assert_eq!(report.purged_files, usize::from(exact));
        assert_eq!(report.purged_bytes, if exact { minimum } else { 0 });
        assert_eq!(report.retired_pending, 4 - usize::from(exact));
        let removed = records
            .iter()
            .filter(|r| !quarantine(root.path(), r).exists())
            .collect::<Vec<_>>();
        assert_eq!(removed.len(), usize::from(exact));
        if exact {
            assert_eq!(removed[0].physical.physical_bytes, minimum);
        } else {
            assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
        }
        for record in &records {
            let path = quarantine(root.path(), record);
            if path.exists() {
                assert_eq!(fs::read(path).unwrap(), original[&record.name]);
            }
        }
        let id = batch(1).mutations.remove(0).resource_id;
        for value in 1..=4 {
            assert_eq!(
                writable
                    .snapshot(CommitSeq(u64::from(value)))
                    .unwrap()
                    .get(&id)
                    .unwrap(),
                Some(vec![value; (5 - usize::from(value)) * 1024])
            );
        }
        assert!(writable.is_write_healthy());
        eprintln!(
            "reclaim-exact-bytes exact={exact} cap={} object={minimum} purged={} bytes={} pending={}",
            config.max_purge_bytes,
            report.purged_files,
            report.purged_bytes,
            report.retired_pending
        );
    }
}

#[test]
fn mixed_quarantine_preserves_old_grace_and_original_backup_after_control_replacements() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        quarantine_grace_seconds: 3600,
        ..Default::default()
    };
    let provider = Arc::new(PausedProvider::new());
    let storage = super::origins::open_shared(
        root.path(),
        &config,
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
    );
    assert_eq!(storage.compact_delta().unwrap(), 1);
    assert_eq!(storage.reclaim_storage().unwrap().quarantined_files, 4);
    let old = phases(&storage);
    for value in 5..=8 {
        publish(&storage, value);
        assert!(storage.flush_delta().unwrap());
    }
    coalescing_pair(&storage);
    assert_eq!(storage.compact_delta().unwrap(), 1);
    assert_eq!(
        catalog(&storage)
            .iter()
            .filter(|r| r.phase == RetirementPhase::Published)
            .count(),
        2
    );
    let captured = storage.capture_encrypted_backup_snapshot().unwrap();
    let captured_generation = captured.generation();
    let report = storage.reclaim_storage().unwrap();
    assert_eq!(
        (
            report.quarantined_files,
            report.purged_files,
            report.retired_pending
        ),
        (2, 0, 6)
    );
    let expected = phases(&storage);
    for (name, phase) in &old {
        assert_eq!(&expected[name], phase);
    }
    assert!(
        expected
            .values()
            .all(|p| matches!(p, RetirementPhase::Quarantined { .. }))
    );
    assert_eq!(
        storage.read_state().unwrap().file_view.manifest.generation,
        captured_generation + 2
    );
    let authenticated = captured.authenticate().unwrap();
    assert_eq!(authenticated.generation(), captured_generation);
    assert_eq!(authenticated.durable_head(), CommitSeq(8));
    verify_original_backup(authenticated);
    let bytes = namespace(root.path());
    drop(storage);
    let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert!(readonly.encrypted_runtime.is_none());
    assert_eq!(readonly.maintenance_snapshot().unwrap().retired_pending, 6);
    assert_eq!(readonly.head().unwrap(), CommitSeq(8));
    let id = batch(1).mutations.remove(0).resource_id;
    assert_eq!(
        readonly.snapshot(CommitSeq(8)).unwrap().get(&id).unwrap(),
        Some(vec![8; 8])
    );
    assert!(readonly.reclaim_storage().is_err());
    assert_eq!(namespace(root.path()), bytes);
    drop(readonly);
    let writable = LocalStorage::open_existing_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider,
        trusted_root(),
    )
    .unwrap();
    writable
        .finish_encrypted_writable_replay_verified(CommitSeq(8))
        .unwrap();
    let retry = writable.reclaim_storage().unwrap();
    assert_eq!(
        (
            retry.quarantined_files,
            retry.purged_files,
            retry.retired_pending
        ),
        (0, 0, 6)
    );
    assert_eq!(phases(&writable), expected);
    assert_eq!(namespace(root.path()), bytes);
    assert_eq!(writable.head().unwrap(), CommitSeq(8));
    assert!(writable.is_write_healthy());
    eprintln!(
        "reclaim-mixed-grace writes=8 coalesce=2 old=4 new=2 old_starts_unchanged=true original_backup_authenticated=true readonly_unchanged=true writable_preserved=true"
    );
}
