//! Actual public reclaim hooks, exact authenticated generations and retries.
use super::*;
use std::panic::{AssertUnwindSafe, catch_unwind};

fn verify_versions(storage: &LocalStorage, head: u64) {
    let id = batch(1).mutations.remove(0).resource_id;
    assert_eq!(storage.head().unwrap(), CommitSeq(head));
    for value in 1..=head {
        assert_eq!(
            storage
                .snapshot(CommitSeq(value))
                .unwrap()
                .get(&id)
                .unwrap(),
            Some(vec![value as u8; 8])
        );
    }
}

fn scenario(
    entry: ReclaimEntry,
    point: StorageFaultPoint,
    occurrence: usize,
    advance: u64,
    action: FaultAction,
) {
    let root = Root::new();
    let config = entry.config();
    let resources = StorageResources::isolated(&config).unwrap();
    let account = resources.metadata_memory().clone();
    let baseline = account.usage().used;
    let provider = Arc::new(PausedProvider::new());
    let storage = super::origins::open_shared(root.path(), &config, resources, provider.clone());
    assert_eq!(storage.compact_delta().unwrap(), 1);
    if entry == ReclaimEntry::AfterCommit {
        commit(&storage, &batch(5), 5);
    }
    let prior_generation = storage.read_state().unwrap().file_view.manifest.generation;
    let retained = storage.snapshot(CommitSeq(1)).unwrap();
    storage
        .publication_hooks
        .controller
        .arm(point, occurrence, action)
        .unwrap();
    let result = catch_unwind(AssertUnwindSafe(|| match entry {
        ReclaimEntry::Explicit => storage.reclaim_storage().map(|_| ()),
        ReclaimEntry::AfterCommit => storage.finish_encrypted_commit_maintenance(),
    }));
    assert!(
        storage.publication_hooks.controller.was_triggered(),
        "unreached {point:?}/{occurrence}"
    );
    if matches!(action, FaultAction::Panic) {
        assert!(result.is_err());
    } else if entry == ReclaimEntry::Explicit {
        assert_eq!(result.unwrap().unwrap_err().code, "INJECTED_IO_ERROR");
    } else {
        result.unwrap().unwrap();
        assert_eq!(
            storage.read_state().unwrap().last_error_code.as_deref(),
            Some("INJECTED_IO_ERROR")
        );
    }
    assert!(!storage.is_write_healthy());
    assert!(storage.publication_status().recovery_required);
    let id = batch(1).mutations.remove(0).resource_id;
    assert_eq!(retained.get(&id).unwrap(), Some(vec![1; 8]));
    drop(retained);
    drop(storage);
    assert_eq!(account.usage().used, baseline);
    let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(
        readonly.read_state().unwrap().file_view.manifest.generation,
        prior_generation + advance,
        "selected generation {point:?}/{occurrence}"
    );
    verify_versions(&readonly, 4);
    let receipt = || CommitReceipt {
        commit_seq: CommitSeq(5),
        durable_lsn: 5,
    };
    if entry == ReclaimEntry::AfterCommit {
        readonly
            .replay_read_only_verified(&batch(5), receipt())
            .unwrap();
        verify_versions(&readonly, 5);
    }
    drop(readonly);
    let writable = LocalStorage::open_existing_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider,
        trusted_root(),
    )
    .unwrap();
    if entry == ReclaimEntry::AfterCommit {
        writable
            .replay_encrypted_writable_verified(&batch(5), receipt())
            .unwrap();
    }
    writable
        .finish_encrypted_writable_replay_verified(CommitSeq(entry.logical_head()))
        .unwrap();
    verify_versions(&writable, entry.logical_head());
    match entry {
        ReclaimEntry::Explicit => {
            assert_eq!(writable.reclaim_storage().unwrap().retired_pending, 0)
        }
        ReclaimEntry::AfterCommit => {
            commit(&writable, &batch(6), 6);
            writable.finish_encrypted_commit_maintenance().unwrap();
            assert_eq!(writable.maintenance_snapshot().unwrap().retired_pending, 0);
            verify_versions(&writable, 6);
        }
    }
    assert!(writable.is_write_healthy());
    assert!(
        writable
            .lock_encrypted_runtime()
            .unwrap()
            .manifest
            .retired
            .is_empty()
    );
    eprintln!(
        "reclaim-boundary entry={entry:?} point={point:?} occurrence={occurrence} action={action:?} selected_advance={advance} verified_retry=true"
    );
}

#[test]
fn all_three_reclaim_control_phases_error_and_unwind_reopen_exact_heads_and_retry() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    control_faults(ReclaimEntry::Explicit);
}

#[test]
fn ordinary_reclaim_control_faults_reopen_exact_generation_and_replay_tail() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    control_faults(ReclaimEntry::AfterCommit);
}

fn control_faults(entry: ReclaimEntry) {
    for phase in 1..=3 {
        for point in [
            StorageFaultPoint::EncryptedReclaimSlotFileSynced,
            StorageFaultPoint::EncryptedReclaimSlotReplaced,
            StorageFaultPoint::EncryptedReclaimSlotDirectorySynced,
            StorageFaultPoint::EncryptedReclaimHeadFileSynced,
            StorageFaultPoint::EncryptedReclaimHeadReplaced,
            StorageFaultPoint::EncryptedReclaimHeadDirectorySynced,
        ] {
            let selected = matches!(
                point,
                StorageFaultPoint::EncryptedReclaimHeadReplaced
                    | StorageFaultPoint::EncryptedReclaimHeadDirectorySynced
            );
            for action in [FaultAction::Error, FaultAction::Panic] {
                scenario(
                    entry,
                    point,
                    phase,
                    (phase - 1) as u64 + u64::from(selected),
                    action,
                );
            }
        }
    }
}

#[test]
fn actual_move_sync_unlink_and_ack_error_and_unwind_keep_payloads_and_resume() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    namespace_faults(ReclaimEntry::Explicit);
}

#[test]
fn ordinary_reclaim_namespace_and_install_faults_reopen_and_retry() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    namespace_faults(ReclaimEntry::AfterCommit);
}

fn namespace_faults(entry: ReclaimEntry) {
    for (point, advance) in [
        (StorageFaultPoint::EncryptedReclaimIntentPublished, 1),
        (StorageFaultPoint::EncryptedReclaimMoved, 1),
        (StorageFaultPoint::EncryptedReclaimMoveDirectorySynced, 1),
        (StorageFaultPoint::EncryptedReclaimQuarantined, 2),
        (StorageFaultPoint::EncryptedReclaimPurged, 2),
        (StorageFaultPoint::EncryptedReclaimDeleteDirectorySynced, 2),
        (StorageFaultPoint::EncryptedReclaimAcknowledged, 3),
        (StorageFaultPoint::BeforeInstall, 3),
        (StorageFaultPoint::Installed, 3),
    ] {
        for action in [FaultAction::Error, FaultAction::Panic] {
            scenario(entry, point, 1, advance, action);
        }
    }
}
