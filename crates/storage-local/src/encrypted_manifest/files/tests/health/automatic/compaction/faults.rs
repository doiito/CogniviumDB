//! Real compaction publication faults reopen the exact original or new view.
use super::*;
use std::panic::{AssertUnwindSafe, catch_unwind};

fn assert_reopen(
    path: &Path,
    config: LocalStorageConfig,
    provider: Arc<PausedProvider>,
    generation: u64,
) {
    let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
        path,
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(readonly.head().unwrap(), CommitSeq(4));
    assert_eq!(
        readonly.read_state().unwrap().file_view.manifest.generation,
        generation
    );
    let id = batch(1).mutations.remove(0).resource_id;
    for value in 1..=4 {
        assert_eq!(
            readonly
                .snapshot(CommitSeq(u64::from(value)))
                .unwrap()
                .get(&id)
                .unwrap(),
            Some(vec![value; 8])
        );
    }
    drop(readonly);
    let reopened = LocalStorage::open_existing_encrypted_writable_with_resources(
        path,
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider,
        trusted_root(),
    )
    .unwrap();
    reopened
        .finish_encrypted_writable_replay_verified(CommitSeq(4))
        .unwrap();
    assert!(reopened.is_write_healthy());
    assert_eq!(
        reopened.read_state().unwrap().file_view.manifest.generation,
        generation
    );
    assert_eq!(
        reopened.snapshot(CommitSeq(4)).unwrap().get(&id).unwrap(),
        Some(vec![4; 8])
    );
}

#[test]
fn compaction_error_and_unwind_reopen_exact_old_or_new_physical_generation() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for point in [
        StorageFaultPoint::EncryptedRunPrepared,
        StorageFaultPoint::BeforeInstall,
        StorageFaultPoint::Installed,
    ] {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let root = Root::new();
            let provider = Arc::new(PausedProvider::new());
            let config = LocalStorageConfig {
                freeze_rows: 1,
                ..LocalStorageConfig::default()
            };
            let storage = super::origins::open_shared(
                root.path(),
                &config,
                StorageResources::isolated(&config).unwrap(),
                provider.clone(),
            );
            let generation = storage.read_state().unwrap().file_view.manifest.generation;
            let panics = matches!(action, FaultAction::Panic);
            storage
                .publication_hooks
                .controller
                .arm(point, 1, action)
                .unwrap();
            let outcome = catch_unwind(AssertUnwindSafe(|| storage.compact_delta()));
            assert!(storage.publication_hooks.controller.was_triggered());
            if panics {
                assert!(outcome.is_err());
            } else {
                assert_eq!(outcome.unwrap().unwrap_err().code, "INJECTED_IO_ERROR");
            }
            assert!(!storage.is_write_healthy());
            assert!(storage.publication_status().recovery_required);
            // Test-only observation: keep the poison and the live recovery fence.
            let observed_head = storage
                .state
                .read()
                .unwrap_or_else(|poison| poison.into_inner())
                .head;
            assert_eq!(observed_head, CommitSeq(4));
            let successor = !matches!(point, StorageFaultPoint::EncryptedRunPrepared);
            drop(storage);
            assert_reopen(
                root.path(),
                config,
                provider,
                generation + u64::from(successor),
            );
        }
    }
}

#[test]
fn control_error_matrix_reopens_compaction_without_advancing_logical_or_durable_head() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for injected in [
        FaultPoint::SlotFileSynced,
        FaultPoint::SlotReplaced,
        FaultPoint::SlotDirectorySynced,
        FaultPoint::HeadFileSynced,
        FaultPoint::HeadReplaced,
        FaultPoint::HeadDirectorySynced,
    ] {
        let root = Root::new();
        let provider = Arc::new(PausedProvider::new());
        let config = LocalStorageConfig {
            freeze_rows: 1,
            ..LocalStorageConfig::default()
        };
        let storage = super::origins::open_shared(
            root.path(),
            &config,
            StorageResources::isolated(&config).unwrap(),
            provider.clone(),
        );
        let generation = storage.read_state().unwrap().file_view.manifest.generation;
        let hit = std::cell::Cell::new(false);
        let outcome = {
            let _maintenance = storage.lock_maintenance().unwrap();
            let state = storage.read_state().unwrap();
            let view = state.file_view.clone();
            let plan = storage.select_compaction(&state).unwrap().unwrap();
            drop(state);
            storage
                .lock_encrypted_runtime()
                .unwrap()
                .with_owner(&storage, |owner, physical| {
                    let admitted = owner.admit_compaction(physical, &view, plan, None)?;
                    let mut publication = None;
                    let mut prepared = owner.prepare_compaction(admitted, || {
                        publication = Some(storage.publication_fence.begin_io(
                            cognivium_common::publication::PublicationPhase::DataWrite,
                        )?);
                        Ok(())
                    })?;
                    let _publication =
                        publication.expect("creation starts original publication responsibility");
                    owner
                        .publish_prepared_compaction_with_hook(physical, &mut prepared, &|point| {
                            if point == injected {
                                hit.set(true);
                                Err(cognivium_common::StableError::new(
                                    "COMPACTION_CONTROL_TEST_FAULT",
                                    "original control fault",
                                ))
                            } else {
                                Ok(())
                            }
                        })
                        .map(|_| ())
                })
        };
        assert!(hit.get());
        assert_eq!(outcome.unwrap_err().code, "COMPACTION_CONTROL_TEST_FAULT");
        assert!(!storage.is_write_healthy());
        assert_eq!(storage.read_state().unwrap().head, CommitSeq(4));
        let successor = matches!(
            injected,
            FaultPoint::HeadReplaced | FaultPoint::HeadDirectorySynced
        );
        drop(storage);
        assert_reopen(
            root.path(),
            config,
            provider,
            generation + u64::from(successor),
        );
    }
}
