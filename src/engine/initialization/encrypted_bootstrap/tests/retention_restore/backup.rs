//! Existing legal histories, not claims of new public lifecycle writers.
use super::*;
use cognivium_retention_catalog::RetentionLifecycleState;

#[test]
fn existing_some_active_retired_and_failed_histories_backup_and_replay_all_original_files() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    for lifecycle in [
        RetentionLifecycleState::Active,
        RetentionLifecycleState::Retired,
        RetentionLifecycleState::Failed,
    ] {
        let f = seed_for_state(
            lifecycle != RetentionLifecycleState::Failed,
            0,
            None,
            Some(lifecycle),
        );
        let catalog = SharedMemoryBudget::new(512 * 1024 * 1024);
        let mut replayed = replay(&f, &catalog).unwrap();
        let head = replayed.state.commit_seq;
        let expected = replayed.state.catalog.retention_catalog.records().unwrap();
        assert_eq!(expected[0].state, lifecycle);
        let memory = MemoryConsolidationMemory::new_replay(catalog.clone());
        let replay_resources = replay_resources(&f.config, &catalog, &memory);
        let captured = replayed
            .capture_online_backup(
                &f.config,
                &replay_resources,
                None,
                governor(),
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        let target = captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
        let output = target.path().join("backup");
        let manifest = captured
            .publish(&f.config, &replay_resources, &output)
            .unwrap();
        assert_eq!(manifest.commit_seq, head);
        let count = if lifecycle == RetentionLifecycleState::Retired {
            2
        } else {
            1
        };
        assert_eq!(
            manifest
                .files
                .keys()
                .filter(|n| n.starts_with("index-artifacts/"))
                .count(),
            1 + count * 9
        );
        let mut config = f.config.clone();
        config.data_dir = target.path().join("restored");
        EncryptedBootstrap::restore_published_backup_privately(
            &output,
            &config,
            &f.resources,
            f.resources.clone(),
            super::super::replay_resources(&config, &catalog, &memory),
        )
        .unwrap();
        let restored = EncryptedBootstrap::open_nonempty_replayed(
            &config,
            f.resources.clone(),
            super::super::replay_resources(&config, &catalog, &memory),
        )
        .unwrap();
        assert_eq!(restored.state.commit_seq, head);
        assert_eq!(
            restored.state.catalog.retention_catalog.records().unwrap(),
            expected
        );
        assert_eq!(
            replayed.state.catalog.retention_catalog.records().unwrap(),
            expected
        );
    }
}

#[test]
fn reserved_and_durable_wal_windows_refuse_before_installing_any_retention_pin() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let f = seed(false, 0);
    let catalog = SharedMemoryBudget::new(512 * 1024 * 1024);
    let mut replayed = replay(&f, &catalog).unwrap();
    let original = replayed.state.catalog.retention_catalog.records().unwrap();
    let mut task = replayed.wal.reserve(2, &catalog).unwrap();
    let held = catalog.usage().used;
    for durable in [false, true] {
        if durable {
            crate::engine::retention_catalog_tests::commit(
                &f._source,
                "failed-after-pin-window",
                crate::model::IntegrationOperation::FailRetentionGeneration {
                    generation: 7,
                    failure_code: "BUILD_IO".into(),
                },
            );
            let records =
                crate::engine::persistence::load_checkpoint_records(&f._source.storage, 3).unwrap();
            let record = records.last().unwrap();
            task.run(|wal| {
                wal.append_without_rotation(&serde_json::to_vec(record).unwrap())
                    .map(|_| ())
                    .map_err(crate::wal::map_error)
            })
            .unwrap();
        }
        let error = replayed
            .capture_index_artifact_backup(Deadline::after(Duration::from_secs(30)))
            .unwrap_err();
        assert!(
            matches!(error, Error::Backpressure { ref code, .. } if code == "ENCRYPTED_WAL_OWNER_BUSY")
        );
        assert_eq!(
            catalog.usage().used,
            held,
            "no newly cached cell or snapshot charge in WAL window"
        );
        assert_eq!(
            replayed.state.catalog.retention_catalog.records().unwrap(),
            original
        );
    }
    task.complete(&replayed.wal, |_| Ok(())).unwrap();
    assert_eq!(replayed.wal.head(), 3);
    // No live snapshot has entered the durable tail: the original binding is
    // still replaceable by the actual same-binding Failed catalog transition.
    replayed
        .state
        .catalog
        .retention_catalog
        .mark_failed(Generation(7), "BUILD_IO")
        .unwrap();
    replayed
        .state
        .catalog
        .retention_catalog
        .prepare_failed_discard(&[Generation(7)], CommitSeq(4))
        .unwrap();
}
