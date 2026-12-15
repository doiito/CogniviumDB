use super::*;

#[test]
fn catalog_key_owners_are_counted_independently_of_new_key_fixed_controls_and_clones() {
    with_root(|root| {
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let provider = Arc::new(RotatingProvider::default());
        let (store, control) = configured(root, provider.clone(), memory.clone());
        for (first, last) in [(11, 12), (13, 14), (15, 16)] {
            let (_, publication, _) =
                export_package(&store, &control.state().unwrap(), first, last);
            control
                .record_published(&publication, Deadline::after(Duration::from_secs(30)))
                .unwrap();
        }
        drop(control);
        drop(store);
        let store = rotating_store(root, provider.clone(), memory.clone(), NEXT_KEY_ID);
        let control = EncryptedSourceControl::open(
            store.clone(),
            vec![NEXT_KEY_ID.into(), KEY_ID.into()],
            Digest::blake3(b"snapshot-owner"),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let state = control.state().unwrap();
        control
            .advance_term(
                &ReplicationTermTransition {
                    lineage_id: state.seed.lineage_id.clone(),
                    previous_source_id: state.source_id.clone(),
                    next_source_id: cognivium_replication_api::SourceId::parse(
                        "catalog-history-next",
                    )
                    .unwrap(),
                    previous_term: state.term,
                    next_term: state.term + 1,
                    installed_head: state.exported_head,
                    last_package_digest: state.last_package_digest.clone(),
                    seed_digest: state.seed.canonical_digest(),
                },
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        drop(state);
        let before = control.key_dependency_snapshot().unwrap();
        assert_eq!(before.source_head_historical_objects, 0);
        assert_eq!(before.retention_head_historical_objects, 0);
        assert_eq!(before.catalog_historical_objects, 3);
        let owned = control
            .capture_catalog_snapshot(
                crate::EncryptedSourceBackupMode::RetainedInventory,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        let clone = owned.clone();
        let controls = owned.control_snapshot();
        let during = control.key_dependency_snapshot().unwrap();
        assert_eq!(during.historical_control_snapshot_owners, 0);
        assert_eq!(during.historical_catalog_snapshot_owners, 1);
        assert!(!during.local_retirement_ready);
        owned
            .verify_with_resources(
                &store.governor,
                &memory,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        let prepared = owned
            .prepare_backup_with_resources(
                &store.governor,
                &memory,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        drop(owned);
        assert_eq!(control.key_dependency_snapshot().unwrap(), during);
        drop(clone);
        assert_eq!(control.key_dependency_snapshot().unwrap(), during);
        drop(prepared);
        assert_eq!(control.key_dependency_snapshot().unwrap(), before);
        drop(controls);
    });
}
