use super::*;

mod failures;
mod lifecycle;

fn reopen(store: &EncryptedPackageStore) -> Result<EncryptedSourceControl> {
    EncryptedSourceControl::open(
        store.clone(),
        vec![KEY_ID.into()],
        Digest::blake3(b"snapshot-owner"),
        Deadline::after(Duration::from_secs(30)),
    )
}

fn transition(control: &EncryptedSourceControl) {
    let state = control.state().unwrap();
    control
        .advance_term(
            &ReplicationTermTransition {
                lineage_id: state.seed.lineage_id.clone(),
                previous_source_id: state.source_id.clone(),
                next_source_id: cognivium_replication_api::SourceId::parse(
                    "shared-coordinator-next",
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
}

#[test]
fn reopened_store_clone_cannot_erase_another_controls_historical_snapshot() {
    with_root(|root| {
        let provider = Arc::new(RotatingProvider::default());
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let (store, control) = configured(root, provider.clone(), memory.clone());
        drop(control);
        drop(store);
        let store = rotating_store(root, provider, memory, NEXT_KEY_ID);
        let first = EncryptedSourceControl::open(
            store.clone(),
            vec![NEXT_KEY_ID.into(), KEY_ID.into()],
            Digest::blake3(b"snapshot-owner"),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let snapshot = capture(&first);
        transition(&first);
        let second = EncryptedSourceControl::open(
            store.clone(),
            vec![NEXT_KEY_ID.into(), KEY_ID.into()],
            Digest::blake3(b"snapshot-owner"),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let report = second.key_dependency_snapshot().unwrap();
        eprintln!(
            "shared_coordinator_second historical={} ready={}",
            report.historical_control_snapshot_owners, report.local_retirement_ready
        );
        assert_eq!(
            report.historical_control_snapshot_owners, 1,
            "opening the same physical authority must preserve its live historical input owners"
        );
        assert!(!report.local_retirement_ready);
        snapshot.require_owner(&second).unwrap();
        assert!(Arc::ptr_eq(&first.runtime, &second.runtime));
        drop(snapshot);
        assert!(
            second
                .key_dependency_snapshot()
                .unwrap()
                .local_retirement_ready
        );
    });
}

#[test]
fn initialize_joins_the_snapshot_retained_coordinator_after_original_control_drop() {
    with_root(|root| {
        let provider = Arc::new(RotatingProvider::default());
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let (store, first) = configured(root, provider, memory.clone());
        let snapshot = capture(&first);
        drop(first);
        let second = EncryptedSourceControl::initialize(
            store.clone(),
            vec![KEY_ID.into()],
            Digest::blake3(b"snapshot-owner"),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        snapshot
            .require_owner(&second)
            .expect("the snapshot owns the existing source coordinator until last drop");
        transition(&second);
        snapshot
            .verify_with_resources(
                &store.governor,
                &memory,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        assert_eq!(snapshot.state().term + 1, second.state().unwrap().term);
    });
}
