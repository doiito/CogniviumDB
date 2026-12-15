use super::*;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

mod catalog_history;
mod shared_coordinator;
mod verification;

fn capture(control: &EncryptedSourceControl) -> EncryptedSourceControlSnapshot {
    control
        .capture_control_snapshot(Deadline::after(Duration::from_secs(30)))
        .unwrap()
}

fn with_root(run: impl FnOnce(&Path)) {
    let root = tempfile::tempdir().unwrap();
    if let Err(panic) = catch_unwind(AssertUnwindSafe(|| run(root.path()))) {
        eprintln!("FAILED_CONTROL_SNAPSHOT_ROOT={}", root.keep().display());
        resume_unwind(panic);
    }
}

fn configured(
    root: &Path,
    provider: Arc<dyn KeyProvider>,
    memory: SharedMemoryBudget,
) -> (EncryptedPackageStore, EncryptedSourceControl) {
    let store = rotating_store(root, provider, memory, KEY_ID);
    let control = EncryptedSourceControl::initialize(
        store.clone(),
        vec![KEY_ID.into()],
        Digest::blake3(b"snapshot-owner"),
        seed(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    control
        .register_replica(
            ReplicaId::parse("snapshot-owner-replica").unwrap(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    (store, control)
}

#[test]
fn control_snapshot_keeps_root_exclusive_until_its_last_clone() {
    with_root(|root| {
        let provider = Arc::new(RotatingProvider::default());
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let (store, control) = configured(root, provider.clone(), memory.clone());
        let snapshot = capture(&control);
        let clone = snapshot.clone();
        drop(control);
        drop(store);
        drop(snapshot);
        let result = EncryptedPackageStore::open(
            root,
            governor(),
            config(),
            provider.clone(),
            [1; 16],
            [2; 16],
            KEY_ID.into(),
            memory.clone(),
            Deadline::after(Duration::from_secs(30)),
        );
        assert_eq!(
            result.unwrap_err().code,
            "REPLICATION_ENCRYPTED_BUSY",
            "a remaining owned physical Control snapshot must retain the original root lock"
        );
        drop(clone);
        let store = rotating_store(root, provider, memory.clone(), KEY_ID);
        drop(store);
        assert_eq!(memory.usage().used, 0);
    });
}

#[test]
fn control_snapshot_blocks_historical_retirement_after_both_controls_are_replaced() {
    with_root(|root| {
        let provider = Arc::new(RotatingProvider::default());
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let (store, control) = configured(root, provider.clone(), memory.clone());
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
        let snapshot = capture(&control);
        let clone = snapshot.clone();
        let state = control.state().unwrap();
        let transition = ReplicationTermTransition {
            lineage_id: state.seed.lineage_id.clone(),
            previous_source_id: state.source_id.clone(),
            next_source_id: cognivium_replication_api::SourceId::parse("snapshot-owner-next")
                .unwrap(),
            previous_term: state.term,
            next_term: state.term + 1,
            installed_head: state.exported_head,
            last_package_digest: state.last_package_digest.clone(),
            seed_digest: state.seed.canonical_digest(),
        };
        drop(state);
        control
            .advance_term(&transition, Deadline::after(Duration::from_secs(30)))
            .unwrap();
        let before = control.key_dependency_capture().unwrap();
        assert_eq!(before.snapshot().historical_control_snapshot_owners, 1);
        assert!(
            !before.snapshot().local_retirement_ready,
            "current B controls cannot erase a live owned snapshot's original A dependency"
        );
        drop(snapshot);
        assert_eq!(
            before,
            control.key_dependency_capture().unwrap(),
            "clone is one owner"
        );
        drop(clone);
        let after = control.key_dependency_capture().unwrap();
        assert!(after.snapshot().local_retirement_ready);
        assert_ne!(
            before, after,
            "last drop must invalidate an unchanged-authority capture"
        );
        assert_eq!(provider.generates.load(Ordering::Relaxed), 4);
    });
}
