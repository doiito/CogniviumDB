use super::retention_tests::{acknowledgement, setup_three_package_reclamation};
use super::*;
use crate::EncryptedSourceBackupMode;

mod lifecycle;
mod verification;

fn configured(
    root: &Path,
    provider: Arc<dyn KeyProvider>,
    memory: SharedMemoryBudget,
) -> (EncryptedPackageStore, EncryptedSourceControl) {
    fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
    let store = EncryptedPackageStore::open(
        root,
        governor(),
        config(),
        provider,
        [1; 16],
        [2; 16],
        KEY_ID.into(),
        memory,
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let control = EncryptedSourceControl::initialize(
        store.clone(),
        vec![KEY_ID.into()],
        Digest::blake3(b"catalog-input-lifecycle"),
        seed(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    for (first, last) in [(11, 12), (13, 14), (15, 16)] {
        let (_, publication, _) = export_package(&store, &control.state().unwrap(), first, last);
        control
            .record_published(&publication, Deadline::after(Duration::from_secs(30)))
            .unwrap();
    }
    let replica =
        cognivium_replication_api::ReplicaId::parse("memory-reclamation-replica").unwrap();
    control
        .register_replica(replica.clone(), Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let preceding = control
        .runtime
        .lock()
        .unwrap()
        .catalog
        .tail
        .as_ref()
        .unwrap()
        .previous
        .as_ref()
        .unwrap()
        .entry
        .reference()
        .batch()
        .clone();
    control
        .acknowledge_replica(
            acknowledgement(
                &control.state().unwrap(),
                replica,
                preceding.last_commit_seq,
                preceding.package_digest,
                1,
            ),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    (store, control)
}

fn capture(
    control: &EncryptedSourceControl,
    mode: EncryptedSourceBackupMode,
) -> EncryptedSourceCatalogSnapshot {
    control
        .capture_catalog_snapshot(mode, Deadline::after(Duration::from_secs(30)))
        .unwrap()
}

fn before_image(root: &Path) -> crate::test_root::FailureRoot {
    fn copy(source: &Path, target: &Path) {
        for entry in fs::read_dir(source).unwrap() {
            let entry = entry.unwrap();
            let target = target.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                fs::create_dir(&target).unwrap();
                fs::set_permissions(&target, fs::Permissions::from_mode(0o700)).unwrap();
                copy(&entry.path(), &target);
            } else {
                assert!(entry.file_type().unwrap().is_file());
                fs::copy(entry.path(), target).unwrap();
            }
        }
    }
    let image = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    copy(root, image.path());
    eprintln!("CATALOG_SNAPSHOT_BEFORE_IMAGE={}", image.path().display());
    image
}

fn publish_and_ack(
    store: &EncryptedPackageStore,
    control: &EncryptedSourceControl,
    batches: &[(u64, u64)],
    receiver_revision: u64,
) {
    let mut last = None;
    for &(first, end) in batches {
        let (batch, publication, _) = export_package(store, &control.state().unwrap(), first, end);
        control
            .record_published(&publication, Deadline::after(Duration::from_secs(30)))
            .unwrap();
        last = Some(batch);
    }
    let batch = last.unwrap();
    control
        .acknowledge_replica(
            acknowledgement(
                &control.state().unwrap(),
                cognivium_replication_api::ReplicaId::parse("memory-reclamation-replica").unwrap(),
                batch.last_commit_seq,
                batch.package_digest,
                receiver_revision,
            ),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
}

#[test]
fn retained_snapshot_survives_ack_reclaim_from_another_shared_control() {
    let root = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let provider = Arc::new(Provider::default());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let hook = Digest::blake3(b"owned-catalog-range");
    let (store, control, _) = setup_three_package_reclamation(
        root.path(),
        provider.clone(),
        memory.clone(),
        hook.clone(),
        config(),
    );
    let _before = before_image(root.path());
    let generated = provider.generates.load(Ordering::Relaxed);
    let decrypted = provider.decrypts.load(Ordering::Relaxed);
    let owned = control
        .capture_catalog_snapshot(
            EncryptedSourceBackupMode::RetainedInventory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    assert_eq!(owned.entry_count(), 3);
    assert_eq!(provider.generates.load(Ordering::Relaxed), generated);
    assert_eq!(provider.decrypts.load(Ordering::Relaxed), decrypted);
    let clone = owned.clone();
    let second = EncryptedSourceControl::open(
        store.clone(),
        vec![KEY_ID.into()],
        hook,
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    owned.require_owner(&second).unwrap();
    publish_and_ack(&store, &second, &[(17, 18)], 2);
    assert_eq!(owned.state().exported_head, 16);
    assert_eq!(second.state().unwrap().exported_head, 18);
    let receipt = second
        .reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)))
        .unwrap();
    eprintln!(
        "retained_catalog_snapshot_reclaim removed={} floor={}",
        receipt.catalogs(),
        receipt.floor()
    );
    assert_eq!(
        receipt.catalogs(),
        0,
        "a full owned input must retain its required acknowledged catalog prefix"
    );
    owned
        .verify_with_resources(
            &store.governor,
            &memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    drop(owned);
    assert_eq!(
        second
            .reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)))
            .unwrap()
            .catalogs(),
        0
    );
    drop(clone);
    assert_eq!(
        second
            .reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)))
            .unwrap()
            .catalogs(),
        3
    );
}

#[test]
fn tail_snapshot_allows_disjoint_prefix_reclaim_and_preserves_its_later_captured_package() {
    let root = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let (store, control, _) = setup_three_package_reclamation(
        root.path(),
        Arc::new(Provider::default()),
        memory.clone(),
        Digest::blake3(b"owned-catalog-tail"),
        config(),
    );
    let _before = before_image(root.path());
    let owned = control
        .capture_catalog_snapshot(
            EncryptedSourceBackupMode::TailOnly,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    assert_eq!(owned.entry_count(), 1);
    publish_and_ack(&store, &control, &[(17, 18)], 2);
    let (_, publication, _) = export_package(&store, &control.state().unwrap(), 19, 20);
    control
        .record_published(&publication, Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let receipt = control
        .reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)))
        .unwrap();
    eprintln!(
        "tail_catalog_snapshot_reclaim removed={} floor={}",
        receipt.catalogs(),
        receipt.floor()
    );
    assert_eq!(
        receipt.catalogs(),
        2,
        "only the prefix before the captured tail may be reclaimed"
    );
    assert_eq!(receipt.floor(), 14);
    owned
        .verify_with_resources(
            &store.governor,
            &memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    drop(owned);
    assert_eq!(
        control
            .reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)))
            .unwrap()
            .catalogs(),
        2
    );
}
