use super::*;
use std::sync::atomic::Ordering;

use cognivium_envelope_crypto::{GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProviderError};
use cognivium_replication_api::ReplicaId;
use zeroize::Zeroizing;

mod owned_snapshot_tests;

const NEXT_KEY_ID: &str = "arn:aws:kms:local:key/encrypted-source-control-next";

#[derive(Default)]
struct RotatingProvider {
    generates: AtomicUsize,
    decrypts: AtomicUsize,
}

impl KeyProvider for RotatingProvider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        let marker = key_marker(expected_key_id)?;
        assert!(matches!(
            context[64],
            value if value == ObjectKind::Control as u8
                || value == ObjectKind::Replication as u8
                || value == ObjectKind::Backup as u8
        ));
        self.generates.fetch_add(1, Ordering::Relaxed);
        GeneratedDataKey::new(
            expected_key_id.to_owned(),
            vec![marker; 32],
            Zeroizing::new([47; 32]),
        )
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        encrypted_data_key: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        let marker = key_marker(expected_key_id)?;
        if encrypted_data_key != [marker; 32]
            || !matches!(
                context[64],
                value if value == ObjectKind::Control as u8
                    || value == ObjectKind::Replication as u8
                    || value == ObjectKind::Backup as u8
            )
        {
            return Err(KeyProviderError::InvalidResponse);
        }
        self.decrypts.fetch_add(1, Ordering::Relaxed);
        Ok(Zeroizing::new([47; 32]))
    }
}

fn key_marker(key_id: &str) -> std::result::Result<u8, KeyProviderError> {
    match key_id {
        KEY_ID => Ok(31),
        NEXT_KEY_ID => Ok(32),
        _ => Err(KeyProviderError::InvalidResponse),
    }
}

fn rotating_store(
    root: &Path,
    provider: Arc<dyn KeyProvider>,
    memory: SharedMemoryBudget,
    active_key_id: &str,
) -> EncryptedPackageStore {
    fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
    EncryptedPackageStore::open(
        root,
        governor(),
        config(),
        provider,
        [1; 16],
        [2; 16],
        active_key_id.to_owned(),
        memory,
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap()
}

#[test]
fn dependency_snapshot_counts_each_selected_historical_object_without_payload_reads() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let provider = Arc::new(RotatingProvider::default());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let hook = Digest::blake3(b"dependency-audit-hook");
    let store = rotating_store(root.path(), provider.clone(), memory.clone(), KEY_ID);
    let control = EncryptedSourceControl::initialize(
        store.clone(),
        vec![KEY_ID.into()],
        hook.clone(),
        seed(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    for (first, last) in [(11, 12), (13, 14)] {
        let state = control.state().unwrap();
        let (_, publication, _) = export_package(&store, &state, first, last);
        drop(state);
        control
            .record_published(&publication, Deadline::after(Duration::from_secs(30)))
            .unwrap();
    }
    control
        .register_replica(
            ReplicaId::parse("dependency-audit-replica").unwrap(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let state = control.state().unwrap();
    let (_, publication, _) = export_package(&store, &state, 15, 16);
    drop(state);
    control
        .record_published(&publication, Deadline::after(Duration::from_secs(30)))
        .unwrap();
    assert_eq!(
        control.key_dependency_snapshot().unwrap(),
        EncryptedReplicationKeyDependencySnapshot::empty()
    );
    drop(control);
    drop(store);

    let retention_before = fs::read(root.path().join(RETENTION_FILE)).unwrap();
    assert_eq!(
        EncryptedSourceControl::inspect_key_dependencies(
            root.path(),
            governor(),
            config(),
            provider.clone(),
            [1; 16],
            [2; 16],
            KEY_ID.into(),
            vec![KEY_ID.into()],
            Some(hook.clone()),
            memory.clone(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap(),
        EncryptedReplicationKeyDependencySnapshot::empty()
    );
    assert_eq!(
        fs::read(root.path().join(RETENTION_FILE)).unwrap(),
        retention_before
    );

    let repairing_store = rotating_store(root.path(), provider.clone(), memory.clone(), KEY_ID);
    let repairing = EncryptedSourceControl::open(
        repairing_store.clone(),
        vec![KEY_ID.into()],
        hook.clone(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    drop(repairing);
    drop(repairing_store);

    let store = rotating_store(root.path(), provider.clone(), memory.clone(), NEXT_KEY_ID);
    let reopened = EncryptedSourceControl::open(
        store.clone(),
        vec![NEXT_KEY_ID.into(), KEY_ID.into()],
        hook,
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let decrypts_before = provider.decrypts.load(Ordering::Relaxed);
    assert_eq!(
        reopened.key_dependency_snapshot().unwrap(),
        EncryptedReplicationKeyDependencySnapshot {
            source_head_historical_objects: 1,
            retention_head_historical_objects: 1,
            catalog_historical_objects: 3,
            package_manifest_historical_objects: 3,
            package_payload_historical_objects: 3,
            historical_control_snapshot_owners: 0,
            historical_catalog_snapshot_owners: 0,
            local_retirement_ready: false,
        }
    );
    assert_eq!(provider.decrypts.load(Ordering::Relaxed), decrypts_before);
    drop(reopened);
    drop(store);
    assert_eq!(memory.usage().used, 0);
}
