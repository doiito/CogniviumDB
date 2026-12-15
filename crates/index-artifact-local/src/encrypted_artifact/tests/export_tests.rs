//! Actual encrypted exports: funding, physical protection and failure refunds.
use super::*;
use std::sync::atomic::AtomicU8;
use std::time::Duration;

#[derive(Debug, Default)]
struct ControlledProvider {
    inner: Provider,
    action: AtomicU8,
}
impl KeyProvider for ControlledProvider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        self.inner.generate_data_key(key, context)
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        match self.action.load(Ordering::SeqCst) {
            1 => Err(KeyProviderError::AccessDenied),
            2 => panic!("funded export real provider unwind"),
            _ => self.inner.decrypt_data_key(key, wrapped, context),
        }
    }
}
struct Fixture {
    directory: Option<tempfile::TempDir>,
    store: EncryptedLocalArtifactStore,
    provider: Arc<ControlledProvider>,
    governor: DeviceIoGovernor,
    load: ArtifactLoadMemory,
    binding: EncryptedArtifactPhysicalBinding,
    logical: Digest,
}
impl Fixture {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let provider = Arc::new(ControlledProvider::default());
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let load = ArtifactLoadMemory::isolated(128 * 1024 * 1024);
        let store = EncryptedLocalArtifactStore::open_writable_with_resources(
            directory.path().join("index-artifacts"),
            governor.clone(),
            load.clone(),
            SharedMemoryBudget::new(2 * 1024 * 1024),
            provider.clone(),
            root_config(),
        )
        .unwrap();
        let receipt = store
            .publish_buffered(
                seed(),
                BTreeMap::from([
                    ("data.bin".into(), b"first private artifact".to_vec()),
                    (
                        "second-longer-name.bin".into(),
                        b"second private artifact".to_vec(),
                    ),
                ]),
            )
            .unwrap();
        let binding =
            EncryptedArtifactPhysicalBinding::new(1, receipt.encrypted_manifest_digest().clone())
                .unwrap();
        let logical = receipt.logical_manifest_digest().clone();
        Self {
            directory: Some(directory),
            store,
            provider,
            governor,
            load,
            binding,
            logical,
        }
    }
    fn export(&self, memory: &SharedMemoryBudget) -> Result<EncryptedArtifactExportSnapshot> {
        self.store.export_snapshot_bound_with_memory(
            &key(),
            &self.binding,
            memory,
            Deadline::unbounded(),
        )
    }
    fn reclaim(&self) -> Result<PreparedEncryptedArtifactReclamation<'_>> {
        self.store.prepare_reclamation_bound(
            &key(),
            &self.logical,
            &self.binding,
            &mut ResourceBudget::new(1, u64::MAX, Deadline::unbounded()),
        )
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(directory) = self.directory.take()
        {
            eprintln!("funded export retained_failure_root={:?}", directory.keep());
        }
    }
}

#[test]
fn exact_original_parent_and_last_export_owner_retain_fee_and_real_generation_pin() {
    let f = Fixture::new();
    let measured = SharedMemoryBudget::new(1024 * 1024);
    let snapshot = f.export(&measured).unwrap();
    let exact = measured.usage().used;
    assert!(
        exact > 0 && exact < 64 * 1024,
        "actual small paths must not use configured maxima"
    );
    assert_eq!(snapshot.files().len(), 3);
    for (_, path, proof) in snapshot.files() {
        let bytes = std::fs::read(path).unwrap();
        assert_eq!(proof.bytes, bytes.len() as u64);
        assert_eq!(proof.digest, Digest::blake3(&bytes));
    }
    drop(snapshot);
    assert_eq!(measured.usage().used, 0);
    let parent = SharedMemoryBudget::new(exact);
    let child = parent.child(exact);
    let snapshot = f.export(&child).unwrap();
    assert_eq!(parent.usage().used, exact);
    assert_eq!(child.usage().used, exact);
    let owner = snapshot.source_owner();
    let clone = owner.clone();
    drop(snapshot);
    drop(owner);
    assert_eq!(parent.usage().used, exact);
    assert_eq!(f.reclaim().unwrap_err().code, "ARTIFACT_GENERATION_BUSY");
    drop(clone);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(child.usage().used, 0);
    drop(f.reclaim().unwrap());
    let short_parent = SharedMemoryBudget::new(exact - 1);
    let short_child = short_parent.child(exact);
    assert_eq!(
        f.export(&short_child).unwrap_err().code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(short_parent.usage().used, 0);
    assert_eq!(short_child.usage().used, 0);
    assert_eq!(f.load.snapshot().memory.used, 0);
}

#[test]
fn admission_and_expired_deadline_precede_filesystem_and_provider_work() {
    let f = Fixture::new();
    let empty = SharedMemoryBudget::new(0);
    let io = f.governor.snapshot().unwrap();
    let load = f.load.snapshot();
    let calls = f.provider.inner.decrypt_calls.load(Ordering::SeqCst);
    assert_eq!(f.export(&empty).unwrap_err().code, "MEMORY_BUDGET_EXCEEDED");
    assert_eq!(f.governor.snapshot().unwrap(), io);
    assert_eq!(f.load.snapshot(), load);
    let error = f
        .store
        .export_snapshot_bound_with_memory(
            &key(),
            &f.binding,
            &empty,
            Deadline::after(Duration::ZERO),
        )
        .unwrap_err();
    assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
    assert_eq!(f.governor.snapshot().unwrap(), io);
    assert_eq!(f.load.snapshot(), load);
    assert_eq!(f.provider.inner.decrypt_calls.load(Ordering::SeqCst), calls);
    assert_eq!(empty.usage().used, 0);
}

#[test]
fn provider_denial_unwind_and_late_ciphertext_corruption_refund_every_owner() {
    let f = Fixture::new();
    let memory = SharedMemoryBudget::new(1024 * 1024);
    f.provider.action.store(1, Ordering::SeqCst);
    assert!(f.export(&memory).is_err());
    assert_eq!(memory.usage().used, 0);
    assert_eq!(f.load.snapshot().memory.used, 0);
    f.provider.action.store(2, Ordering::SeqCst);
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f.export(&memory)));
    assert!(panic.is_err());
    assert_eq!(memory.usage().used, 0);
    assert_eq!(f.load.snapshot().memory.used, 0);
    f.provider.action.store(0, Ordering::SeqCst);
    drop(f.reclaim().unwrap());
    let snapshot = f.export(&memory).unwrap();
    let path = snapshot
        .files()
        .find(|(name, _, _)| name.ends_with("second-longer-name.bin"))
        .unwrap()
        .1
        .to_path_buf();
    drop(snapshot);
    let mut bytes = std::fs::read(&path).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(path, bytes).unwrap();
    assert_eq!(f.export(&memory).unwrap_err().code, "ARTIFACT_CORRUPT");
    assert_eq!(memory.usage().used, 0);
    assert_eq!(f.load.snapshot().memory.used, 0);
}

#[test]
fn original_readonly_io_allowance_accumulates_without_a_new_observer() {
    use cognivium_resource_governor::DeviceIoOperationLimits;
    let f = Fixture::new();
    let metadata = SharedMemoryBudget::new(1024 * 1024);
    let observer_memory = SharedMemoryBudget::new(512);
    let operation = f
        .governor
        .observe_scoped_read_operation(
            &observer_memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1024 * 1024,
                maximum_metadata_operations: 1024,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    operation
        .run(|| {
            drop(f.export(&metadata)?);
            Ok(())
        })
        .unwrap();
    let first = operation.receipt().unwrap();
    assert!(first.completed_read_bytes > 0 && first.metadata_operations > 0);
    operation
        .run(|| {
            drop(f.export(&metadata)?);
            Ok(())
        })
        .unwrap();
    let second = operation.seal().unwrap();
    assert_eq!(second.admitted_data_bytes, 2 * first.admitted_data_bytes);
    assert_eq!(second.metadata_operations, 2 * first.metadata_operations);
    assert_eq!(second.completed_write_bytes, 0);
    assert_eq!(observer_memory.usage().used, 512);
    assert_eq!(metadata.usage().used, 0);
}
