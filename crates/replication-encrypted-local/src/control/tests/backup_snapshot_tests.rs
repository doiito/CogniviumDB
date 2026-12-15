use super::*;
use std::sync::{Condvar, Mutex, atomic::AtomicBool};

mod admission;
mod publication;
mod resources;

#[derive(Default)]
struct AnchorProvider {
    inner: Provider,
    armed: AtomicBool,
    failure: AtomicUsize,
    pause: Mutex<(bool, bool)>,
    changed: Condvar,
}

impl AnchorProvider {
    fn wait_hit(&self) -> bool {
        let guard = self.pause.lock().unwrap();
        let (guard, _) = self
            .changed
            .wait_timeout_while(guard, Duration::from_secs(30), |state| !state.0)
            .unwrap();
        guard.0
    }

    fn release(&self) {
        self.pause.lock().unwrap().1 = true;
        self.changed.notify_all();
    }
}

impl KeyProvider for AnchorProvider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        if context[64] == ObjectKind::Backup as u8 {
            match self.failure.load(Ordering::Relaxed) {
                1 => return Err(KeyProviderError::AccessDenied),
                2 => panic!("owned anchor provider controlled unwind"),
                _ => {}
            }
        }
        if context[64] == ObjectKind::Backup as u8 && self.armed.swap(false, Ordering::Relaxed) {
            let mut guard = self.pause.lock().unwrap();
            guard.0 = true;
            self.changed.notify_all();
            let (guard, wait) = self
                .changed
                .wait_timeout_while(guard, Duration::from_secs(30), |state| !state.1)
                .unwrap();
            if wait.timed_out() && !guard.1 {
                return Err(KeyProviderError::Unavailable);
            }
        }
        self.inner.generate_data_key(key, context)
    }

    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.inner.decrypt_data_key(key, wrapped, context)
    }
}

fn setup(
    root: &Path,
    provider: Arc<dyn KeyProvider>,
    memory: SharedMemoryBudget,
) -> (EncryptedPackageStore, EncryptedSourceControl) {
    let (store, control) = setup_seed(root, provider, memory);
    let (_, publication, _) = export_package(&store, &control.state().unwrap(), 11, 12);
    control
        .record_published(&publication, Deadline::after(Duration::from_secs(30)))
        .unwrap();
    (store, control)
}

fn setup_seed(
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
        Digest::blake3(b"owned-backup-inventory"),
        seed(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    (store, control)
}

#[test]
fn backup_inventory_allows_term_progress_during_real_anchor_key_generation() {
    let root = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let provider = Arc::new(AnchorProvider::default());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let (store, control) = setup(root.path(), provider.clone(), memory.clone());
    let captured = control
        .capture_catalog_snapshot(
            crate::EncryptedSourceBackupMode::RetainedInventory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    provider.armed.store(true, Ordering::Relaxed);
    let builder = {
        let captured = captured.clone();
        let io = store.governor.clone();
        let memory = memory.clone();
        std::thread::spawn(move || {
            let inventory = captured.prepare_backup_with_resources(
                &io,
                &memory,
                Deadline::after(Duration::from_secs(30)),
            )?;
            Ok::<_, StableError>(inventory.files().len())
        })
    };
    let hit = provider.wait_hit();
    let (tx, rx) = std::sync::mpsc::channel();
    let writer = {
        let control = control.clone();
        std::thread::spawn(move || {
            let state = control.state().unwrap();
            let result = control.advance_term(
                &ReplicationTermTransition {
                    lineage_id: state.seed.lineage_id.clone(),
                    previous_source_id: state.source_id.clone(),
                    next_source_id: SourceId::parse("owned-backup-term-progress").unwrap(),
                    previous_term: state.term,
                    next_term: state.term + 1,
                    installed_head: state.exported_head,
                    last_package_digest: state.last_package_digest.clone(),
                    seed_digest: state.seed.canonical_digest(),
                },
                Deadline::after(Duration::from_secs(30)),
            );
            let _ = tx.send(result.clone());
            result
        })
    };
    let early = rx.recv_timeout(Duration::from_secs(5));
    provider.release();
    let built = builder.join().unwrap();
    let written = writer.join().unwrap();
    assert!(hit, "pause must occur in a real Backup data-key generation");
    assert_eq!(built.unwrap(), 6);
    written.unwrap();
    assert_eq!(captured.state().term, seed().term);
    assert_eq!(control.state().unwrap().term, seed().term + 1);
    assert!(
        early.is_ok(),
        "term must complete while the real backup-anchor KMS is paused"
    );
}
