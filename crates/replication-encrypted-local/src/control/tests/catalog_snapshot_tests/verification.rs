use super::*;
use std::sync::{Condvar, Mutex, atomic::AtomicU8};

#[test]
fn verification_uses_current_callers_existing_operation_after_registration_expires() {
    let root = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let provider = Arc::new(Provider::default());
    let (store, base) = open_store_with_base(root.path(), provider.clone(), memory.clone());
    let mut control = EncryptedSourceControl::initialize(
        store.clone(),
        vec![KEY_ID.into()],
        Digest::blake3(b"catalog-registration-operation"),
        seed(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let (_, publication, _) = export_package(&store, &control.state().unwrap(), 11, 12);
    control
        .record_published(&publication, Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let registration_deadline = Deadline::after(Duration::from_millis(50));
    let operation_memory = SharedMemoryBudget::new(1024 * 1024);
    let (registration, _observer) = base
        .observe_operation(
            &operation_memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1024 * 1024 * 1024,
                maximum_metadata_operations: 10_000,
            },
            registration_deadline,
        )
        .unwrap();
    control.storage.store.governor = registration.clone();
    let owned = capture(&control, EncryptedSourceBackupMode::TailOnly);
    std::thread::sleep(registration_deadline.remaining() + Duration::from_millis(1));
    let kms = provider.decrypts.load(Ordering::Relaxed);
    assert_eq!(
        owned
            .verify_with_resources(
                &registration,
                &memory,
                Deadline::after(Duration::from_secs(30))
            )
            .unwrap_err()
            .code,
        "IO_OPERATION_DEADLINE"
    );
    assert_eq!(provider.decrypts.load(Ordering::Relaxed), kms);
    let caller = observed_governor(&base);
    owned
        .control_snapshot()
        .verify_with_resources(&caller, &memory, Deadline::after(Duration::from_secs(30)))
        .unwrap();
    owned
        .verify_with_resources(&caller, &memory, Deadline::after(Duration::from_secs(30)))
        .expect("an independent current caller must not inherit an expired registration request");
}

#[derive(Default)]
struct CallbackProvider {
    inner: Provider,
    mode: AtomicU8,
    pause: Mutex<(bool, bool)>,
    changed: Condvar,
}
impl CallbackProvider {
    fn release(&self) {
        self.pause.lock().unwrap().1 = true;
        self.changed.notify_all();
    }
    fn wait_hit(&self) -> bool {
        let guard = self.pause.lock().unwrap();
        let (guard, _) = self
            .changed
            .wait_timeout_while(guard, Duration::from_secs(30), |v| !v.0)
            .unwrap();
        guard.0
    }
}
impl KeyProvider for CallbackProvider {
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
        match self.mode.load(Ordering::Relaxed) {
            2 => return Err(KeyProviderError::AccessDenied),
            3 => panic!("catalog verifier controlled unwind"),
            _ => {}
        }
        if context[64] == ObjectKind::Replication as u8
            && self
                .mode
                .compare_exchange(1, 0, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            let mut guard = self.pause.lock().unwrap();
            guard.0 = true;
            self.changed.notify_all();
            let (guard, wait) = self
                .changed
                .wait_timeout_while(guard, Duration::from_secs(30), |v| !v.1)
                .unwrap();
            if wait.timed_out() && !guard.1 {
                return Err(KeyProviderError::Unavailable);
            }
        }
        self.inner.decrypt_data_key(key, wrapped, context)
    }
}

#[test]
fn real_package_kms_pause_allows_export_and_term_progress_and_error_unwind_refund() {
    let root = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let provider = Arc::new(CallbackProvider::default());
    let parent = SharedMemoryBudget::new(256 * 1024 * 1024);
    let control_memory = parent.child(64 * 1024 * 1024);
    let scratch = parent.child(64 * 1024 * 1024);
    let (store, control) = configured(root.path(), provider.clone(), control_memory.clone());
    let owned = capture(&control, EncryptedSourceBackupMode::RetainedInventory);
    let baseline = control_memory.usage().used;
    provider.mode.store(1, Ordering::Relaxed);
    let verifier = {
        let owned = owned.clone();
        let io = store.governor.clone();
        let scratch = scratch.clone();
        std::thread::spawn(move || {
            owned.verify_with_resources(&io, &scratch, Deadline::after(Duration::from_secs(30)))
        })
    };
    let hit = provider.wait_hit();
    let isolated = control_memory.usage().used == baseline && scratch.usage().used > 0;
    let (tx, rx) = std::sync::mpsc::channel();
    let writer = {
        let control = control.clone();
        let store = store.clone();
        std::thread::spawn(move || {
            publish_and_ack(&store, &control, &[(17, 18)], 2);
            let state = control.state().unwrap();
            let result = control.advance_term(
                &cognivium_replication_api::ReplicationTermTransition {
                    lineage_id: state.seed.lineage_id.clone(),
                    previous_source_id: state.source_id.clone(),
                    next_source_id: SourceId::parse("catalog-progress-next").unwrap(),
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
    let verified = verifier.join().unwrap();
    let written = writer.join().unwrap();
    assert!(hit && isolated);
    assert!(
        early.is_ok(),
        "writer must progress during real package unwrap pause"
    );
    written.unwrap();
    verified.unwrap();
    assert_eq!(owned.state().exported_head, 16);
    let baseline = parent.usage().used;
    provider.mode.store(2, Ordering::Relaxed);
    assert_eq!(
        owned
            .verify_with_resources(
                &store.governor,
                &scratch,
                Deadline::after(Duration::from_secs(30))
            )
            .unwrap_err()
            .code,
        "REPLICATION_KEY_DENIED"
    );
    assert_eq!(parent.usage().used, baseline);
    provider.mode.store(3, Ordering::Relaxed);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| owned
            .verify_with_resources(
                &store.governor,
                &scratch,
                Deadline::after(Duration::from_secs(30))
            )))
        .is_err()
    );
    assert_eq!(parent.usage().used, baseline);
    control.key_dependency_capture().unwrap();
    provider.mode.store(0, Ordering::Relaxed);
    owned
        .verify_with_resources(
            &store.governor,
            &scratch,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    assert_eq!(parent.usage().used, baseline);
}

#[test]
fn every_catalog_and_package_member_rejects_tail_damage_and_missing_bytes() {
    let root = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let (store, control) = configured(root.path(), Arc::new(Provider::default()), memory.clone());
    let (catalog, reference) = {
        let runtime = control.runtime.lock().unwrap();
        let tail = runtime.catalog.tail.as_ref().unwrap();
        (
            control
                .storage
                .catalog_path(
                    tail.entry.source_state().revision,
                    tail.entry.entry_digest(),
                )
                .unwrap(),
            tail.entry.reference().clone(),
        )
    };
    let owned = capture(&control, EncryptedSourceBackupMode::TailOnly);
    let directory = store.package_path(&reference);
    for path in [
        catalog,
        directory.join(crate::store::LOCATOR_FILE),
        directory.join(crate::store::PHYSICAL_MANIFEST_FILE),
        directory.join(crate::store::PAYLOAD_FILE),
    ] {
        let original = fs::read(&path).unwrap();
        let mut bad = original.clone();
        bad.push(1);
        fs::write(&path, bad).unwrap();
        assert!(
            owned
                .verify_with_resources(
                    &store.governor,
                    &memory,
                    Deadline::after(Duration::from_secs(30))
                )
                .is_err()
        );
        fs::remove_file(&path).unwrap();
        assert!(
            owned
                .verify_with_resources(
                    &store.governor,
                    &memory,
                    Deadline::after(Duration::from_secs(30))
                )
                .is_err()
        );
        fs::write(&path, original).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        owned
            .verify_with_resources(
                &store.governor,
                &memory,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
    }
}
