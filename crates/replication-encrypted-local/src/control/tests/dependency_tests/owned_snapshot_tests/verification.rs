use super::*;
use std::sync::{Condvar, Mutex, atomic::AtomicU8, mpsc};

fn advance(control: &EncryptedSourceControl) -> Result<()> {
    let state = control.state()?;
    control.advance_term(
        &ReplicationTermTransition {
            lineage_id: state.seed.lineage_id.clone(),
            previous_source_id: state.source_id.clone(),
            next_source_id: cognivium_replication_api::SourceId::parse("snapshot-verify-next")?,
            previous_term: state.term,
            next_term: state.term + 1,
            installed_head: state.exported_head,
            last_package_digest: state.last_package_digest.clone(),
            seed_digest: state.seed.canonical_digest(),
        },
        Deadline::after(Duration::from_secs(30)),
    )
}

#[test]
fn capture_refunds_busy_expired_parent_pressure_and_rejects_foreign_owner_domain() {
    with_root(|root| {
        let provider = Arc::new(RotatingProvider::default());
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let (store, control) = configured(root, provider.clone(), memory.clone());
        let baseline = memory.usage().used;
        let kms = provider.decrypts.load(Ordering::Relaxed);
        let pressure = memory.reserve(memory.usage().limit - baseline).unwrap();
        assert_eq!(
            control
                .capture_control_snapshot(Deadline::after(Duration::ZERO))
                .unwrap_err()
                .code,
            "DEADLINE_EXCEEDED"
        );
        assert_eq!(
            control
                .capture_control_snapshot(Deadline::after(Duration::from_secs(30)))
                .unwrap_err()
                .code,
            "MEMORY_BUDGET_EXCEEDED"
        );
        drop(pressure);
        let guard = control.runtime.operation.lock().unwrap();
        assert_eq!(
            control
                .capture_control_snapshot(Deadline::after(Duration::from_secs(30)))
                .unwrap_err()
                .code,
            "REPLICATION_SOURCE_SNAPSHOT_BUSY"
        );
        drop(guard);
        assert_eq!(memory.usage().used, baseline);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), kms);
        let snapshot = capture(&control);
        snapshot.require_owner(&control).unwrap();
        let foreign_root = tempfile::tempdir().unwrap();
        let (foreign_store, foreign) = configured(
            foreign_root.path(),
            provider.clone(),
            SharedMemoryBudget::new(256 * 1024 * 1024),
        );
        assert_eq!(
            snapshot.require_owner(&foreign).unwrap_err().code,
            "REPLICATION_SOURCE_SNAPSHOT_UNTRUSTED"
        );
        assert_eq!(
            snapshot
                .verify_with_resources(
                    &governor(),
                    &memory,
                    Deadline::after(Duration::from_secs(30))
                )
                .unwrap_err()
                .code,
            "IO_OPERATION_DOMAIN"
        );
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), kms);
        let clone = snapshot.clone();
        let charged = memory.usage().used;
        let pressure = memory.reserve(memory.usage().limit - charged).unwrap();
        assert_eq!(
            snapshot
                .verify_with_resources(
                    &store.governor,
                    &memory,
                    Deadline::after(Duration::from_secs(30))
                )
                .unwrap_err()
                .code,
            "MEMORY_BUDGET_EXCEEDED"
        );
        drop(pressure);
        drop(clone);
        drop(snapshot);
        assert_eq!(memory.usage().used, baseline);
        drop(foreign);
        drop(foreign_store);
    });
}

#[test]
fn snapshot_authenticates_original_after_replacement_unlink_and_rejects_real_tail_damage() {
    with_root(|root| {
        let provider = Arc::new(RotatingProvider::default());
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let (store, control) = configured(root, provider.clone(), memory.clone());
        let original = fs::read(root.join(SOURCE_FILE)).unwrap();
        let mut mutator = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(root.join(SOURCE_FILE))
            .unwrap();
        let snapshot = capture(&control);
        let old_state = snapshot.state().clone();
        let old_retention = snapshot.retention_state().unwrap().clone();
        advance(&control).unwrap();
        fs::remove_file(root.join(SOURCE_FILE)).unwrap();
        fs::remove_file(root.join(retention::RETENTION_FILE)).unwrap();
        let kms = provider.decrypts.load(Ordering::Relaxed);
        snapshot
            .verify_with_resources(
                &store.governor,
                &memory,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), kms + 2);
        assert_eq!(snapshot.state(), &old_state);
        assert_eq!(snapshot.retention_state(), Some(&old_retention));
        mutator.seek(SeekFrom::End(0)).unwrap();
        mutator.write_all(&[1]).unwrap();
        assert!(
            snapshot
                .verify_with_resources(
                    &store.governor,
                    &memory,
                    Deadline::after(Duration::from_secs(30))
                )
                .is_err()
        );
        mutator.set_len(original.len() as u64 - 1).unwrap();
        assert!(
            snapshot
                .verify_with_resources(
                    &store.governor,
                    &memory,
                    Deadline::after(Duration::from_secs(30))
                )
                .is_err()
        );
        mutator.set_len(0).unwrap();
        mutator.seek(SeekFrom::Start(0)).unwrap();
        let mut damaged = original;
        let last = damaged.len() - 1;
        damaged[last] ^= 1;
        mutator.write_all(&damaged).unwrap();
        assert_eq!(
            snapshot
                .verify_with_resources(
                    &store.governor,
                    &memory,
                    Deadline::after(Duration::from_secs(30))
                )
                .unwrap_err()
                .code,
            "REPLICATION_ENCRYPTED_CORRUPT"
        );
    });
}

#[derive(Default)]
struct PauseState {
    hit: bool,
    released: bool,
}
#[derive(Default)]
pub(super) struct CallbackProvider {
    pub(super) inner: RotatingProvider,
    pub(super) mode: AtomicU8,
    pub(super) generate_mode: AtomicU8,
    state: Mutex<PauseState>,
    changed: Condvar,
}

impl CallbackProvider {
    fn before_key(&self, mode: u8) -> std::result::Result<(), KeyProviderError> {
        match mode {
            1 => {
                let mut state = self.state.lock().unwrap();
                state.hit = true;
                self.changed.notify_all();
                let (state, wait) = self
                    .changed
                    .wait_timeout_while(state, Duration::from_secs(30), |s| !s.released)
                    .unwrap();
                if wait.timed_out() && !state.released {
                    return Err(KeyProviderError::Unavailable);
                }
            }
            2 => return Err(KeyProviderError::AccessDenied),
            3 => panic!("controlled snapshot provider unwind"),
            _ => {}
        }
        Ok(())
    }
    pub(super) fn release(&self) {
        self.state.lock().unwrap().released = true;
        self.changed.notify_all();
    }
    pub(super) fn wait_hit(&self) -> bool {
        let state = self.state.lock().unwrap();
        let (state, _) = self
            .changed
            .wait_timeout_while(state, Duration::from_secs(30), |s| !s.hit)
            .unwrap();
        state.hit
    }
}

impl KeyProvider for CallbackProvider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        self.before_key(self.generate_mode.load(Ordering::Relaxed))?;
        self.inner.generate_data_key(key, context)
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        bytes: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.before_key(self.mode.load(Ordering::Relaxed))?;
        self.inner.decrypt_data_key(key, bytes, context)
    }
}

#[test]
fn paused_snapshot_kms_allows_state_and_term_progress_and_errors_unwind_refund() {
    with_root(|root| {
        let provider = Arc::new(CallbackProvider::default());
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let control_memory = memory.child(8 * 1024 * 1024);
        let verification_memory = memory.child(8 * 1024 * 1024);
        fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
        let store = EncryptedPackageStore::open(
            root,
            governor(),
            config(),
            provider.clone(),
            [1; 16],
            [2; 16],
            KEY_ID.into(),
            control_memory.clone(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let control = EncryptedSourceControl::initialize(
            store.clone(),
            vec![KEY_ID.into()],
            Digest::blake3(b"snapshot-callback"),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        control
            .register_replica(
                ReplicaId::parse("snapshot-callback-replica").unwrap(),
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        let snapshot = capture(&control);
        let control_before_verify = control_memory.usage().used;
        provider.mode.store(1, Ordering::Relaxed);
        let verifier = {
            let snapshot = snapshot.clone();
            let io = store.governor.clone();
            let scratch = verification_memory.clone();
            std::thread::spawn(move || {
                snapshot.verify_with_resources(
                    &io,
                    &scratch,
                    Deadline::after(Duration::from_secs(30)),
                )
            })
        };
        let hit = provider.wait_hit();
        let isolated_buffers = control_memory.usage().used == control_before_verify
            && verification_memory.usage().used > 0;
        let (tx, rx) = mpsc::channel();
        let progress = {
            let control = control.clone();
            std::thread::spawn(move || {
                let result = advance(&control);
                let _ = tx.send(result.clone());
                result
            })
        };
        let early = rx.recv_timeout(Duration::from_secs(5));
        provider.release();
        let verified = verifier.join().unwrap();
        let progressed = progress.join().unwrap();
        assert!(hit);
        assert!(
            isolated_buffers,
            "verification buffers must charge the existing separate child"
        );
        assert!(
            early.is_ok(),
            "ordinary source state/term must progress during real decrypt pause"
        );
        progressed.unwrap();
        verified.unwrap();
        let baseline = memory.usage().used;
        provider.mode.store(2, Ordering::Relaxed);
        assert_eq!(
            snapshot
                .verify_with_resources(
                    &store.governor,
                    &verification_memory,
                    Deadline::after(Duration::from_secs(30))
                )
                .unwrap_err()
                .code,
            "REPLICATION_KEY_DENIED"
        );
        assert_eq!(memory.usage().used, baseline);
        provider.mode.store(3, Ordering::Relaxed);
        assert!(
            catch_unwind(AssertUnwindSafe(|| snapshot.verify_with_resources(
                &store.governor,
                &verification_memory,
                Deadline::after(Duration::from_secs(30))
            )))
            .is_err()
        );
        assert_eq!(memory.usage().used, baseline);
        control.state().unwrap();
        control.key_dependency_capture().unwrap();
        provider.mode.store(0, Ordering::Relaxed);
        snapshot
            .verify_with_resources(
                &store.governor,
                &verification_memory,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        assert_eq!(memory.usage().used, baseline);
    });
}

#[test]
fn last_snapshot_drop_never_waits_for_main_runtime_lock() {
    with_root(|root| {
        let (store, control) = configured(
            root,
            Arc::new(RotatingProvider::default()),
            SharedMemoryBudget::new(256 * 1024 * 1024),
        );
        let snapshot = capture(&control);
        let guard = control.runtime.lock().unwrap();
        let (tx, rx) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            drop(snapshot);
            tx.send(()).unwrap();
        });
        let early = rx.recv_timeout(Duration::from_secs(5));
        drop(guard);
        worker.join().unwrap();
        assert!(
            early.is_ok(),
            "last drop must only take the independent short registry lock"
        );
        drop(store);
    });
}

#[test]
fn source_only_snapshot_keeps_cumulative_io_limit_and_original_expired_endpoint() {
    with_root(|root| {
        let provider = Arc::new(RotatingProvider::default());
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let base = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let (io, _) = base
            .observe_operation(
                &memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1024 * 1024 * 1024,
                    maximum_metadata_operations: 10_000,
                },
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
        let store = EncryptedPackageStore::open(
            root,
            io,
            config(),
            provider.clone(),
            [1; 16],
            [2; 16],
            KEY_ID.into(),
            memory.clone(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let control = EncryptedSourceControl::initialize(
            store.clone(),
            vec![KEY_ID.into()],
            Digest::blake3(b"source-only-snapshot"),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let snapshot = control
            .capture_control_snapshot(Deadline::after(Duration::from_secs(30)))
            .unwrap();
        assert!(snapshot.retention_state().is_none());
        let bytes = control.state().unwrap().0.source.binding.physical_bytes;
        let (limited, observer) = base
            .observe_operation(
                &memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: bytes - 1,
                    maximum_metadata_operations: 10_000,
                },
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        let baseline = memory.usage().used;
        assert_eq!(
            snapshot
                .verify_with_resources(&limited, &memory, Deadline::after(Duration::from_secs(30)))
                .unwrap_err()
                .code,
            "IO_OPERATION_LIMIT"
        );
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 1);
        assert_eq!(memory.usage().used, baseline);
        assert_eq!(
            snapshot
                .verify_with_resources(&limited, &memory, Deadline::after(Duration::from_secs(30)))
                .unwrap_err()
                .code,
            "IO_OPERATION_LIMIT"
        );
        assert_eq!(
            provider.decrypts.load(Ordering::Relaxed),
            1,
            "retry cannot refill the original observer"
        );
        assert_eq!(memory.usage().used, baseline);
        assert_eq!(
            snapshot
                .verify_with_resources(&store.governor, &memory, Deadline::after(Duration::ZERO))
                .unwrap_err()
                .code,
            "DEADLINE_EXCEEDED"
        );
        drop(limited);
        drop(observer);
        snapshot
            .verify_with_resources(
                &store.governor,
                &memory,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 2);
    });
}
