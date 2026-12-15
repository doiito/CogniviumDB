//! Health must observe the original fence without waiting for its format owner.
use super::*;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Condvar, Mutex, atomic::AtomicUsize, mpsc};
use std::time::Duration;
mod automatic;
mod pressure;

#[derive(Default)]
struct Pause {
    entered: bool,
    released: bool,
}

struct PausedProvider {
    inner: TestProvider,
    armed: AtomicBool,
    calls: AtomicUsize,
    delta_generates: AtomicUsize,
    pause_kind: AtomicUsize,
    pause: Mutex<Pause>,
    changed: Condvar,
}

impl PausedProvider {
    fn new() -> Self {
        Self {
            inner: TestProvider::new(),
            armed: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
            delta_generates: AtomicUsize::new(0),
            pause_kind: AtomicUsize::new(ObjectKind::Delta as usize),
            pause: Mutex::new(Pause::default()),
            changed: Condvar::new(),
        }
    }

    fn release(&self) {
        self.pause.lock().unwrap().released = true;
        self.changed.notify_all();
    }
}

impl KeyProvider for PausedProvider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if context[KMS_CONTEXT_BYTES - 1] == ObjectKind::Delta as u8 {
            self.delta_generates.fetch_add(1, Ordering::SeqCst);
        }
        if usize::from(context[KMS_CONTEXT_BYTES - 1]) == self.pause_kind.load(Ordering::SeqCst)
            && self.armed.swap(false, Ordering::SeqCst)
        {
            let mut pause = self.pause.lock().unwrap();
            pause.entered = true;
            self.changed.notify_all();
            while !pause.released {
                pause = self.changed.wait(pause).unwrap();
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
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.decrypt_data_key(key, wrapped, context)
    }
}

pub(super) fn storage(
    path: &Path,
    resources: StorageResources,
    provider: Arc<dyn KeyProvider>,
) -> Arc<LocalStorage> {
    write_root(path);
    let storage = LocalStorage::initialize_empty_encrypted_writable_with_resources(
        path,
        LocalStorageConfig::default(),
        resources,
        provider,
        trusted_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    Arc::new(storage)
}

#[test]
fn health_and_operational_snapshot_do_not_wait_for_actual_delta_provider() {
    let directory = tempfile::tempdir().unwrap();
    let resources = StorageResources::isolated(&LocalStorageConfig::default()).unwrap();
    let account = resources.metadata_memory().clone();
    let device = resources.device_io().clone();
    let provider = Arc::new(PausedProvider::new());
    let storage = storage(directory.path(), resources, provider.clone());
    let batch = MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse("health-during-freeze").unwrap(),
            type_url: "health.during.freeze".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: vec![3; 8],
        }],
    };
    let prepared = storage.prepare(&batch).unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(1),
                durable_lsn: 1,
            },
        )
        .unwrap();
    provider.armed.store(true, Ordering::SeqCst);
    let freezing = storage.clone();
    let freeze = std::thread::spawn(move || freezing.flush_delta());
    let (pause, _) = provider
        .changed
        .wait_timeout_while(
            provider.pause.lock().unwrap(),
            Duration::from_secs(10),
            |p| !p.entered,
        )
        .unwrap();
    let entered = pause.entered;
    drop(pause);
    if !entered {
        provider.release();
        panic!("real Delta provider not reached: {:?}", freeze.join());
    }
    let baseline = account.usage().used;
    let pressure = account
        .reserve(account.usage().limit - baseline - 1)
        .unwrap();
    let held = (0..device.snapshot().unwrap().max_inflight_operations)
        .map(|ordinal| {
            device
                .acquire(
                    cognivium_resource_governor::IoRequest::metadata(
                        cognivium_resource_governor::IoClass::Bulk,
                        cognivium_resource_governor::WorkloadId(98_000 + ordinal as u64),
                    ),
                    cognivium_common::Deadline::unbounded(),
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    let before = device.snapshot().unwrap();
    let calls = provider.calls.load(Ordering::SeqCst);
    let (send, receive) = mpsc::channel();
    let observing = storage.clone();
    let observer = std::thread::spawn(move || {
        let _ = send.send((
            observing.publication_status(),
            observing.ensure_write_healthy(),
            observing.is_write_healthy(),
            observing.encrypted_operational_snapshot(),
        ));
    });
    let concurrent = receive.recv_timeout(Duration::from_secs(5));
    let after = device.snapshot().unwrap();
    let calls_after = provider.calls.load(Ordering::SeqCst);
    drop(held);
    drop(pressure);
    provider.release();
    observer.join().unwrap();
    let frozen = freeze.join().unwrap();
    let late = receive.try_recv();
    eprintln!("actual-Delta health concurrent={concurrent:?} late={late:?} freeze={frozen:?}");
    let (status, healthy, writable, snapshot) =
        concurrent.expect("health waited for real Delta KMS");
    assert!(!status.recovery_required && healthy.is_ok() && writable);
    let snapshot = snapshot.unwrap();
    assert_eq!(snapshot.logical_head, CommitSeq(1));
    assert!(!snapshot.publication.recovery_required);
    assert_eq!(
        snapshot.metadata_scan_memory.used,
        account.usage().limit - 1
    );
    assert_eq!(before.classes, after.classes);
    assert_eq!(calls, calls_after);
    assert_eq!(provider.delta_generates.load(Ordering::SeqCst), 1);
    assert!(frozen.unwrap());
    drop(storage);
    assert_eq!(account.usage().used, 0);
}

#[test]
fn health_observes_the_shared_fence_at_every_phase_without_owner_access() {
    for phase in [
        PublicationPhase::PointerReplace,
        PublicationPhase::DirectorySync,
        PublicationPhase::MemoryInstall,
        PublicationPhase::DataWrite,
        PublicationPhase::DataSync,
        PublicationPhase::RotationRead,
        PublicationPhase::FileCreate,
        PublicationPhase::FileSync,
        PublicationPhase::RecoverySync,
    ] {
        let directory = tempfile::tempdir().unwrap();
        let resources = StorageResources::isolated(&LocalStorageConfig::default()).unwrap();
        let storage = storage(directory.path(), resources, Arc::new(TestProvider::new()));
        let fence = storage.encrypted_physical.as_ref().unwrap().fence();
        drop(fence.begin_io(phase).unwrap());
        let status = storage.publication_status();
        assert_eq!(status.first_failed_phase, Some(phase));
        assert!(status.recovery_required && !storage.is_write_healthy());
        assert_eq!(
            storage.ensure_write_healthy().unwrap_err().code,
            "STORAGE_RECOVERY_REQUIRED"
        );
        assert_eq!(storage.publication_status(), status);
    }
}

#[test]
fn health_preserves_owner_on_normal_error_and_fences_unwound_handoff_without_mutex_poison() {
    let directory = tempfile::tempdir().unwrap();
    let resources = StorageResources::isolated(&LocalStorageConfig::default()).unwrap();
    let storage = storage(directory.path(), resources, Arc::new(TestProvider::new()));
    let runtime = storage.encrypted_runtime.as_ref().unwrap();
    {
        let mut owner = runtime.lock().unwrap();
        let result: Result<()> = owner.with_owner(&storage, |_, _| {
            Err(StableError::new(
                "TEST_PREPARE_REJECTED",
                "no physical handoff",
            ))
        });
        assert_eq!(result.unwrap_err().code, "TEST_PREPARE_REJECTED");
        assert!(!owner.recovery_status().recovery_required);
    }
    assert!(storage.is_write_healthy());
    {
        let mut owner = runtime.lock().unwrap();
        let unwind = catch_unwind(AssertUnwindSafe(|| {
            let _: Result<()> = owner.with_owner(&storage, |_, _| panic!("lost borrowed owner"));
        }));
        assert!(unwind.is_err());
        assert!(owner.recovery_status().recovery_required);
    }
    assert!(!runtime.is_poisoned());
    assert_eq!(
        storage.publication_status().first_failed_phase,
        Some(PublicationPhase::MemoryInstall)
    );
    assert_eq!(
        storage.ensure_write_healthy().unwrap_err().code,
        "STORAGE_RECOVERY_REQUIRED"
    );
}

#[test]
fn health_fails_closed_on_runtime_poison_without_an_active_owner_handoff() {
    let directory = tempfile::tempdir().unwrap();
    let resources = StorageResources::isolated(&LocalStorageConfig::default()).unwrap();
    let storage = storage(directory.path(), resources, Arc::new(TestProvider::new()));
    let runtime = storage.encrypted_runtime.as_ref().unwrap();
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _owner = runtime.lock().unwrap();
            panic!("poison without a handoff");
        }))
        .is_err()
    );
    assert!(runtime.is_poisoned());
    assert_eq!(
        storage.publication_status().first_failed_phase,
        Some(PublicationPhase::MemoryInstall)
    );
    assert!(!storage.is_write_healthy());
    assert_eq!(
        storage.ensure_write_healthy().unwrap_err().code,
        "STORAGE_RECOVERY_REQUIRED"
    );
}
