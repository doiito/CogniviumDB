//! Actual automatic-freeze provider inventory, progress and failure recovery.
use super::*;
use crate::engine::test_tempdir as tempfile;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Event {
    generate: bool,
    kind: u8,
}
const INVENTORY: [Event; 4] = [
    Event {
        generate: true,
        kind: ObjectKind::Delta as u8,
    },
    Event {
        generate: false,
        kind: ObjectKind::Delta as u8,
    },
    Event {
        generate: true,
        kind: ObjectKind::Control as u8,
    },
    Event {
        generate: true,
        kind: ObjectKind::Control as u8,
    },
];
const PAUSE: usize = 1;
const DENY: usize = 2;
const PANIC: usize = 3;

#[path = "phases/pressure.rs"]
mod pressure;

#[derive(Default)]
struct PhaseProvider {
    inner: Provider,
    enabled: AtomicBool,
    target: AtomicUsize,
    action: AtomicUsize,
    events: Mutex<Vec<Event>>,
    pause: Mutex<super::Pause>,
    changed: Condvar,
}
impl PhaseProvider {
    fn arm(&self, target: usize, action: usize) {
        self.events.lock().unwrap().clear();
        self.target.store(target, Ordering::SeqCst);
        self.action.store(action, Ordering::SeqCst);
        self.enabled.store(true, Ordering::SeqCst);
    }
    fn observe(&self, event: Event) -> std::result::Result<(), KeyProviderError> {
        if !self.enabled.load(Ordering::SeqCst) {
            return Ok(());
        }
        let ordinal = {
            let mut events = self.events.lock().unwrap();
            assert!(events.len() < 128, "bounded directed fixture inventory");
            events.push(event);
            events.len()
        };
        if self
            .target
            .compare_exchange(ordinal, usize::MAX, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Ok(());
        }
        match self.action.load(Ordering::SeqCst) {
            PAUSE => {
                let mut pause = self.pause.lock().unwrap();
                pause.entered = true;
                self.changed.notify_all();
                while !pause.released {
                    pause = self.changed.wait(pause).unwrap();
                }
                Ok(())
            }
            DENY => Err(KeyProviderError::Unavailable),
            PANIC => panic!("actual automatic Storage provider unwind {ordinal}/{event:?}"),
            _ => Ok(()),
        }
    }
    fn wait(&self) -> bool {
        let (pause, _) = self
            .changed
            .wait_timeout_while(self.pause.lock().unwrap(), Duration::from_secs(10), |p| {
                !p.entered
            })
            .unwrap();
        pause.entered
    }
    fn release(&self) {
        self.pause.lock().unwrap().released = true;
        self.changed.notify_all();
    }
}
impl KeyProvider for PhaseProvider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        self.observe(Event {
            generate: true,
            kind: context[KMS_CONTEXT_BYTES - 1],
        })?;
        self.inner.generate_data_key(key, context)
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.observe(Event {
            generate: false,
            kind: context[KMS_CONTEXT_BYTES - 1],
        })?;
        self.inner.decrypt_data_key(key, wrapped, context)
    }
}

struct Fixture {
    database: Option<Arc<EncryptedDatabase>>,
    provider: Arc<PhaseProvider>,
    config: DatabaseConfig,
    root: Option<tempfile::TempDir>,
}
impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let mut config = DatabaseConfig::new(root.path()).with_encryption(
            DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
        );
        config.storage.freeze_rows = 1;
        let provider = Arc::new(PhaseProvider::default());
        let runtime = DatabaseRuntime::default()
            .with_encryption_key_provider(provider.clone())
            .unwrap();
        let database = Arc::new(EncryptedDatabase::open(config.clone(), runtime).unwrap());
        Self {
            database: Some(database),
            provider,
            config,
            root: Some(root),
        }
    }
    fn db(&self) -> &Arc<EncryptedDatabase> {
        self.database.as_ref().unwrap()
    }
    fn reopen(&mut self) {
        drop(self.database.take());
        self.provider.enabled.store(false, Ordering::SeqCst);
        let runtime = DatabaseRuntime::default()
            .with_encryption_key_provider(self.provider.clone())
            .unwrap();
        self.database = Some(Arc::new(
            EncryptedDatabase::open(self.config.clone(), runtime).unwrap(),
        ));
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(root) = self.root.take()
        {
            eprintln!(
                "retained automatic-freeze failure root {}",
                root.keep().display()
            );
        }
    }
}
fn original(database: &EncryptedDatabase) -> Result<IngestResponse> {
    database.ingest(
        "tenant-phases",
        "original-phase-ingest",
        crate::engine::tests::input(),
    )
}
fn assert_heads(database: &EncryptedDatabase, head: u64, ready: bool) {
    let metrics = database.metrics().unwrap();
    assert_eq!(
        (metrics.wal_head, metrics.storage_head, metrics.state_head),
        (head, head, head)
    );
    assert_eq!(metrics.ready, ready);
    assert!(!metrics.storage.prepared_write_pending);
    assert_eq!(metrics.transaction_memory.used, 0);
}

#[test]
fn automatic_freeze_actual_provider_inventory_is_delta_generate_decrypt_and_two_control_generates()
{
    let f = Fixture::new();
    f.provider.arm(0, 0);
    let response = original(f.db()).unwrap();
    let events = f.provider.events.lock().unwrap().clone();
    eprintln!("automatic-freeze actual inventory={events:?}");
    assert_eq!(events, INVENTORY);
    assert_eq!(response.commit_seq, 1);
    assert_heads(f.db(), 1, true);
}

#[test]
fn automatic_freeze_every_actual_provider_phase_releases_metrics_and_independent_commit() {
    for (index, event) in INVENTORY.iter().enumerate() {
        let f = Fixture::new();
        f.provider.arm(index + 1, PAUSE);
        let database = f.db().clone();
        let primary = std::thread::spawn(move || original(&database));
        let entered = f.provider.wait();
        let (send, receive) = mpsc::channel();
        let database = f.db().clone();
        let independent = std::thread::spawn(move || {
            let started = std::time::Instant::now();
            let metrics = database.metrics().map(|m| {
                (
                    m.ready,
                    m.wal_head,
                    m.storage_head,
                    m.state_head,
                    m.storage.prepared_write_pending,
                )
            });
            let metrics_us = started.elapsed().as_micros();
            let response = database.ingest(
                "tenant-phase-other",
                "independent-phase-ingest",
                crate::engine::tests::input(),
            );
            let _ = send.send((metrics, response, metrics_us, started.elapsed().as_micros()));
        });
        let concurrent = receive.recv_timeout(Duration::from_secs(5));
        f.provider.release();
        independent.join().unwrap();
        let primary = primary.join().unwrap();
        let late = receive.try_recv();
        eprintln!(
            "automatic-freeze pause ordinal={} event={event:?} entered={entered} concurrent={concurrent:?} late={late:?} original={primary:?}",
            index + 1
        );
        assert!(entered, "actual provider phase not reached");
        let (metrics, response, _, _) =
            concurrent.expect("provider work held an ordinary request lock");
        assert_eq!(metrics.unwrap(), (true, 1, 1, 1, false));
        assert_eq!(response.unwrap().commit_seq, 2);
        assert_eq!(primary.unwrap().commit_seq, 1);
        assert_heads(f.db(), 2, true);
        let events = f.provider.events.lock().unwrap().clone();
        assert_eq!(&events[..index + 1], &INVENTORY[..index + 1]);
        let before = events.len();
        assert!(original(f.db()).unwrap().idempotent_replay);
        assert_eq!(f.provider.events.lock().unwrap().len(), before);
    }
}

#[test]
fn automatic_freeze_each_actual_provider_denial_and_unwind_reopens_one_exact_committed_ingest() {
    for action in [DENY, PANIC] {
        for (index, event) in INVENTORY.iter().enumerate() {
            let mut f = Fixture::new();
            f.provider.arm(index + 1, action);
            let database = f.db().clone();
            let result = std::thread::spawn(move || original(&database)).join();
            eprintln!(
                "automatic-freeze failure ordinal={} event={event:?} action={action} result={result:?}",
                index + 1
            );
            if action == PANIC {
                assert!(result.is_err());
            } else {
                assert_eq!(result.unwrap().unwrap().commit_seq, 1);
            }
            assert_eq!(*f.provider.events.lock().unwrap(), INVENTORY[..index + 1]);
            assert_heads(f.db(), 1, action == DENY && index == 0);
            f.reopen();
            assert_heads(f.db(), 1, true);
            f.provider.arm(0, 0);
            let response = original(f.db()).unwrap();
            assert!(response.idempotent_replay && response.commit_seq == 1);
            assert!(f.provider.events.lock().unwrap().is_empty());
            f.reopen();
            assert_heads(f.db(), 1, true);
        }
    }
}

#[test]
fn automatic_contention_cleanup_error_and_unwind_keep_a_sticky_fence_and_reopen_exact_commit() {
    use cognivium_storage_api::{Mutation, MutationBatch, MutationOperation, StorageEngine};
    use cognivium_storage_local::{FaultAction, FaultPoint};
    for action in [FaultAction::Error, FaultAction::Panic] {
        let mut f = Fixture::new();
        let storage = f.db().runtime.test_storage_owner().unwrap();
        let controller = storage.fault_controller();
        controller
            .arm(FaultPoint::EncryptedRunDiscarded, 1, action)
            .unwrap();
        f.provider.arm(4, PAUSE);
        let database = f.db().clone();
        let primary = std::thread::spawn(move || original(&database));
        let entered = f.provider.wait();
        let pending = storage.prepare(&MutationBatch {
            mutations: vec![Mutation {
                resource_id: cognivium_types::ResourceId::parse("cancel-uncommitted-probe")
                    .unwrap(),
                type_url: "cancel.uncommitted".into(),
                schema_version: 1,
                operation: MutationOperation::Put,
                payload: vec![9; 8],
            }],
        });
        f.provider.release();
        let result = primary.join();
        eprintln!(
            "automatic discard-after-unlink action={action:?} entered={entered} result={result:?}"
        );
        assert!(entered);
        let pending = pending.unwrap();
        drop(pending);
        assert!(controller.was_triggered());
        match action {
            FaultAction::Error => assert_eq!(result.unwrap().unwrap().commit_seq, 1),
            FaultAction::Panic => assert!(result.is_err()),
            _ => unreachable!(),
        }
        assert_heads(f.db(), 1, false);
        drop(storage);
        f.reopen();
        assert_heads(f.db(), 1, true);
        f.provider.arm(0, 0);
        let response = original(f.db()).unwrap();
        assert!(response.idempotent_replay && response.commit_seq == 1);
        assert!(f.provider.events.lock().unwrap().is_empty());
        f.reopen();
        assert_heads(f.db(), 1, true);
    }
}
