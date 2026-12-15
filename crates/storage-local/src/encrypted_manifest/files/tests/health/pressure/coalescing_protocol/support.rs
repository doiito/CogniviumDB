use super::*;
use cognivium_common::{Deadline, MemoryReservation};
use cognivium_storage_api::PreparedWrite;
use cognivium_testkit::fault::{FaultController, FaultPause};
use std::sync::mpsc;
mod phase_observer;
use phase_observer::PhaseObserver;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Event(pub bool, pub u8);
const DATA_GENERATE: Event = Event(true, ObjectKind::Delta as u8);
const DATA_DECRYPT: Event = Event(false, ObjectKind::Delta as u8);
const CONTROL_GENERATE: Event = Event(true, ObjectKind::Control as u8);

pub(super) const PHASES: [(Event, usize); 8] = [
    (DATA_GENERATE, 1),
    (DATA_DECRYPT, 1),
    (CONTROL_GENERATE, 1),
    (CONTROL_GENERATE, 2),
    (DATA_GENERATE, 2),
    (DATA_DECRYPT, 2),
    (CONTROL_GENERATE, 3),
    (CONTROL_GENERATE, 4),
];

pub(super) struct Provider {
    inner: TestProvider,
    pub controller: FaultController<Event>,
    events: Mutex<Vec<Event>>,
    observer: PhaseObserver,
}

impl Provider {
    pub fn events(&self) -> Vec<Event> {
        self.events.lock().unwrap().clone()
    }

    fn call<T>(
        &self,
        generate: bool,
        context: &[u8; KMS_CONTEXT_BYTES],
        operation: impl FnOnce() -> std::result::Result<T, KeyProviderError>,
    ) -> std::result::Result<T, KeyProviderError> {
        let event = Event(generate, context[KMS_CONTEXT_BYTES - 1]);
        let ordinal = {
            let mut events = self.events.lock().unwrap();
            events.push(event);
            events.len()
        };
        self.observer.event("provider_enter", event, ordinal, None);
        let result = self
            .controller
            .hit(event)
            .map_err(|_| KeyProviderError::Unavailable)
            .and_then(|()| operation());
        self.observer
            .event("provider_exit", event, ordinal, Some(result.is_ok()));
        result
    }
}

impl KeyProvider for Provider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        self.call(true, context, || self.inner.generate_data_key(key, context))
    }

    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.call(false, context, || {
            self.inner.decrypt_data_key(key, wrapped, context)
        })
    }
}

struct Root(Option<tempfile::TempDir>);
impl Drop for Root {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "retained_pressure_merge_protocol_root={}",
                self.0.take().unwrap().keep().display()
            );
        }
    }
}

pub(super) struct Fixture {
    pub storage: Arc<LocalStorage>,
    pub provider: Arc<Provider>,
    config: LocalStorageConfig,
    root: Root,
}

pub(super) fn changes(value: u8) -> MutationBatch {
    let mut input = batch(value, if value == 9 { 64 * 1024 } else { 8 });
    input.mutations[0].resource_id = ResourceId::parse("pressure-protocol-original-row").unwrap();
    input
}

impl Fixture {
    pub fn new() -> Self {
        let root = Root(Some(tempfile::tempdir().unwrap()));
        let path = root.0.as_ref().unwrap().path();
        let database = path.join("database");
        fs::create_dir(&database).unwrap();
        let config = LocalStorageConfig::default();
        assert_eq!(
            (
                config.compaction_fan_in,
                config.range_source_hard_limit,
                config.l0_hard_runs,
                config.max_active_runs
            ),
            (4, 8, 16, 64)
        );
        let provider = Arc::new(Provider {
            inner: TestProvider::new(),
            controller: FaultController::default(),
            events: Mutex::new(Vec::new()),
            observer: PhaseObserver::default(),
        });
        let storage = super::super::super::storage(
            &database,
            StorageResources::isolated(&config).unwrap(),
            provider.clone(),
        );
        for value in 1..=8 {
            publish(
                &storage,
                storage.prepare(&changes(value)).unwrap(),
                u64::from(value),
            );
            assert!(storage.flush_delta().unwrap());
        }
        for (name, value) in [
            ("committed-nine.payload", 9),
            ("pending-ten.payload", 10),
            ("concurrent-ten.payload", 77),
        ] {
            fs::write(path.join(name), &changes(value).mutations[0].payload).unwrap();
        }
        Self {
            storage,
            provider,
            config,
            root,
        }
    }

    pub fn begin_phase_observation(
        &self,
        phase: usize,
        later: Option<Deadline>,
        original: Deadline,
    ) {
        self.provider.observer.begin(
            self.root.0.as_ref().unwrap().path(),
            phase,
            later.is_some(),
            original,
            &self.storage.device_io,
        );
    }

    pub fn observe_phase(&self, stage: &'static str) {
        self.provider.observer.stage(stage);
    }

    pub fn end_phase_observation(&self) {
        self.provider.observer.finish();
    }

    pub fn capture(
        &self,
        deadline: Option<Deadline>,
    ) -> (Box<EncryptedPreparePressure>, MemoryReservation) {
        publish(&self.storage, self.storage.prepare(&changes(9)).unwrap(), 9);
        let before = self.storage.maintenance_snapshot().unwrap();
        assert_eq!(
            (
                before.logical_head,
                before.durable_delta_watermark,
                before.freezes_total,
                before.compactions_total,
                before.range_sources.peak
            ),
            (CommitSeq(9), CommitSeq(8), 8, 0, 8)
        );
        capture_under_original_account(&self.storage, &self.provider, deadline)
    }

    pub fn namespace(&self) -> Vec<(std::ffi::OsString, [u8; 32])> {
        let path = self.root.0.as_ref().unwrap().path().join("database/base");
        let mut rows = fs::read_dir(path)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                assert!(entry.file_type().unwrap().is_file());
                (
                    entry.file_name(),
                    *blake3::hash(&fs::read(entry.path()).unwrap()).as_bytes(),
                )
            })
            .collect::<Vec<_>>();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows
    }

    pub fn history(&self, head: u8, tenth: Option<u8>) {
        history(&self.storage, head, tenth);
    }

    pub fn reopen(self, tenth: Option<u8>, retry: bool) {
        let Self {
            storage,
            provider,
            config,
            root,
        } = self;
        let account = storage.metadata_memory.clone();
        drop(storage);
        assert_eq!(account.usage().used, 0);
        let database = root.0.as_ref().unwrap().path().join("database");
        let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
            &database,
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
            provider.as_ref(),
            trusted_root(),
        )
        .unwrap();
        assert_eq!(readonly.head().unwrap(), CommitSeq(8));
        history(&readonly, 8, None);
        drop(readonly);
        let writable = LocalStorage::open_existing_encrypted_writable_with_resources(
            &database,
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
            provider.clone(),
            trusted_root(),
        )
        .unwrap();
        for (seq, value) in [(9, Some(9)), (10, tenth)] {
            if let Some(value) = value {
                writable
                    .replay_encrypted_writable_verified(
                        &changes(value),
                        CommitReceipt {
                            commit_seq: CommitSeq(seq),
                            durable_lsn: seq,
                        },
                    )
                    .unwrap();
            }
        }
        let head = if tenth.is_some() { 10 } else { 9 };
        writable
            .finish_encrypted_writable_replay_verified(CommitSeq(u64::from(head)))
            .unwrap();
        assert!(writable.is_write_healthy());
        history(&writable, head, tenth);
        if retry {
            assert!(tenth.is_none());
            let (ticket, held) = capture_under_original_account(&writable, &provider, None);
            let write = writable
                .resume_encrypted_prepare(*ticket, &changes(10), None)
                .unwrap();
            let status = writable.maintenance_snapshot().unwrap();
            assert_eq!(
                (
                    status.logical_head,
                    status.durable_delta_watermark,
                    status.freezes_total
                ),
                (CommitSeq(9), CommitSeq(9), 1)
            );
            assert!(status.compactions_total <= 1);
            publish(&writable, write, 10);
            history(&writable, 10, Some(10));
            drop(held);
        }
    }
}

fn capture_under_original_account(
    storage: &LocalStorage,
    provider: &Provider,
    deadline: Option<Deadline>,
) -> (Box<EncryptedPreparePressure>, MemoryReservation) {
    let usage = storage.delta_budget.usage();
    let held = storage
        .delta_budget
        .reserve(usage.limit - usage.used - 1)
        .unwrap();
    let before = provider.events();
    let ticket = match storage
        .prepare_encrypted_commit(&changes(10), deadline)
        .unwrap()
    {
        EncryptedPrepare::Pressure(ticket) => ticket,
        EncryptedPrepare::Admitted(_) => {
            panic!("original Delta account must refuse the real candidate")
        }
    };
    assert_eq!(provider.events(), before);
    assert!(
        !storage
            .encrypted_operational_snapshot()
            .unwrap()
            .prepared_write_pending
    );
    (ticket, held)
}

fn history(storage: &LocalStorage, head: u8, tenth: Option<u8>) {
    for seq in 1..=head {
        let value = if seq == 10 { tenth.unwrap() } else { seq };
        assert_eq!(
            storage
                .snapshot(CommitSeq(u64::from(seq)))
                .unwrap()
                .get(&changes(1).mutations[0].resource_id)
                .unwrap(),
            Some(changes(value).mutations.remove(0).payload)
        );
    }
}

pub(super) fn backup(snapshot: crate::EncryptedStorageBackupSnapshot) {
    let snapshot = snapshot.authenticate().unwrap();
    assert_eq!(
        (snapshot.logical_head(), snapshot.durable_head()),
        (CommitSeq(8), CommitSeq(8))
    );
    for file in snapshot.files() {
        let mut digest = blake3::Hasher::new();
        let mut buffer = [0_u8; 8192];
        let mut offset = 0;
        while offset < file.bytes() {
            let count = usize::try_from((file.bytes() - offset).min(buffer.len() as u64)).unwrap();
            let read = file
                .pinned_source()
                .read_at(&mut buffer[..count], offset)
                .unwrap();
            assert!(read > 0 && read <= count);
            digest.update(&buffer[..read]);
            offset += u64::try_from(read).unwrap();
        }
        assert_eq!(*digest.finalize().as_bytes(), file.digest());
    }
}

pub(super) struct Running {
    pause: FaultPause,
    worker: Option<std::thread::JoinHandle<Result<Box<dyn PreparedWrite>>>>,
    pub done: mpsc::Receiver<()>,
}

impl Running {
    pub fn start(
        f: &Fixture,
        ticket: Box<EncryptedPreparePressure>,
        phase: usize,
        later: Option<Deadline>,
    ) -> Self {
        let (event, occurrence) = PHASES[phase];
        let pause = f
            .provider
            .controller
            .arm_releasable_pause(event, occurrence)
            .unwrap();
        let storage = f.storage.clone();
        let (sender, done) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            let result = storage.resume_encrypted_prepare(*ticket, &changes(10), later);
            let _ = sender.send(());
            result
        });
        let running = Self {
            pause,
            worker: Some(worker),
            done,
        };
        if !running
            .pause
            .wait_until_entered(Duration::from_secs(10))
            .unwrap()
        {
            let result = running.finish();
            f.observe_phase("phase_entry_failed");
            f.end_phase_observation();
            panic!("actual pressure protocol phase {phase} not entered: {result:?}");
        }
        running
    }

    pub fn release(&self) {
        self.pause.release();
    }

    pub fn finish(mut self) -> std::thread::Result<Result<Box<dyn PreparedWrite>>> {
        self.release();
        self.worker.take().unwrap().join()
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.release();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
