use super::*;
use std::sync::{Condvar, Mutex, atomic::AtomicUsize, mpsc};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Event {
    pub generate: bool,
    pub kind: u8,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum KeyFailure {
    Unavailable,
    Denied,
    Panic,
}

pub(super) struct PhaseProvider {
    inner: TestProvider,
    pub calls: AtomicUsize,
    pub events: Mutex<Vec<Event>>,
    target: AtomicUsize,
    failure: Mutex<Option<(usize, KeyFailure)>>,
    pause: Mutex<super::super::super::Pause>,
    changed: Condvar,
}

impl PhaseProvider {
    fn new() -> Self {
        Self {
            inner: TestProvider::new(),
            calls: AtomicUsize::new(0),
            events: Mutex::new(Vec::new()),
            target: AtomicUsize::new(0),
            failure: Mutex::default(),
            pause: Mutex::new(super::super::super::Pause::default()),
            changed: Condvar::new(),
        }
    }

    pub fn fail_on(&self, ordinal: usize, failure: KeyFailure) {
        *self.failure.lock().unwrap() =
            Some((self.calls.load(Ordering::SeqCst) + ordinal, failure));
    }

    fn observe(
        &self,
        generate: bool,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<(), KeyProviderError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        self.events.lock().unwrap().push(Event {
            generate,
            kind: context[KMS_CONTEXT_BYTES - 1],
        });
        let failure = *self.failure.lock().unwrap();
        if let Some((target, failure)) = failure
            && target == call
        {
            return match failure {
                KeyFailure::Unavailable => Err(KeyProviderError::Unavailable),
                KeyFailure::Denied => Err(KeyProviderError::AccessDenied),
                KeyFailure::Panic => panic!("injected key service unwind at call {call}"),
            };
        }
        if self.target.load(Ordering::SeqCst) == call {
            let mut pause = self.pause.lock().unwrap();
            pause.entered = true;
            self.changed.notify_all();
            while !pause.released {
                pause = self.changed.wait(pause).unwrap();
            }
        }
        Ok(())
    }

    pub fn release(&self) {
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
        self.observe(true, context)?;
        self.inner.generate_data_key(key, context)
    }

    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.observe(false, context)?;
        self.inner.decrypt_data_key(key, wrapped, context)
    }
}

pub(super) struct Fixture {
    pub storage: Arc<LocalStorage>,
    pub provider: Arc<PhaseProvider>,
    pub config: LocalStorageConfig,
    pub root: Root,
}

impl Fixture {
    pub fn new() -> Self {
        Self::with_config(LocalStorageConfig {
            freeze_rows: 1,
            ..Default::default()
        })
    }

    pub fn with_config(config: LocalStorageConfig) -> Self {
        let root = Root::new();
        write_root(root.path());
        let provider = Arc::new(PhaseProvider::new());
        let storage = Arc::new(
            LocalStorage::initialize_empty_encrypted_writable_with_resources(
                root.path(),
                config.clone(),
                StorageResources::isolated(&config).unwrap(),
                provider.clone(),
                trusted_root(),
            )
            .unwrap(),
        );
        storage
            .finish_encrypted_writable_replay_verified(CommitSeq(0))
            .unwrap();
        for value in 1..=4 {
            commit(&storage, &batch(value), value);
            assert!(storage.flush_delta().unwrap());
        }
        assert_eq!(storage.read_state().unwrap().file_view.runs.len(), 4);
        Self {
            storage,
            provider,
            config,
            root,
        }
    }

    pub fn namespace(&self) -> Vec<(std::ffi::OsString, [u8; 32])> {
        let mut files = fs::read_dir(self.root.path().join("base"))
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
        files.sort_by(|left, right| left.0.cmp(&right.0));
        files
    }

    pub fn history(&self, head: u8) {
        let id = batch(1).mutations.remove(0).resource_id;
        for value in 1..=head {
            assert_eq!(
                self.storage
                    .snapshot(CommitSeq(u64::from(value)))
                    .unwrap()
                    .get(&id)
                    .unwrap(),
                Some(vec![value; 8])
            );
        }
    }

    pub fn reopen(self, head: u8, generation: Option<u64>) {
        self.reopen_verified(head, generation, false);
    }

    pub fn reopen_and_retry_compaction(self, head: u8, generation: u64) {
        self.reopen_verified(head, Some(generation), true);
    }

    fn reopen_verified(self, head: u8, generation: Option<u64>, retry_compaction: bool) {
        let Self {
            storage,
            provider,
            config,
            root,
        } = self;
        drop(storage);
        let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
            root.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
            provider.as_ref(),
            trusted_root(),
        )
        .unwrap();
        assert_eq!(readonly.head().unwrap(), CommitSeq(u64::from(head)));
        if let Some(generation) = generation {
            assert_eq!(
                readonly.read_state().unwrap().file_view.manifest.generation,
                generation
            );
        }
        let id = batch(1).mutations.remove(0).resource_id;
        for value in 1..=head {
            assert_eq!(
                readonly
                    .snapshot(CommitSeq(u64::from(value)))
                    .unwrap()
                    .get(&id)
                    .unwrap(),
                Some(vec![value; 8])
            );
        }
        drop(readonly);
        let writable = LocalStorage::open_existing_encrypted_writable_with_resources(
            root.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
            provider,
            trusted_root(),
        )
        .unwrap();
        writable
            .finish_encrypted_writable_replay_verified(CommitSeq(u64::from(head)))
            .unwrap();
        assert!(writable.is_write_healthy());
        if let Some(generation) = generation {
            assert_eq!(
                writable.read_state().unwrap().file_view.manifest.generation,
                generation
            );
        }
        if retry_compaction {
            writable.finish_encrypted_commit_maintenance().unwrap();
            assert!(writable.is_write_healthy());
            assert_eq!(writable.read_state().unwrap().compactions_total, 1);
            assert_eq!(
                writable.read_state().unwrap().file_view.manifest.generation,
                generation.unwrap() + 1
            );
        }
        for value in 1..=head {
            assert_eq!(
                writable
                    .snapshot(CommitSeq(u64::from(value)))
                    .unwrap()
                    .get(&id)
                    .unwrap(),
                Some(vec![value; 8])
            );
        }
    }
}

pub(super) struct Running {
    provider: Arc<PhaseProvider>,
    worker: Option<std::thread::JoinHandle<Result<()>>>,
    pub done: mpsc::Receiver<()>,
}

impl Running {
    pub fn start(fixture: &Fixture, offset: usize) -> Self {
        Self::start_with_endpoint(fixture, offset, None)
    }

    pub fn start_until(
        fixture: &Fixture,
        offset: usize,
        deadline: cognivium_common::Deadline,
    ) -> Self {
        Self::start_with_endpoint(fixture, offset, Some(deadline))
    }

    fn start_with_endpoint(
        fixture: &Fixture,
        offset: usize,
        deadline: Option<cognivium_common::Deadline>,
    ) -> Self {
        let provider = fixture.provider.clone();
        let target = provider.calls.load(Ordering::SeqCst) + offset;
        provider.target.store(target, Ordering::SeqCst);
        let storage = fixture.storage.clone();
        let (sender, done) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            let result = match deadline {
                Some(deadline) => storage
                    .device_io
                    .run_with_write_deadline(Some(deadline), || {
                        storage.finish_encrypted_commit_maintenance()
                    }),
                None => storage.finish_encrypted_commit_maintenance(),
            };
            let _ = sender.send(());
            result
        });
        let running = Self {
            provider,
            worker: Some(worker),
            done,
        };
        let (pause, _) = running
            .provider
            .changed
            .wait_timeout_while(
                running.provider.pause.lock().unwrap(),
                Duration::from_secs(10),
                |pause| !pause.entered,
            )
            .unwrap();
        let entered = pause.entered;
        drop(pause);
        if !entered {
            let result = running.finish();
            panic!("automatic maintenance provider offset {offset} not reached: {result:?}");
        }
        running
    }

    pub fn finish(mut self) -> std::thread::Result<Result<()>> {
        self.provider.release();
        self.worker.take().unwrap().join()
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.provider.release();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

pub(super) fn inventory() -> Vec<Event> {
    let f = Fixture::new();
    let _old = f.storage.snapshot(CommitSeq(1)).unwrap();
    let _backup = f.storage.capture_encrypted_backup_snapshot().unwrap();
    let start = f.provider.events.lock().unwrap().len();
    f.storage.finish_encrypted_commit_maintenance().unwrap();
    assert_eq!(f.storage.read_state().unwrap().compactions_total, 1);
    assert_eq!(f.storage.read_state().unwrap().file_view.runs.len(), 1);
    let events = f.provider.events.lock().unwrap()[start..].to_vec();
    assert_eq!(
        events,
        vec![
            Event {
                generate: true,
                kind: ObjectKind::Delta as u8
            },
            Event {
                generate: false,
                kind: ObjectKind::Delta as u8
            },
            Event {
                generate: true,
                kind: ObjectKind::Control as u8
            },
            Event {
                generate: true,
                kind: ObjectKind::Control as u8
            },
        ]
    );
    events
}
