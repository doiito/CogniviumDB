use super::*;
use std::sync::mpsc;
use std::time::Duration;

const TEST_CHANNEL_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug)]
struct IoKind(std::io::ErrorKind);

impl FileSyncBackend for IoKind {
    fn sync_all(&self, _: &File) -> std::io::Result<()> {
        Err(std::io::Error::new(self.0, "original kernel category"))
    }
}

#[test]
fn transient_io_category_survives_local_mapping_in_barrier_and_existing_metadata_entry() {
    for (kind, retryable) in [
        (std::io::ErrorKind::TimedOut, true),
        (std::io::ErrorKind::WouldBlock, true),
        (std::io::ErrorKind::WriteZero, true),
        (std::io::ErrorKind::PermissionDenied, false),
    ] {
        let fixture = Fixture::new();
        let operation = fixture.operation(100, Deadline::unbounded());
        let observations = Arc::new(Observations::default());
        let baseline = fixture.memory.usage().used;
        let error = operation
            .run(|| {
                fixture.store.publish_workspace_core(
                    seed(),
                    producer(Mode::Success, &observations),
                    Some((&fixture.memory, 2)),
                    &IoKind(kind),
                )
            })
            .unwrap_err();
        assert_eq!(error.code, "ARTIFACT_IO");
        assert_eq!(error.message, "original kernel category");
        assert_eq!(error.retryable, retryable);
        let legacy = operation
            .run(|| {
                crate::io::metadata::<()>(
                    &fixture.store.device_io,
                    IoContext::maintenance(),
                    || Err(std::io::Error::new(kind, "original kernel category")),
                )
            })
            .unwrap_err();
        assert_eq!(legacy, error);
        assert_eq!(fixture.memory.usage().used, baseline);
        fixture.clean();
        assert!(operation.seal().unwrap().failed_operations >= 2);
    }
}

#[test]
fn exhausted_original_metadata_cap_leaves_no_manifest_and_reopen_cleans_private_files() {
    let fixture = Fixture::new();
    let operation = fixture.operation(100, Deadline::unbounded());
    let baseline = fixture.memory.usage().used;
    let observations = Arc::new(Observations::default());
    *observations.exhaust_metadata.lock().unwrap() = Some(fixture.store.device_io.clone());
    let error = operation
        .run(|| {
            fixture.store.publish_workspace_with_sync(
                seed(),
                producer(Mode::Success, &observations),
                &fixture.memory,
                4,
            )
        })
        .unwrap_err();
    assert_eq!(error.code, "IO_OPERATION_LIMIT");
    let receipt = operation.seal().unwrap();
    assert_eq!(receipt.metadata_operations, 100);
    assert_eq!(observations.syncs.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.memory.usage().used, baseline);
    assert!(!fixture.store.generation_path(&seed().key).unwrap().exists());
    let private: Vec<_> = fs::read_dir(fixture.root.path().join("staging"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.file_name().unwrap() != ".layout-v1")
        .collect();
    assert_eq!(
        private.len(),
        1,
        "original cap must not be refilled for cleanup"
    );
    assert!(!private[0].join(MANIFEST_FILE).exists());
    assert!(private[0].join("a.data").exists());
    drop(
        LocalArtifactStore::open_with_resources(
            fixture.root.path(),
            fixture.store.device_io.clone(),
            crate::ArtifactLoadMemory::new(fixture.memory.clone()),
        )
        .unwrap(),
    );
    assert_eq!(operation.receipt().unwrap(), receipt);
    fixture.clean();
}

#[derive(Debug)]
struct HeldFailure {
    entered: mpsc::SyncSender<usize>,
    fail_release: Mutex<mpsc::Receiver<()>>,
    other_release: Mutex<mpsc::Receiver<()>>,
    next: AtomicUsize,
    panic: bool,
}

impl FileSyncBackend for HeldFailure {
    fn sync_all(&self, file: &File) -> std::io::Result<()> {
        let slot = self.next.fetch_add(1, Ordering::SeqCst);
        self.entered.send(slot).map_err(std::io::Error::other)?;
        let gate = if slot == 0 {
            &self.fail_release
        } else {
            &self.other_release
        };
        gate.lock()
            .unwrap()
            .recv_timeout(TEST_CHANNEL_TIMEOUT)
            .map_err(std::io::Error::other)?;
        if slot == 0 {
            if self.panic {
                std::panic::panic_any(476_u64);
            }
            return Err(std::io::Error::other(StableError::new(
                "HELD_ORIGINAL",
                "held failure",
            )));
        }
        file.sync_all()
    }
}

#[test]
fn failed_or_panicked_sync_waits_for_other_inflight_file_before_cleanup_and_fee_release() {
    for panic in [false, true] {
        let fixture = Fixture::new();
        let operation = fixture.operation(100, Deadline::unbounded());
        let baseline = fixture.memory.usage().used;
        let observations = Arc::new(Observations::default());
        let (entered_send, entered) = mpsc::sync_channel(2);
        let (fail_release, fail_gate) = mpsc::sync_channel(1);
        let (other_release, other_gate) = mpsc::sync_channel(1);
        let (done_send, done) = mpsc::sync_channel(1);
        let backend = HeldFailure {
            entered: entered_send,
            fail_release: Mutex::new(fail_gate),
            other_release: Mutex::new(other_gate),
            next: AtomicUsize::new(0),
            panic,
        };
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let result = catch_unwind(AssertUnwindSafe(|| {
                    operation.run(|| {
                        fixture.store.publish_workspace_core(
                            seed(),
                            producer(Mode::Success, &observations),
                            Some((&fixture.memory, 2)),
                            &backend,
                        )
                    })
                }));
                done_send.send(result).unwrap();
            });
            let mut slots = [
                entered.recv_timeout(TEST_CHANNEL_TIMEOUT).unwrap(),
                entered.recv_timeout(TEST_CHANNEL_TIMEOUT).unwrap(),
            ];
            slots.sort();
            assert_eq!(slots, [0, 1]);
            assert_eq!(operation.seal().unwrap_err().code, "IO_OPERATION_BUSY");
            let required = fixture
                .store
                .workspace_sync_memory_bytes(plan(), 2)
                .unwrap();
            assert_eq!(
                fixture.memory.usage().used,
                baseline
                    + required
                    + cognivium_resource_governor::directory_cleanup::FLAT_CLEANUP_MEMORY_BYTES
            );
            fail_release.send(()).unwrap();
            assert!(matches!(
                done.recv_timeout(Duration::from_millis(30)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ));
            // The other backend is still in flight: no cleanup or publication.
            assert_eq!(
                fixture.memory.usage().used,
                baseline
                    + required
                    + cognivium_resource_governor::directory_cleanup::FLAT_CLEANUP_MEMORY_BYTES
            );
            assert!(!fixture.store.generation_path(&seed().key).unwrap().exists());
            other_release.send(()).unwrap();
            let result = done.recv_timeout(TEST_CHANNEL_TIMEOUT).unwrap();
            if panic {
                assert_eq!(*result.unwrap_err().downcast::<u64>().unwrap(), 476);
            } else {
                assert_eq!(result.unwrap().unwrap_err().code, "HELD_ORIGINAL");
            }
            worker.join().unwrap();
        });
        assert_eq!(fixture.memory.usage().used, baseline);
        fixture.clean();
        let receipt = operation.seal().unwrap();
        assert_eq!(receipt.cancelled_operations, u64::from(panic));
        assert_eq!(receipt.failed_operations, u64::from(!panic));
    }
}

#[derive(Debug)]
struct Late {
    deadline: Deadline,
    calls: AtomicUsize,
}

impl FileSyncBackend for Late {
    fn sync_all(&self, file: &File) -> std::io::Result<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        std::thread::sleep(self.deadline.remaining() + Duration::from_millis(2));
        file.sync_all()
    }
}

#[test]
fn pending_barrier_late_completion_releases_handles_and_original_parent_without_success() {
    let fixture = Fixture::new();
    // Set up the original files before starting the deliberately short ledger.
    let first = File::create(fixture.root.path().join("late-a")).unwrap();
    let second = File::create(fixture.root.path().join("late-b")).unwrap();
    let deadline = Deadline::after(Duration::from_millis(100));
    let operation = fixture.operation(100, deadline);
    let baseline = fixture.memory.usage().used;
    let backend = Late {
        deadline,
        calls: AtomicUsize::new(0),
    };
    let error = operation
        .run(|| {
            let mut pending = PendingFinalSync::new(
                plan(),
                1,
                &fixture.memory,
                &fixture.store.device_io,
                IoContext::maintenance(),
            )?;
            pending.push(first)?;
            pending.push(second)?;
            pending.finish(&backend)
        })
        .unwrap_err();
    assert_eq!(error.code, "IO_OPERATION_DEADLINE");
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    assert_eq!(operation.seal().unwrap().metadata_operations, 1);
    assert_eq!(fixture.memory.usage().used, baseline);
    assert_eq!(
        fixture
            .store
            .device_io
            .snapshot()
            .unwrap()
            .inflight_operations,
        0
    );
}
