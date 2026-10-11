use super::*;
mod gate;
use crate::{
    DeviceIoOperationLimits, DeviceIoScopedOperation, IoGovernorConfig, IoOutcome, IoRequest,
};
use gate::TimedBarrier;
use std::{io::Write, sync::Arc, time::Duration};

struct Fixture {
    _root: tempfile::TempDir,
    files: Vec<File>,
    memory: SharedMemoryBudget,
    governor: DeviceIoGovernor,
    operation: DeviceIoScopedOperation,
}

impl Fixture {
    fn new(count: usize, metadata: u64, deadline: Deadline) -> Self {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let files = (0..count)
            .map(|index| {
                let mut file = File::create(root.path().join(format!("{index}.data"))).unwrap();
                file.write_all(&[index as u8; 1024]).unwrap();
                file
            })
            .collect();
        let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let operation = governor
            .observe_scoped_operation(
                &memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1024,
                    maximum_metadata_operations: metadata,
                },
                deadline,
            )
            .unwrap();
        Self {
            _root: root,
            files,
            memory,
            governor,
            operation,
        }
    }

    fn accounts(&self) -> SyncBarrierAccounts<'_> {
        SyncBarrierAccounts {
            memory: &self.memory,
            governor: &self.governor,
            context: IoContext::maintenance(),
            deadline: Deadline::unbounded(),
        }
    }

    fn settled(&self) {
        let state = self.governor.snapshot().unwrap();
        assert_eq!(state.inflight_operations, 0);
        assert_eq!(state.inflight_bytes, 0);
        assert_eq!(state.classes[&self.accounts().context.class].queued, 0);
    }
}

#[derive(Debug, Default)]
struct Spy(AtomicUsize);
impl FileSyncBackend for Spy {
    fn sync_all(&self, _: &File) -> io::Result<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn required_capture_refuses_unobserved_and_preserves_existing_maintenance_capture() {
    let fixture = Fixture::new(1, 1, Deadline::unbounded());
    assert!(fixture.governor.capture_write_operation().is_ok());
    assert_eq!(
        fixture
            .governor
            .capture_required_write_operation()
            .unwrap_err()
            .code,
        "IO_OPERATION_REQUIRED"
    );
    let spy = Spy::default();
    assert_eq!(
        DurabilityBarrier::default()
            .sync_files(&fixture.files, fixture.accounts(), &spy)
            .unwrap_err()
            .code,
        "IO_OPERATION_REQUIRED"
    );
    assert_eq!(spy.0.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.operation.receipt().unwrap(), Default::default());
}

#[test]
fn required_capture_transfers_same_account_without_refill_or_second_reservation() {
    let fixture = Fixture::new(1, 1, Deadline::unbounded());
    let used = fixture.memory.usage().used;
    let bound = fixture
        .operation
        .run(|| fixture.governor.capture_required_write_operation())
        .unwrap();
    assert!(bound.shares_domain(&fixture.governor));
    thread::scope(|scope| {
        scope
            .spawn(|| {
                bound
                    .acquire_default(IoRequest::metadata(
                        IoContext::maintenance().class,
                        IoContext::maintenance().workload,
                    ))
                    .unwrap()
                    .finish(0, IoOutcome::Success)
                    .unwrap()
            })
            .join()
            .unwrap();
    });
    assert_eq!(fixture.memory.usage().used, used);
    assert_eq!(fixture.operation.receipt().unwrap().metadata_operations, 1);
    assert_eq!(
        bound
            .acquire_default(IoRequest::metadata(
                IoContext::maintenance().class,
                IoContext::maintenance().workload
            ))
            .unwrap_err()
            .code,
        "IO_OPERATION_LIMIT"
    );
    fixture.operation.seal().unwrap();
    assert_eq!(
        bound.capture_required_write_operation().unwrap_err().code,
        "IO_OPERATION_SEALED"
    );
    fixture.settled();
}

#[test]
fn required_capture_refuses_domain_conflict_readonly_and_original_expiry() {
    let fixture = Fixture::new(1, 2, Deadline::unbounded());
    let other = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let independent = fixture
        .governor
        .observe_scoped_operation(
            &fixture.memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    let independent = independent
        .run(|| fixture.governor.capture_required_write_operation())
        .unwrap();
    fixture
        .operation
        .run(|| {
            assert_eq!(
                other.capture_required_write_operation().unwrap_err().code,
                "IO_OPERATION_DOMAIN"
            );
            assert_eq!(
                independent
                    .capture_required_write_operation()
                    .unwrap_err()
                    .code,
                "IO_OPERATION_CONFLICT"
            );
            Ok(())
        })
        .unwrap();
    let readonly = fixture
        .governor
        .observe_scoped_read_operation(
            &fixture.memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    readonly
        .run(|| {
            assert_eq!(
                fixture
                    .governor
                    .capture_required_write_operation()
                    .unwrap_err()
                    .code,
                "IO_OPERATION_READ_ONLY"
            );
            Ok(())
        })
        .unwrap();
    let deadline = Deadline::after(Duration::from_millis(25));
    let operation = fixture
        .governor
        .observe_scoped_operation(
            &fixture.memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            deadline,
        )
        .unwrap();
    let bound = operation
        .run(|| fixture.governor.capture_required_write_operation())
        .unwrap();
    thread::sleep(deadline.remaining() + Duration::from_millis(1));
    assert_eq!(
        bound.capture_required_write_operation().unwrap_err().code,
        "IO_OPERATION_DEADLINE"
    );
    assert_eq!(operation.receipt().unwrap(), Default::default());
}

#[test]
fn config_memory_and_empty_barrier_are_bounded_without_hidden_io() {
    for invalid in [0, MAX_SYNC_PARTICIPANTS + 1, usize::MAX] {
        assert_eq!(
            DurabilityBarrier::new(invalid).unwrap_err().code,
            "DURABILITY_CONFIG"
        );
    }
    let fixture = Fixture::new(1, 1, Deadline::unbounded());
    let barrier = DurabilityBarrier::new(8).unwrap();
    assert_eq!(barrier.required_memory_bytes(0).unwrap(), 0);
    assert_eq!(
        barrier.required_memory_bytes(1).unwrap(),
        CONTROL_MEMORY_BYTES
    );
    assert_eq!(
        barrier.required_memory_bytes(MAX_SYNC_FILES).unwrap(),
        CONTROL_MEMORY_BYTES + 7 * WORKER_MEMORY_BYTES
    );
    assert_eq!(
        barrier
            .required_memory_bytes(MAX_SYNC_FILES + 1)
            .unwrap_err()
            .code,
        "DURABILITY_LIMIT"
    );
    let spy = Spy::default();
    fixture
        .operation
        .run(|| {
            let result = barrier.sync_files(&[], fixture.accounts(), &spy)?;
            assert_eq!(
                result,
                SyncBarrierReceipt {
                    files_synced: 0,
                    participants: 0,
                    reserved_memory_bytes: 0
                }
            );
            let small = SharedMemoryBudget::new(CONTROL_MEMORY_BYTES - 1);
            assert!(
                barrier
                    .sync_files(
                        &fixture.files,
                        SyncBarrierAccounts {
                            memory: &small,
                            ..fixture.accounts()
                        },
                        &spy
                    )
                    .is_err()
            );
            assert_eq!(small.usage().used, 0);
            Ok(())
        })
        .unwrap();
    assert_eq!(spy.0.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.operation.seal().unwrap(), Default::default());
}

#[test]
fn real_eight_file_sync_and_serial_share_original_metadata_account() {
    for participants in [1, 4, 8] {
        let fixture = Fixture::new(8, 8, Deadline::unbounded());
        let baseline = fixture.memory.usage().used;
        let receipt = fixture
            .operation
            .run(|| {
                DurabilityBarrier::new(participants)?.sync_files(
                    &fixture.files,
                    fixture.accounts(),
                    &BlockingFileSync,
                )
            })
            .unwrap();
        assert_eq!(receipt.files_synced, 8);
        assert_eq!(receipt.participants, participants);
        assert_eq!(fixture.memory.usage().used, baseline);
        let io = fixture.operation.seal().unwrap();
        assert_eq!(io.metadata_operations, 8);
        assert_eq!(io.data_operations, 0);
        assert_eq!(io.failed_operations, 0);
        assert_eq!(io.cancelled_operations, 0);
        for index in 0..8 {
            assert_eq!(
                std::fs::read(fixture._root.path().join(format!("{index}.data"))).unwrap(),
                vec![index as u8; 1024]
            );
        }
        fixture.settled();
    }
}

#[test]
fn bounded_parallel_workers_have_no_duplicate_jobs_or_second_wave_before_release() {
    #[derive(Debug)]
    struct Parallel<'a> {
        files: &'a [File],
        seen: [AtomicUsize; 8],
        rendezvous: TimedBarrier,
        active: AtomicUsize,
        maximum: AtomicUsize,
    }
    impl FileSyncBackend for Parallel<'_> {
        fn sync_all(&self, file: &File) -> io::Result<()> {
            let index = self
                .files
                .iter()
                .position(|candidate| std::ptr::eq(candidate, file))
                .unwrap();
            self.seen[index].fetch_add(1, Ordering::SeqCst);
            let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.maximum.fetch_max(active, Ordering::SeqCst);
            self.rendezvous.wait()?;
            self.active.fetch_sub(1, Ordering::SeqCst);
            Ok(())
        }
    }
    let fixture = Fixture::new(8, 8, Deadline::unbounded());
    let backend = Parallel {
        files: &fixture.files,
        seen: std::array::from_fn(|_| AtomicUsize::new(0)),
        rendezvous: TimedBarrier::new(4),
        active: AtomicUsize::new(0),
        maximum: AtomicUsize::new(0),
    };
    fixture
        .operation
        .run(|| DurabilityBarrier::new(4)?.sync_files(&fixture.files, fixture.accounts(), &backend))
        .unwrap();
    assert!(
        backend
            .seen
            .iter()
            .all(|count| count.load(Ordering::SeqCst) == 1)
    );
    assert_eq!(backend.maximum.load(Ordering::SeqCst), 4);
    assert_eq!(backend.active.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.operation.seal().unwrap().metadata_operations, 8);
    fixture.settled();
}

#[test]
fn partial_spawn_failure_aborts_start_gate_before_any_backend_call() {
    for failed_slot in 0..3 {
        let fixture = Fixture::new(4, 4, Deadline::unbounded());
        let baseline = fixture.memory.usage().used;
        let backend = Spy::default();
        let result = fixture.operation.run(|| {
            DurabilityBarrier::new(4)?.sync_with_spawn_check(
                &fixture.files,
                fixture.accounts(),
                &backend,
                |slot| {
                    if slot == failed_slot {
                        Err(io::Error::other("injected spawn failure"))
                    } else {
                        Ok(())
                    }
                },
            )
        });
        assert_eq!(result.unwrap_err().code, "DURABILITY_WORKER_SPAWN");
        assert_eq!(backend.0.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.memory.usage().used, baseline);
        assert_eq!(fixture.operation.seal().unwrap(), Default::default());
        fixture.settled();
    }
}

#[test]
fn original_cap_failure_stops_serial_without_refilling_or_touching_extra_file() {
    let fixture = Fixture::new(8, 2, Deadline::unbounded());
    let backend = Spy::default();
    let error = fixture
        .operation
        .run(|| {
            DurabilityBarrier::default().sync_files(&fixture.files, fixture.accounts(), &backend)
        })
        .unwrap_err();
    assert_eq!(error.code, "IO_OPERATION_LIMIT");
    assert_eq!(backend.0.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.operation.seal().unwrap().metadata_operations, 2);
    fixture.settled();
}

#[test]
fn late_completion_is_accounted_but_not_returned_as_timely_success() {
    #[derive(Debug)]
    struct Late(Deadline);
    impl FileSyncBackend for Late {
        fn sync_all(&self, _: &File) -> io::Result<()> {
            thread::sleep(self.0.remaining() + Duration::from_millis(5));
            Ok(())
        }
    }
    for outer_is_earlier in [true, false] {
        let mut fixture = Fixture::new(1, 1, Deadline::unbounded());
        let deadline = Deadline::after(Duration::from_millis(100));
        if outer_is_earlier {
            fixture.operation = fixture
                .governor
                .observe_scoped_operation(
                    &fixture.memory,
                    DeviceIoOperationLimits {
                        maximum_admitted_data_bytes: 1024,
                        maximum_metadata_operations: 1,
                    },
                    deadline,
                )
                .unwrap();
        }
        let baseline = fixture.memory.usage().used;
        let error = fixture
            .operation
            .run(|| {
                DurabilityBarrier::default().sync_files(
                    &fixture.files,
                    SyncBarrierAccounts {
                        deadline: if outer_is_earlier {
                            Deadline::unbounded()
                        } else {
                            deadline
                        },
                        ..fixture.accounts()
                    },
                    &Late(deadline),
                )
            })
            .unwrap_err();
        assert_eq!(
            error.code,
            if outer_is_earlier {
                "IO_OPERATION_DEADLINE"
            } else {
                "IO_ADMISSION_TIMEOUT"
            }
        );
        let receipt = fixture.operation.seal().unwrap();
        assert_eq!(receipt.metadata_operations, 1);
        assert_eq!(receipt.failed_operations, 0);
        assert_eq!(fixture.memory.usage().used, baseline);
        fixture.settled();
    }
}

#[test]
fn error_and_unwind_wait_for_other_inflight_file_and_release_original_permits() {
    #[derive(Debug)]
    struct Held<'a> {
        first: &'a File,
        entered: mpsc::SyncSender<()>,
        ready: Arc<TimedBarrier>,
        release: Arc<TimedBarrier>,
        panic: bool,
    }
    impl FileSyncBackend for Held<'_> {
        fn sync_all(&self, file: &File) -> io::Result<()> {
            self.entered.send(()).unwrap();
            self.ready.wait()?;
            if std::ptr::eq(file, self.first) {
                if self.panic {
                    std::panic::panic_any(4715_u64);
                }
                return Err(io::Error::other(StableError {
                    code: "ORIGINAL_SYNC".into(),
                    message: "exact original".into(),
                    retryable: true,
                }));
            }
            self.release.wait()?;
            Ok(())
        }
    }
    for panic in [false, true] {
        let fixture = Fixture::new(2, 2, Deadline::unbounded());
        let baseline = fixture.memory.usage().used;
        let (entered, received) = mpsc::sync_channel(2);
        let ready = Arc::new(TimedBarrier::new(3));
        let release = Arc::new(TimedBarrier::new(2));
        let backend = Held {
            first: &fixture.files[0],
            entered,
            ready: ready.clone(),
            release: release.clone(),
            panic,
        };
        thread::scope(|scope| {
            let (done, completion) = mpsc::sync_channel(1);
            let fixture = &fixture;
            let backend = &backend;
            let worker = scope.spawn(move || {
                let result = catch_unwind(AssertUnwindSafe(|| {
                    fixture.operation.run(|| {
                        DurabilityBarrier::new(2)?.sync_files(
                            &fixture.files,
                            fixture.accounts(),
                            backend,
                        )
                    })
                }));
                done.send(()).unwrap();
                result
            });
            for _ in 0..2 {
                received.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            assert_eq!(
                fixture.operation.seal().unwrap_err().code,
                "IO_OPERATION_BUSY"
            );
            assert_eq!(
                fixture.memory.usage().used,
                baseline
                    + DurabilityBarrier::new(2)
                        .unwrap()
                        .required_memory_bytes(2)
                        .unwrap()
            );
            ready.wait().unwrap();
            assert!(completion.try_recv().is_err());
            release.wait().unwrap();
            let result = worker.join().unwrap();
            if panic {
                assert_eq!(*result.unwrap_err().downcast::<u64>().unwrap(), 4715);
            } else {
                let error = result.unwrap().unwrap_err();
                assert_eq!(error.code, "ORIGINAL_SYNC");
                assert!(error.retryable);
            }
        });
        let receipt = fixture.operation.seal().unwrap();
        assert_eq!(receipt.metadata_operations, 2);
        assert_eq!(receipt.failed_operations, u64::from(!panic));
        assert_eq!(receipt.cancelled_operations, u64::from(panic));
        assert_eq!(fixture.memory.usage().used, baseline);
        fixture.settled();
    }
}

#[test]
fn failure_aggregation_keeps_lowest_attempted_index_and_original_error() {
    let mut aggregate = Aggregate::default();
    for index in [5, 7, 2, 4] {
        aggregate.accept(Outcome::Failed(
            index,
            StableError::new(format!("FAIL_{index}"), "original"),
        ));
    }
    let (index, error) = aggregate.failure.unwrap();
    assert_eq!(index, 2);
    assert_eq!(error.code, "FAIL_2");
}

#[test]
fn original_parent_thread_fee_and_readonly_or_expired_request_deny_before_io() {
    let fixture = Fixture::new(2, 2, Deadline::unbounded());
    let barrier = DurabilityBarrier::new(2).unwrap();
    let small = SharedMemoryBudget::new(barrier.required_memory_bytes(2).unwrap() - 1);
    let spy = Spy::default();
    fixture
        .operation
        .run(|| {
            assert!(
                barrier
                    .sync_files(
                        &fixture.files,
                        SyncBarrierAccounts {
                            memory: &small,
                            ..fixture.accounts()
                        },
                        &spy
                    )
                    .is_err()
            );
            assert_eq!(small.usage().used, 0);
            assert_eq!(
                barrier
                    .sync_files(
                        &fixture.files,
                        SyncBarrierAccounts {
                            deadline: Deadline::after(Duration::ZERO),
                            ..fixture.accounts()
                        },
                        &spy
                    )
                    .unwrap_err()
                    .code,
                "IO_ADMISSION_TIMEOUT"
            );
            Ok(())
        })
        .unwrap();
    let readonly = fixture
        .governor
        .observe_scoped_read_operation(
            &fixture.memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 2,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    readonly
        .run(|| {
            assert_eq!(
                barrier
                    .sync_files(&fixture.files, fixture.accounts(), &spy)
                    .unwrap_err()
                    .code,
                "IO_OPERATION_READ_ONLY"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(spy.0.load(Ordering::SeqCst), 0);
    assert_eq!(readonly.seal().unwrap(), Default::default());
    let bound = fixture
        .operation
        .run(|| fixture.governor.capture_required_write_operation())
        .unwrap();
    fixture.operation.seal().unwrap();
    assert_eq!(
        barrier
            .sync_files(
                &[],
                SyncBarrierAccounts {
                    governor: &bound,
                    ..fixture.accounts()
                },
                &spy
            )
            .unwrap_err()
            .code,
        "IO_OPERATION_SEALED"
    );
    fixture.settled();
}

#[test]
fn concurrent_workers_exhaust_the_single_metadata_cap_and_settle_all_tickets() {
    let fixture = Fixture::new(8, 2, Deadline::unbounded());
    let backend = Spy::default();
    let baseline = fixture.memory.usage().used;
    let result = fixture.operation.run(|| {
        DurabilityBarrier::new(4)?.sync_files(&fixture.files, fixture.accounts(), &backend)
    });
    assert_eq!(result.unwrap_err().code, "IO_OPERATION_LIMIT");
    assert_eq!(backend.0.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.operation.seal().unwrap().metadata_operations, 2);
    assert_eq!(fixture.memory.usage().used, baseline);
    fixture.settled();
}

#[test]
fn test_gate_missing_peer_fails_all_waiters_without_stranding_scoped_threads() {
    let gate = TimedBarrier::with_timeout(3, Duration::from_millis(20));
    thread::scope(|scope| {
        let first = scope.spawn(|| gate.wait());
        let second = scope.spawn(|| gate.wait());
        assert_eq!(
            first.join().unwrap().unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        assert_eq!(
            second.join().unwrap().unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
    });
    assert_eq!(gate.wait().unwrap_err().kind(), io::ErrorKind::TimedOut);
}
