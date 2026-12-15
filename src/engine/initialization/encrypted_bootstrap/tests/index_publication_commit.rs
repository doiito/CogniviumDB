//! The real build producer at its final WAL publication boundary.
use super::kms::{Phase, observe_wal_control};
use super::rebinding_open::Gate;
use super::storage_pressure::RetainedFixture;
use super::*;
use crate::engine::test_native_wait::native_task_wait;
use cognivium_envelope_crypto::KeyProviderError;
use std::sync::{Mutex, atomic::AtomicUsize, mpsc};

#[path = "index_publication_faults.rs"]
mod faults;
#[path = "index_publication_ownership.rs"]
mod ownership;
#[path = "index_publication_pressure.rs"]
mod pressure;

#[derive(Clone)]
struct Caller {
    online: bool,
    source: SharedMemoryBudget,
    maximum_bytes: u64,
    maximum_work: usize,
    timeout: Duration,
}
impl Caller {
    fn new(f: &ReencryptionRuntimeFixture, online: bool) -> Self {
        let config = DatabaseConfig::new(f.directory.path());
        Self {
            online,
            source: SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes),
            maximum_bytes: config.index_scrub_io_budget_bytes,
            maximum_work: usize::try_from(config.index_scrub_io_budget_bytes).unwrap_or(usize::MAX),
            timeout: Duration::from_millis(config.index_scrub_timeout_millis),
        }
    }
    fn execute(
        &self,
        runtime: &crate::engine::initialization::encrypted_bootstrap::index_runtime::EncryptedDatabaseRuntime,
        key: &str,
    ) -> crate::engine::Result<cognivium_resource_api::ManagedWriteResponse> {
        let result = if self.online {
            runtime.build_index_generation_online(
                "system",
                key,
                &request(),
                &self.source,
                self.maximum_work,
                self.maximum_bytes,
                Deadline::after(self.timeout),
            )
        } else {
            execute(runtime, key)
        };
        assert_eq!(self.source.usage().used, 0);
        result
    }
}

fn request() -> crate::model::IndexBuildRequest {
    crate::model::IndexBuildRequest {
        index_id: "claim-fulltext".into(),
        provider: "builtin.bm25.paged".into(),
        config: paged_fulltext_config(),
    }
}

fn fixture() -> ReencryptionRuntimeFixture {
    let f = reencryption_runtime_fixture_with_wal(
        ReencryptionTarget::Ready,
        false,
        crate::engine::DEFAULT_INDEX_REENCRYPTION_IO_BUDGET_BYTES,
        Some(1024),
    );
    let mut input = crate::engine::tests::input();
    input.text = "real publication rotation predecessor ".repeat(128);
    assert_eq!(
        f.runtime
            .ingest("publication-predecessor", "fill-current", input)
            .unwrap()
            .commit_seq,
        5
    );
    f
}

fn execute(
    runtime:&crate::engine::initialization::encrypted_bootstrap::index_runtime::EncryptedDatabaseRuntime,
    key: &str,
) -> crate::engine::Result<cognivium_resource_api::ManagedWriteResponse> {
    runtime.build_index_generation("system", key, &request())
}

fn phases(online: bool) -> Vec<Phase> {
    let f = fixture();
    let caller = Caller::new(&f, online);
    let phases = Arc::new(Mutex::new(Vec::new()));
    let seen = phases.clone();
    observe_wal_control(
        &f.provider,
        Arc::new(move |phase| {
            seen.lock().unwrap().push(phase);
            Ok(())
        }),
    );
    let response = caller
        .execute(&f.runtime, "publication-phase-inventory")
        .unwrap();
    assert_eq!((response.commit_seq, response.version), (6, 4));
    let actual = phases.lock().unwrap().clone();
    assert_eq!(
        actual
            .iter()
            .filter(|phase| **phase == Phase::Generate)
            .count(),
        4,
        "{actual:?}"
    );
    assert!(
        actual
            .iter()
            .filter(|phase| **phase == Phase::Decrypt)
            .count()
            >= 4,
        "{actual:?}"
    );
    eprintln!("publication online={online} actual_Wal_Control_phases={actual:?}");
    actual
}

#[test]
fn publication_every_wal_phase_releases_engine_and_refuses_the_original_commit_parent() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for online in [false, true] {
        for (offset, phase) in phases(online).into_iter().enumerate() {
            let f = RetainedFixture::new(fixture());
            let caller = Caller::new(&f, online);
            let old = f
                .runtime
                .active_index_for_test(&IndexId::parse("claim-fulltext").unwrap())
                .unwrap()
                .unwrap();
            let gate = Arc::new(Gate::default());
            let entered = gate.clone();
            let counter = AtomicUsize::new(0);
            observe_wal_control(
                &f.provider,
                Arc::new(move |actual| {
                    if counter.fetch_add(1, Ordering::SeqCst) == offset {
                        assert_eq!(actual, phase);
                        entered.enter();
                    }
                    Ok(())
                }),
            );
            let runtime = f.runtime.clone();
            let builder =
                std::thread::spawn(move || caller.execute(&runtime, "paused-publication-commit"));
            if !gate.wait() {
                gate.release();
                panic!(
                    "publication phase={offset}/{phase:?} not reached: {:?}",
                    builder.join()
                );
            }
            let before_io = f.device_io.snapshot();
            let (send, receive) = mpsc::channel();
            let (progress, early_progress) = mpsc::channel();
            let (task_send, task_receive) = mpsc::channel();
            let runtime = f.runtime.clone();
            let writer = std::thread::spawn(move || {
                let _ = task_send.send(std::fs::read_link("/proc/thread-self"));
                let start = std::time::Instant::now();
                let metrics = runtime
                    .metrics_snapshot()
                    .map(|m| (m.state_head, m.storage.prepared_write_pending));
                let metrics_ms = start.elapsed().as_millis();
                let early = metrics
                    .as_ref()
                    .copied()
                    .map_err(|error| format!("{error:?}"));
                let _ = progress.send((metrics_ms, early));
                let result = runtime.ingest(
                    "independent-publication",
                    "advance",
                    crate::engine::tests::input(),
                );
                let _ = send.send((metrics, metrics_ms, result, start.elapsed().as_millis()));
            });
            let concurrent = receive.recv_timeout(Duration::from_secs(5));
            let early = early_progress.try_recv();
            let during_io = concurrent.as_ref().err().map(|_| f.device_io.snapshot());
            let native_wait = concurrent
                .as_ref()
                .err()
                .map(|_| match task_receive.try_recv() {
                    Ok(Ok(task)) => native_task_wait(&task),
                    other => format!("native task unavailable: {other:?}"),
                });
            gate.release();
            writer.join().unwrap();
            let built = builder.join().unwrap();
            let (metrics, metrics_ms, written, total_ms) = concurrent.unwrap_or_else(|error| {
                let after_io = f.device_io.snapshot();
                panic!("publication online={online} {offset}/{phase:?} original_five_seconds={error:?} early={early:?} late={:?} built={built:?} before_io={before_io:?} during_io={during_io:?} after_io={after_io:?} native_wait_before_release={native_wait:?}", receive.try_recv());
            });
            eprintln!(
                "publication online={online} {offset}/{phase:?} metrics_ms={metrics_ms} independent_total_ms={total_ms}"
            );
            assert_eq!(
                metrics.unwrap(),
                (5, false),
                "publication {offset}/{phase:?} metrics_ms={metrics_ms}"
            );
            assert_eq!(
                written.unwrap().commit_seq,
                6,
                "publication {offset}/{phase:?} total_ms={total_ms}"
            );
            assert!(
                matches!(built, Err(Error::Backpressure { .. })),
                "publication {offset}/{phase:?}: {built:?}"
            );
            let metrics = f.runtime.metrics_snapshot().unwrap();
            assert!(metrics.ready && !metrics.storage.prepared_write_pending);
            assert_eq!(metrics.transaction_memory.used, 0);
            assert_eq!(f.runtime.heads().unwrap(), (6, 6, 6));
            assert!(Arc::ptr_eq(
                &old,
                &f.runtime
                    .active_index_for_test(&IndexId::parse("claim-fulltext").unwrap())
                    .unwrap()
                    .unwrap()
            ));
            assert!(
                f.runtime
                    .index_generation_snapshot("system", "claim-fulltext", Some(Generation(4)))
                    .unwrap()
                    .is_none()
            );
        }
    }
}

fn assert_original(f: &ReencryptionRuntimeFixture) {
    let metrics = f.runtime.metrics_snapshot().unwrap();
    assert!(metrics.ready && !metrics.storage.prepared_write_pending);
    assert_eq!(metrics.transaction_memory.used, 0);
    assert_eq!(f.runtime.heads().unwrap(), (5, 5, 5));
    assert_eq!(generation_count(f.directory.path()), 2);
    assert_eq!(quarantine_count(f.directory.path()), 1);
    assert!(
        f.runtime
            .index_generation_snapshot("system", "claim-fulltext", Some(Generation(4)))
            .unwrap()
            .is_none()
    );
}

#[test]
fn publication_each_wal_key_denial_refunds_original_owners_and_retries_the_same_generation() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for online in [false, true] {
        for (offset, phase) in phases(online).into_iter().enumerate() {
            let f = fixture();
            let caller = Caller::new(&f, online);
            let counter = AtomicUsize::new(0);
            observe_wal_control(
                &f.provider,
                Arc::new(move |actual| {
                    if counter.fetch_add(1, Ordering::SeqCst) == offset {
                        assert_eq!(actual, phase);
                        return Err(KeyProviderError::AccessDenied);
                    }
                    Ok(())
                }),
            );
            let result = caller.execute(&f.runtime, "publication-key-denial");
            assert!(
                result.is_err(),
                "online={online}/{offset}/{phase:?}: {result:?}"
            );
            assert_original(&f);
            observe_wal_control(&f.provider, Arc::new(|_| Ok(())));
            let response = caller
                .execute(&f.runtime, "publication-key-denial")
                .unwrap();
            assert_eq!((response.commit_seq, response.version), (6, 4));
            assert_eq!(
                f.runtime
                    .metrics_snapshot()
                    .unwrap()
                    .transaction_memory
                    .used,
                0
            );
        }
    }
}

#[test]
fn publication_each_wal_unwind_releases_engine_but_keeps_the_original_build_reopen_barrier() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for online in [false, true] {
        for (offset, phase) in phases(online).into_iter().enumerate() {
            let f = fixture();
            let caller = Caller::new(&f, online);
            let counter = AtomicUsize::new(0);
            observe_wal_control(
                &f.provider,
                Arc::new(move |actual| {
                    if counter.fetch_add(1, Ordering::SeqCst) == offset {
                        assert_eq!(actual, phase);
                        panic!("publication WAL provider unwind online={online}/{offset}");
                    }
                    Ok(())
                }),
            );
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                    || caller.execute(&f.runtime, "publication-key-unwind")
                ))
                .is_err()
            );
            assert_original(&f);
            assert_eq!(caller.source.usage().used, 0);
            observe_wal_control(&f.provider, Arc::new(|_| Ok(())));
            let result = caller.execute(&f.runtime, "publication-key-unwind");
            assert!(
                matches!(result, Err(Error::RecoveryRequired { ref code, .. })
                if code == "ENCRYPTED_INDEX_BUILD_POISONED"),
                "{result:?}"
            );
            assert_eq!(
                f.runtime
                    .ingest(
                        "after-publication-unwind",
                        "writer",
                        crate::engine::tests::input()
                    )
                    .unwrap()
                    .commit_seq,
                6
            );
        }
    }
}
