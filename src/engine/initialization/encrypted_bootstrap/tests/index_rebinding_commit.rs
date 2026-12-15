//! The real rebind producer at every observed WAL/Control key boundary.
use super::kms::{Phase, observe_wal_control};
use super::rebinding_open::Gate;
use super::*;
use crate::engine::test_native_wait::native_task_wait;
use std::sync::{Mutex, atomic::AtomicUsize, mpsc};

#[path = "index_rebinding_faults.rs"]
mod faults;
#[path = "index_rebinding_ownership.rs"]
mod ownership;
#[path = "index_rebinding_pressure.rs"]
mod pressure;
#[path = "index_rebinding_recovery.rs"]
mod recovery;
#[path = "index_rebinding_replay.rs"]
mod replay;

fn assert_original(f: &ReencryptionRuntimeFixture, head: u64, active: &Arc<dyn MutableIndex>) {
    assert_eq!(f.runtime.heads().unwrap(), (head, head, head));
    let metrics = f.runtime.metrics_snapshot().unwrap();
    assert!(metrics.ready && !metrics.storage.prepared_write_pending);
    assert_eq!(metrics.transaction_memory.used, 0);
    let current = f
        .runtime
        .active_index_for_test(&IndexId::parse("claim-fulltext").unwrap())
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(active, &current));
    assert_eq!(current.watermark().delta_seq, CommitSeq(head));
    assert_eq!(quarantine_count(f.directory.path()), 1);
}

pub(super) fn reopen_config(directory: &std::path::Path) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(directory).with_encryption(
        crate::engine::DatabaseEncryptionConfig::from_key_policy(
            DATABASE_ID,
            SECURITY_DOMAIN,
            BRIDGE_NEW_KEY_ID,
            vec![BRIDGE_OLD_KEY_ID.to_owned()],
        )
        .unwrap(),
    );
    config.wal.segment_bytes = 1024;
    config
}

#[derive(Clone, Copy, Debug)]
enum Kind {
    Active,
    Ready,
    Retired,
}
impl Kind {
    const ALL: [Self; 3] = [Self::Active, Self::Ready, Self::Retired];

    fn fixture(self) -> ReencryptionRuntimeFixture {
        let fixture = reencryption_runtime_fixture_with_wal(
            match self {
                Self::Active => ReencryptionTarget::Active,
                Self::Ready => ReencryptionTarget::Ready,
                Self::Retired => ReencryptionTarget::Retired,
            },
            false,
            crate::engine::DEFAULT_INDEX_REENCRYPTION_IO_BUDGET_BYTES,
            Some(1024),
        );
        let head = fixture.runtime.heads().unwrap().0;
        // Authenticated reopen starts with an empty current writer. Force a
        // genuine next-record rotation, without changing any product default.
        let mut input = crate::engine::tests::input();
        input.text = "actual rebind rotation predecessor ".repeat(128);
        assert_eq!(
            fixture
                .runtime
                .ingest("rotation-predecessor", "fill-current", input)
                .unwrap()
                .commit_seq,
            head + 1
        );
        fixture
    }
}

fn phases(kind: Kind) -> Vec<Phase> {
    let fixture = kind.fixture();
    let head = fixture.runtime.heads().unwrap().0;
    let phases = Arc::new(Mutex::new(Vec::new()));
    let observed = phases.clone();
    observe_wal_control(
        &fixture.provider,
        Arc::new(move |phase| {
            observed.lock().unwrap().push(phase);
            Ok(())
        }),
    );
    let response = fixture
        .runtime
        .reencrypt_index_generation_once(
            &IndexId::parse("claim-fulltext").unwrap(),
            fixture.target_generation,
        )
        .unwrap();
    assert!(response.migrated);
    assert_eq!(
        response.active_handle_replaced,
        matches!(kind, Kind::Active)
    );
    assert_eq!(response.commit_seq, Some(head + 1));
    let observed = phases.lock().unwrap().clone();
    assert_eq!(
        observed.iter().filter(|p| **p == Phase::Generate).count(),
        4,
        "{kind:?}: {observed:?}"
    );
    assert!(
        observed.iter().filter(|p| **p == Phase::Decrypt).count() >= 4,
        "{kind:?}: {observed:?}"
    );
    // Keep all actual parent-authentication stages if the closed ticket adds
    // them; never truncate the original Automatic path's 4D + 4G inventory.
    eprintln!("index-rebind {kind:?} actual_Wal_Control_phases={observed:?}");
    observed
}

#[test]
fn rebind_every_actual_wal_control_phase_releases_engine_and_rejects_old_parent() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        for (offset, phase) in phases(kind).into_iter().enumerate() {
            let fixture = kind.fixture();
            let id = IndexId::parse("claim-fulltext").unwrap();
            let active = fixture.runtime.active_index_for_test(&id).unwrap().unwrap();
            let head = fixture.runtime.heads().unwrap().0;
            let gate = Arc::new(Gate::default());
            let entered = gate.clone();
            let calls = AtomicUsize::new(0);
            observe_wal_control(
                &fixture.provider,
                Arc::new(move |actual| {
                    if calls.fetch_add(1, Ordering::SeqCst) == offset {
                        assert_eq!(actual, phase);
                        entered.enter();
                    }
                    Ok(())
                }),
            );
            let runtime = fixture.runtime.clone();
            let generation = fixture.target_generation;
            let first = std::thread::spawn(move || {
                runtime.reencrypt_index_generation_once(&id, generation)
            });
            if !gate.wait() {
                gate.release();
                panic!(
                    "{kind:?}/{offset}/{phase:?} not reached: {:?}",
                    first.join()
                );
            }
            let before_io = fixture.device_io.snapshot().unwrap();
            let (send, receive) = mpsc::channel();
            let (progress, early_progress) = mpsc::channel();
            let (task_send, task_receive) = mpsc::channel();
            let runtime = fixture.runtime.clone();
            let writer = std::thread::spawn(move || {
                let _ = task_send.send(std::fs::read_link("/proc/thread-self"));
                let started = std::time::Instant::now();
                let metrics = runtime
                    .metrics_snapshot()
                    .map(|m| (m.state_head, m.storage.prepared_write_pending));
                let metrics_ms = started.elapsed().as_millis();
                let early = metrics.as_ref().copied().map_err(|e| format!("{e:?}"));
                let _ = progress.send((metrics_ms, early));
                let write = runtime.ingest(
                    "tenant-independent",
                    "advance-rebind-parent",
                    crate::engine::tests::input(),
                );
                let _ = send.send((metrics, metrics_ms, write, started.elapsed().as_millis()));
            });
            let concurrent = receive.recv_timeout(Duration::from_secs(5));
            let early = early_progress.try_recv();
            let native_wait = concurrent
                .as_ref()
                .err()
                .map(|_| match task_receive.try_recv() {
                    Ok(Ok(task)) => native_task_wait(&task),
                    other => format!("native task unavailable: {other:?}"),
                });
            gate.release();
            writer.join().unwrap();
            let result = first.join().unwrap();
            let (metrics, metrics_ms, write, total_ms) = concurrent.unwrap_or_else(|error| {
                let after_io = fixture.device_io.snapshot().unwrap();
                panic!("index-rebind kind={kind:?} offset={offset} phase={phase:?} original5s={error:?} early={early:?} late={:?} original={result:?} before_io={before_io:?} after_io={after_io:?} native_wait_before_release={native_wait:?}", receive.try_recv());
            });
            eprintln!(
                "index-rebind {kind:?}/{offset}/{phase:?} metrics_ms={metrics_ms} independent_total_ms={total_ms}"
            );
            assert_eq!(metrics.unwrap(), (head, false));
            assert_eq!(write.unwrap().commit_seq, head + 1);
            assert!(
                matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "ENCRYPTED_INDEX_REENCRYPT_STALE" || code == "ENCRYPTED_INDEX_COMMIT_STALE"),
                "{kind:?}/{offset}/{phase:?}: {result:?}"
            );
            assert_eq!(
                fixture.runtime.heads().unwrap(),
                (head + 1, head + 1, head + 1)
            );
            let current = fixture
                .runtime
                .active_index_for_test(&IndexId::parse("claim-fulltext").unwrap())
                .unwrap()
                .unwrap();
            assert!(Arc::ptr_eq(&active, &current));
            assert_eq!(current.watermark().delta_seq, CommitSeq(head + 1));
            assert_eq!(
                fixture
                    .runtime
                    .metrics_snapshot()
                    .unwrap()
                    .transaction_memory
                    .used,
                0
            );
            assert_eq!(quarantine_count(fixture.directory.path()), 1);
        }
    }
}
