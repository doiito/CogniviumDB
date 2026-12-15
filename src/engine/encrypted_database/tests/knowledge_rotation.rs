use super::claim_transition_hook_tests::{DATABASE_ID, KEY_ID, SECURITY_DOMAIN};
use super::rotation_test_support::{Call, RetainedFailureRoot, RotationProvider};
use super::*;
use crate::engine::test_tempdir as tempfile;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{
    sync::mpsc,
    time::{Duration, Instant},
};

#[path = "knowledge_rotation/promotion.rs"]
mod promotion;

fn config(path: &Path) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.wal.segment_bytes = 1024;
    config
}

struct Fixture {
    db: Arc<EncryptedDatabase>,
    provider: Arc<RotationProvider>,
    seed: IngestResponse,
    _root: RetainedFailureRoot,
}

fn fixture() -> Fixture {
    fixture_with_status(ObservationStatus::Committed)
}

fn fixture_with_status(status: ObservationStatus) -> Fixture {
    let root = RetainedFailureRoot::new(tempfile::tempdir().unwrap());
    let provider = Arc::new(RotationProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let db = Arc::new(EncryptedDatabase::open(config(root.path()), runtime).unwrap());
    let mut seed = crate::engine::tests::input();
    seed.text = "knowledge rotation seed ".repeat(128);
    if status == ObservationStatus::ReviewRequired {
        seed.confidence = 0.1;
    }
    let seed = db.ingest("tenant-seed", "seed", seed).unwrap();
    assert_eq!(seed.commit_seq, 1);
    assert_eq!(seed.status, status);
    Fixture {
        db,
        provider,
        seed,
        _root: root,
    }
}

fn assert_head(db: &EncryptedDatabase, expected: u64) {
    let m = db.metrics().unwrap();
    assert_eq!(
        (m.wal_head, m.storage_head, m.state_head),
        (expected, expected, expected)
    );
    assert!(m.ready);
    assert!(!m.storage.prepared_write_pending);
    assert_eq!(m.transaction_memory.used, 0);
}

fn reopen(f: Fixture) -> Fixture {
    let Fixture {
        db,
        provider,
        seed,
        _root,
    } = f;
    provider.forbidden.store(false, Ordering::SeqCst);
    drop(db);
    let db = Arc::new(
        EncryptedDatabase::open(
            config(_root.path()),
            DatabaseRuntime::default()
                .with_encryption_key_provider(provider.clone())
                .unwrap(),
        )
        .unwrap(),
    );
    Fixture {
        db,
        provider,
        seed,
        _root,
    }
}

fn status_input(status: ObservationStatus) -> ObservationInput {
    let mut input = crate::engine::tests::input();
    input.text = "knowledge status rotation ".repeat(128);
    match status {
        ObservationStatus::ReviewRequired => input.confidence = 0.1,
        ObservationStatus::Rejected => input.subject.clear(),
        _ => {}
    }
    input
}

#[test]
fn knowledge_rotation_final_authentication_commits_three_statuses_and_replays_without_provider() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    for (i, status) in [
        ObservationStatus::Committed,
        ObservationStatus::ReviewRequired,
        ObservationStatus::Rejected,
    ]
    .into_iter()
    .enumerate()
    {
        f.provider.forbidden.store(false, Ordering::SeqCst);
        f.provider.forbid_after_decrypt.store(
            f.provider.decrypts.load(Ordering::SeqCst) + 6,
            Ordering::SeqCst,
        );
        let key = format!("status-{i}");
        let response = f.db.ingest("tenant-a", &key, status_input(status)).unwrap();
        assert_eq!(response.status, status);
        assert_eq!(response.commit_seq, i as u64 + 2);
        assert!(f.provider.forbidden.load(Ordering::SeqCst));
        assert!(
            f.db.ingest("tenant-a", &key, status_input(status))
                .unwrap()
                .idempotent_replay
        );
        assert_head(&f.db, i as u64 + 2);
    }
    let f = reopen(f);
    assert_head(&f.db, 4);
    for (i, status) in [
        ObservationStatus::Committed,
        ObservationStatus::ReviewRequired,
        ObservationStatus::Rejected,
    ]
    .into_iter()
    .enumerate()
    {
        assert!(
            f.db.ingest("tenant-a", &format!("status-{i}"), status_input(status))
                .unwrap()
                .idempotent_replay
        );
    }
}

#[test]
fn knowledge_rotation_each_key_rejection_preserves_original_parent_and_exact_request_retry() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for (call, offsets) in [(Call::Generate, 1..=4), (Call::Decrypt, 1..=6)] {
        for offset in offsets {
            let f = fixture();
            let pointer = std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap();
            let (counter, denial) = match call {
                Call::Generate => (&f.provider.generates, &f.provider.deny_generate),
                Call::Decrypt => (&f.provider.decrypts, &f.provider.deny_decrypt),
            };
            denial.store(counter.load(Ordering::SeqCst) + offset, Ordering::SeqCst);
            assert!(
                f.db.ingest("tenant-a", "retry", crate::engine::tests::input())
                    .is_err(),
                "call={call:?} offset={offset}"
            );
            assert_head(&f.db, 1);
            assert_eq!(
                std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap(),
                pointer
            );
            denial.store(0, Ordering::SeqCst);
            assert_eq!(
                f.db.ingest("tenant-a", "retry", crate::engine::tests::input())
                    .unwrap()
                    .commit_seq,
                2
            );
            assert_head(&f.db, 2);
            let f = reopen(f);
            assert_head(&f.db, 2);
            assert!(
                f.db.ingest("tenant-a", "retry", crate::engine::tests::input())
                    .unwrap()
                    .idempotent_replay
            );
        }
    }
}

#[test]
fn knowledge_rotation_provider_unwind_refunds_original_plan_without_poisoning_runtime() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    f.provider.panic_generate.store(
        f.provider.generates.load(Ordering::SeqCst) + 1,
        Ordering::SeqCst,
    );
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            f.db.ingest("tenant-a", "unwind", crate::engine::tests::input())
        }))
        .is_err()
    );
    assert_head(&f.db, 1);
    f.provider.panic_generate.store(0, Ordering::SeqCst);
    assert_eq!(
        f.db.ingest("tenant-a", "unwind", crate::engine::tests::input())
            .unwrap()
            .commit_seq,
        2
    );
    assert_head(&f.db, 2);
}

#[test]
fn knowledge_rotation_original_durable_faults_fence_and_reopen_one_exact_ingest() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    use crate::engine::encrypted_index_commit::CommitFault;
    for fault in [CommitFault::AfterWalAppend, CommitFault::AfterStateApply] {
        let f = fixture();
        assert!(matches!(
            f.db.runtime.ingest_with_fault(
                "tenant-a",
                "fault",
                crate::engine::tests::input(),
                fault
            ),
            Err(Error::RecoveryRequired { .. })
        ));
        assert!(!f.db.metrics().unwrap().ready);
        let f = reopen(f);
        assert_head(&f.db, 2);
        assert!(
            f.db.ingest("tenant-a", "fault", crate::engine::tests::input())
                .unwrap()
                .idempotent_replay
        );
        assert_head(&f.db, 2);
    }
}

#[test]
fn knowledge_rotation_final_local_refusal_drops_original_candidate_before_planning_refund() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let parent = f.db.resources.resource_governor.retained_memory();
    let planning = parent.child(1024 * 1024);
    let observed = Arc::new(AtomicUsize::new(usize::MAX));
    let result = f.db.runtime.test_knowledge_planning_drop(
        crate::engine::tests::input(),
        &planning,
        observed.clone(),
    );
    assert!(
        matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "WAL_ROTATION_REQUIRED")
    );
    let bytes = observed.load(Ordering::SeqCst);
    assert!(
        bytes > 0 && bytes < planning.usage().limit / 2,
        "the actual candidate must outlive its dynamic planning charge: {bytes}"
    );
    assert_eq!(planning.usage().used, 0);
    assert_head(&f.db, 1);
    assert_eq!(
        f.db.ingest("tenant-a", "drop-probe", crate::engine::tests::input())
            .unwrap()
            .commit_seq,
        2
    );
    assert_head(&f.db, 2);
}

#[test]
fn knowledge_rotation_every_provider_phase_releases_engine_and_storage_and_rejects_old_plan() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for (call, offsets) in [(Call::Generate, 1..=4), (Call::Decrypt, 1..=6)] {
        for offset in offsets {
            let f = fixture();
            f.provider.arm(call, offset);
            let writing = f.db.clone();
            let first = std::thread::spawn(move || {
                writing.ingest("tenant-a", "paused-ingest", crate::engine::tests::input())
            });
            if !f.provider.wait() {
                f.provider.release();
                panic!(
                    "Knowledge pause not reached ({call:?}/{offset}): {:?}",
                    first.join()
                );
            }
            let before_io = f.db.resources.resource_governor.device_io().snapshot();
            let (sender, receiver) = mpsc::channel();
            let (progress, early_progress) = mpsc::channel();
            let (task_send, task_receive) = mpsc::channel();
            let independent = f.db.clone();
            let writer = std::thread::spawn(move || {
                let _ = task_send.send(std::fs::read_link("/proc/thread-self"));
                let started = Instant::now();
                let pending = independent
                    .metrics()
                    .map(|m| m.storage.prepared_write_pending);
                let metrics_us = started.elapsed().as_micros();
                let _ = progress.send((
                    metrics_us,
                    pending
                        .as_ref()
                        .copied()
                        .map_err(|error| format!("{error:?}")),
                ));
                let started = Instant::now();
                let committed = independent.ingest(
                    "tenant-independent",
                    "advance",
                    crate::engine::tests::input(),
                );
                let ingest_us = started.elapsed().as_micros();
                let _ = sender.send((pending, committed, metrics_us, ingest_us));
            });
            let concurrent = receiver.recv_timeout(Duration::from_secs(5));
            let early = early_progress.try_recv();
            let during_io = concurrent
                .is_err()
                .then(|| f.db.resources.resource_governor.device_io().snapshot());
            let native = concurrent.is_err().then(|| match task_receive.try_recv() {
                Ok(Ok(task)) => crate::engine::test_native_wait::native_task_wait(&task),
                other => format!("native task unavailable: {other:?}"),
            });
            f.provider.release();
            // Join both before unwrapping or asserting any outcome.
            let independent_done = writer.join();
            let original_done = first.join();
            independent_done.unwrap();
            let original = original_done.unwrap();
            let late = receiver.try_recv();
            eprintln!(
                "knowledge-provider call={call:?} offset={offset} early={concurrent:?} late={late:?} original={original:?}"
            );
            if concurrent.is_err() {
                let after_io = f.db.resources.resource_governor.device_io().snapshot();
                eprintln!(
                    "knowledge-provider-wait call={call:?} offset={offset} progress={early:?} before_io={before_io:?} during_io={during_io:?} after_io={after_io:?} native_before_release={native:?}"
                );
            }
            let (pending, committed, _, _) = concurrent
                .expect("Knowledge provider phase retained transaction or Storage admission");
            assert!(!pending.unwrap(), "call={call:?} offset={offset}");
            assert_eq!(committed.unwrap().commit_seq, 2);
            assert!(
                matches!(original, Err(Error::Backpressure { .. })),
                "call={call:?} offset={offset}: {original:?}"
            );
            let metrics = f.db.metrics().unwrap();
            assert_eq!(
                (metrics.wal_head, metrics.storage_head, metrics.state_head),
                (2, 2, 2)
            );
            assert!(!metrics.storage.prepared_write_pending);
            assert_eq!(metrics.transaction_memory.used, 0);
        }
    }
}
