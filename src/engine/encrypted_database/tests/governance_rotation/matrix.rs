use super::cases::{Case, Kind};
use super::*;
use crate::engine::encrypted_index_commit::{GovernanceClockProbe, GovernanceClockScope};
use crate::engine::test_native_wait::native_task_wait;
use std::sync::atomic::Ordering;

pub(super) fn reopen(f: Fixture) -> Fixture {
    let Fixture {
        db,
        provider,
        claim_id,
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
        claim_id,
        _root,
    }
}

#[test]
fn governance_all_other_native_forms_release_each_provider_phase_and_reject_old_parent() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL.into_iter().filter(|k| *k != Kind::Claim) {
        for (call, offsets) in [(Call::Generate, 1..=4), (Call::Decrypt, 1..=6)] {
            for offset in offsets {
                let case_started = std::time::Instant::now();
                let f = fixture();
                let case = Case::setup(&f, kind);
                let old_head = f.db.commit_seq().unwrap();
                eprintln!(
                    "governance-lock kind={kind:?} call={call:?} offset={offset} phase=setup head={old_head} elapsed_ms={}",
                    case_started.elapsed().as_millis()
                );
                f.provider.arm(call, offset);
                let writing = f.db.clone();
                let clock = GovernanceClockProbe::new();
                let observer = clock.clone();
                let first = std::thread::spawn(move || {
                    let _clock = GovernanceClockScope::enter(observer);
                    let started = std::time::Instant::now();
                    let result = case.execute(&writing, "paused-governance");
                    (result, started.elapsed().as_millis())
                });
                if !f.provider.wait() {
                    f.provider.release();
                    panic!(
                        "{kind:?} pause not reached ({call:?}/{offset}): {:?}",
                        first.join()
                    );
                }
                let (sender, receiver) = mpsc::channel();
                let (progress, progress_receiver) = mpsc::channel();
                let (task_send, task_receiver) = mpsc::channel();
                let independent = f.db.clone();
                let writer = std::thread::spawn(move || {
                    let _ = task_send.send(std::fs::read_link("/proc/thread-self"));
                    let started = std::time::Instant::now();
                    let before = independent.metrics();
                    let metrics_ms = started.elapsed().as_millis();
                    let pending = before
                        .as_ref()
                        .map(|m| m.storage.prepared_write_pending)
                        .map_err(|error| format!("{error:?}"));
                    let _ = progress.send((
                        metrics_ms,
                        pending.clone(),
                        before.as_ref().ok().map(|m| {
                            (
                                m.wal_head,
                                m.storage_head,
                                m.state_head,
                                m.transaction_memory.used,
                            )
                        }),
                    ));
                    let io_before = before.ok().map(|m| m.device_io);
                    let started = std::time::Instant::now();
                    let committed = independent.ingest(
                        "tenant-independent",
                        "advance",
                        crate::engine::tests::input(),
                    );
                    let ingest_ms = started.elapsed().as_millis();
                    let _ = sender.send((pending, committed, metrics_ms, ingest_ms, io_before));
                });
                let concurrent = receiver.recv_timeout(Duration::from_secs(5));
                let native_deadline = clock.observed();
                // Observe before release without blocking on Engine ourselves.
                let early = progress_receiver.try_recv();
                let native_wait =
                    concurrent
                        .as_ref()
                        .err()
                        .map(|_| match task_receiver.try_recv() {
                            Ok(Ok(task)) => native_task_wait(&task),
                            other => format!("native task unavailable: {other:?}"),
                        });
                f.provider.release();
                let independent_done = writer.join();
                let original_done = first.join();
                independent_done.unwrap();
                let (original, original_ms) = original_done.unwrap();
                let (pending, committed, metrics_ms, ingest_ms, io_before) = concurrent
                    .unwrap_or_else(|error| {
                        let late = receiver.try_recv();
                        let after = f.db.metrics().map(|m| format!(
                            "heads={}/{}/{} ready={} pending={} transaction_used={} io={:?}",
                            m.wal_head,m.storage_head,m.state_head,m.ready,
                            m.storage.prepared_write_pending,m.transaction_memory.used,m.device_io));
                        panic!("governance-lock kind={kind:?} call={call:?} offset={offset} original5s={error:?} early={early:?} late={late:?} original_ms={original_ms} original={original:?} native_wait_before_release={native_wait:?} after={after:?}");
                    });
                if metrics_ms + ingest_ms >= 1000 {
                    let after = f.db.metrics().map(|m| m.device_io);
                    eprintln!(
                        "governance-lock kind={kind:?} call={call:?} offset={offset} phase=slow-success metrics_ms={metrics_ms} ingest_ms={ingest_ms} original_ms={original_ms} early={early:?} io_before={io_before:?} io_after_both_joined={after:?}"
                    );
                }
                assert!(!pending.unwrap(), "{kind:?}/{call:?}/{offset}");
                assert_eq!(committed.unwrap_or_else(|error| panic!("{kind:?}/{call:?}/{offset} independent metrics_ms={metrics_ms} ingest_ms={ingest_ms}: {error:?}")).commit_seq, old_head + 1);
                let native_deadline =
                    native_deadline.expect("the real native governance endpoint was observed");
                match original {
                    Err(Error::Backpressure { .. }) => {}
                    Err(Error::DeadlineExceeded) => {
                        assert!(
                            native_deadline.check().is_err(),
                            "{kind:?}/{call:?}/{offset}: unexpired original endpoint returned DeadlineExceeded"
                        );
                        eprintln!(
                            "governance-lock kind={kind:?} call={call:?} offset={offset} phase=original-endpoint-expired metrics_ms={metrics_ms} ingest_ms={ingest_ms} original_ms={original_ms}"
                        );
                    }
                    other => panic!("{kind:?}/{call:?}/{offset}: {other:?}"),
                }
                assert_head(&f.db, old_head + 1);
            }
        }
    }
}

#[test]
fn governance_final_authentication_commits_all_forms_and_replays_or_reaps_empty_after_reopen() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let _phase = crate::engine::test_native_phase::enter("governance-final-auth");
    for kind in Kind::ALL {
        let f = fixture();
        let case = Case::setup(&f, kind);
        let expected = f.db.commit_seq().unwrap() + 1;
        f.provider.forbid_after_decrypt.store(
            f.provider.decrypts.load(Ordering::SeqCst) + 6,
            Ordering::SeqCst,
        );
        assert_eq!(
            case.execute(&f.db, "final-governance").unwrap(),
            (expected, false),
            "{kind:?}"
        );
        assert!(f.provider.forbidden.load(Ordering::SeqCst), "{kind:?}");
        assert_eq!(
            case.execute(&f.db, "final-governance").unwrap(),
            (expected, true),
            "{kind:?}"
        );
        assert_head(&f.db, expected);
        let f = reopen(f);
        assert_head(&f.db, expected);
        assert_eq!(
            case.execute(&f.db, "final-governance").unwrap(),
            (expected, true),
            "{kind:?}"
        );
        assert_head(&f.db, expected);
    }
}

#[test]
fn governance_each_key_rejection_refunds_original_plan_and_preserves_exact_request_retry() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        for (call, offsets) in [(Call::Generate, 1..=4), (Call::Decrypt, 1..=6)] {
            for offset in offsets {
                let f = fixture();
                let case = Case::setup(&f, kind);
                let original = f.db.commit_seq().unwrap();
                let pointer = std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap();
                let (counter, denial) = match call {
                    Call::Generate => (&f.provider.generates, &f.provider.deny_generate),
                    Call::Decrypt => (&f.provider.decrypts, &f.provider.deny_decrypt),
                };
                denial.store(counter.load(Ordering::SeqCst) + offset, Ordering::SeqCst);
                assert!(
                    case.execute(&f.db, "retry-governance").is_err(),
                    "{kind:?}/{call:?}/{offset}"
                );
                assert_head(&f.db, original);
                assert_eq!(
                    std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap(),
                    pointer
                );
                denial.store(0, Ordering::SeqCst);
                let before = f.db.metrics().map(|m| m.device_io);
                let clock = GovernanceClockProbe::new();
                let started = std::time::Instant::now();
                let retry = {
                    let _clock = GovernanceClockScope::enter(clock.clone());
                    case.execute(&f.db, "retry-governance")
                };
                let elapsed_ms = started.elapsed().as_millis();
                assert_eq!(
                    retry.unwrap_or_else(|error| {
                        let after = f.db.metrics().map(|m| {
                            (m.wal_head, m.storage_head, m.state_head, m.transaction_memory.used, m.device_io)
                        });
                        panic!("governance-key-retry kind={kind:?} call={call:?} offset={offset} phase=retry original_head={original} elapsed_ms={elapsed_ms} original_endpoint_expired={:?} io_before={before:?} after={after:?} error={error:?}", clock.observed().map(|d| d.check().is_err()));
                    }),
                    (original + 1, false),
                    "{kind:?}/{call:?}/{offset}"
                );
                assert_head(&f.db, original + 1);
            }
        }
    }
}

#[test]
fn governance_provider_unwind_does_not_poison_engine_or_leave_storage_or_fees() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        let f = fixture();
        let case = Case::setup(&f, kind);
        let head = f.db.commit_seq().unwrap();
        f.provider.panic_generate.store(
            f.provider.generates.load(Ordering::SeqCst) + 1,
            Ordering::SeqCst,
        );
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            case.execute(&f.db, "unwind-governance")
        }));
        assert!(panic.is_err(), "{kind:?}");
        assert_head(&f.db, head);
        f.provider.panic_generate.store(0, Ordering::SeqCst);
        assert_eq!(
            case.execute(&f.db, "unwind-governance").unwrap(),
            (head + 1, false),
            "{kind:?}"
        );
        assert_head(&f.db, head + 1);
    }
}
