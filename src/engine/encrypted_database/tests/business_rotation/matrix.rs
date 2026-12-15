use super::cases::{Case, Kind};
use super::*;
use std::sync::atomic::Ordering;

pub(super) fn reopen(f: Fixture) -> Fixture {
    let Fixture {
        db,
        provider,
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
        _root,
    }
}

#[test]
fn business_all_other_native_operations_release_each_provider_phase_and_reject_old_parent() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL.into_iter().filter(|kind| *kind != Kind::Create) {
        for (call, offsets) in [(Call::Generate, 1..=4), (Call::Decrypt, 1..=6)] {
            for offset in offsets {
                let f = fixture();
                let case = Case::setup(&f, kind);
                let old_head = f.db.commit_seq().unwrap();
                f.provider.arm(call, offset);
                let writing = f.db.clone();
                let first = std::thread::spawn(move || case.execute(&writing, "paused-business"));
                if !f.provider.wait() {
                    f.provider.release();
                    panic!(
                        "{kind:?} pause not reached ({call:?}/{offset}): {:?}",
                        first.join()
                    );
                }
                let before_io = f.db.resources.resource_governor.device_io().snapshot();
                let (sender, receiver) = mpsc::channel();
                let (progress, progress_receiver) = mpsc::channel();
                let (task_send, task_receiver) = mpsc::channel();
                let independent = f.db.clone();
                let writer = std::thread::spawn(move || {
                    let _ = task_send.send(std::fs::read_link("/proc/thread-self"));
                    let started = std::time::Instant::now();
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
                    let started = std::time::Instant::now();
                    let committed = independent.ingest(
                        "tenant-independent",
                        "advance",
                        crate::engine::tests::input(),
                    );
                    let ingest_us = started.elapsed().as_micros();
                    let _ = sender.send((pending, committed, metrics_us, ingest_us));
                });
                let concurrent = receiver.recv_timeout(Duration::from_secs(5));
                // Fix the original verdict before any nonblocking observation.
                let early = progress_receiver.try_recv();
                let during_io = concurrent
                    .is_err()
                    .then(|| f.db.resources.resource_governor.device_io().snapshot());
                let native = concurrent.is_err().then(|| match task_receiver.try_recv() {
                    Ok(Ok(task)) => crate::engine::test_native_wait::native_task_wait(&task),
                    other => format!("native task unavailable: {other:?}"),
                });
                f.provider.release();
                let independent_done = writer.join();
                let original_done = first.join();
                independent_done.unwrap();
                let original = original_done.unwrap();
                let late = receiver.try_recv();
                eprintln!(
                    "business-provider kind={kind:?} call={call:?} offset={offset} early={concurrent:?} late={late:?} original={original:?}"
                );
                if concurrent.is_err() {
                    let after_io = f.db.resources.resource_governor.device_io().snapshot();
                    eprintln!(
                        "business-provider-wait kind={kind:?} call={call:?} offset={offset} progress={early:?} before_io={before_io:?} during_io={during_io:?} after_io={after_io:?} native_before_release={native:?}"
                    );
                }
                let (pending, committed, _, _) = concurrent
                    .expect("business provider phase retained Engine or Storage admission");
                assert!(!pending.unwrap(), "{kind:?}/{call:?}/{offset}");
                assert_eq!(committed.unwrap().commit_seq, old_head + 1);
                assert!(
                    matches!(original, Err(Error::Backpressure { .. })),
                    "{kind:?}/{call:?}/{offset}: {original:?}"
                );
                assert_head(&f.db, old_head + 1);
                assert_eq!(f.db.metrics().unwrap().consolidation_memory.memory.used, 0);
            }
        }
    }
}

#[test]
fn business_final_authentication_commits_all_native_operations_and_replays_after_reopen() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        let f = fixture();
        let case = Case::setup(&f, kind);
        let original = f.db.metrics().unwrap();
        let expected = original.state_head + 1;
        f.provider.forbid_after_decrypt.store(
            f.provider.decrypts.load(Ordering::SeqCst) + 6,
            Ordering::SeqCst,
        );
        assert_eq!(
            case.execute(&f.db, "final-business").unwrap(),
            (expected, false),
            "{kind:?}"
        );
        assert!(f.provider.forbidden.load(Ordering::SeqCst), "{kind:?}");
        assert_eq!(
            case.execute(&f.db, "final-business").unwrap(),
            (expected, true)
        );
        assert_head(&f.db, expected);
        let after = f.db.metrics().unwrap().consolidation_memory;
        assert_eq!(after.memory.used, 0);
        if kind == Kind::Consolidation {
            assert_eq!(
                after.admissions,
                original.consolidation_memory.admissions + 1
            );
            assert!(after.maximum_required_bytes > 0);
            assert!(
                after.maximum_required_bytes
                    >= original.consolidation_memory.maximum_required_bytes
            );
        }
        let f = reopen(f);
        assert_head(&f.db, expected);
        assert_eq!(
            case.execute(&f.db, "final-business").unwrap(),
            (expected, true)
        );
        assert_head(&f.db, expected);
    }
}

#[test]
fn business_every_native_key_rejection_refunds_original_plan_and_preserves_exact_request_retry() {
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
                let target = counter.load(Ordering::SeqCst) + offset;
                denial.store(target, Ordering::SeqCst);
                assert!(
                    case.execute(&f.db, "retry-business").is_err(),
                    "{kind:?}/{call:?}/{offset}"
                );
                assert!(
                    counter.load(Ordering::SeqCst) >= target,
                    "{kind:?}/{call:?}/{offset}: intended provider refusal was not reached"
                );
                assert_head(&f.db, original);
                assert_eq!(f.db.metrics().unwrap().consolidation_memory.memory.used, 0);
                assert_eq!(
                    std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap(),
                    pointer
                );
                denial.store(0, Ordering::SeqCst);
                assert_eq!(
                    case.execute(&f.db, "retry-business").unwrap_or_else(|error| {
                        panic!("business original retry failed: kind={kind:?} call={call:?} offset={offset} target={target} original_head={original} error={error:?}")
                    }),
                    (original + 1, false)
                );
                assert_head(&f.db, original + 1);
                let f = reopen(f);
                assert_eq!(
                    case.execute(&f.db, "retry-business").unwrap(),
                    (original + 1, true)
                );
            }
        }
    }
}

#[test]
fn business_provider_unwind_refunds_each_native_owner_without_poisoning_runtime() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        let f = fixture();
        let case = Case::setup(&f, kind);
        let original = f.db.commit_seq().unwrap();
        f.provider.panic_generate.store(
            f.provider.generates.load(Ordering::SeqCst) + 1,
            Ordering::SeqCst,
        );
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                || case.execute(&f.db, "unwind-business")
            ))
            .is_err(),
            "{kind:?}"
        );
        assert_head(&f.db, original);
        assert_eq!(f.db.metrics().unwrap().consolidation_memory.memory.used, 0);
        f.provider.panic_generate.store(0, Ordering::SeqCst);
        assert_eq!(
            case.execute(&f.db, "unwind-business").unwrap(),
            (original + 1, false)
        );
        assert_head(&f.db, original + 1);
    }
}
