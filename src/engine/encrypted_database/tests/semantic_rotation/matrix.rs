use super::cases::{Case, Kind};
use super::*;
use std::sync::atomic::Ordering;

#[path = "durable_diagnostics.rs"]
mod durable_diagnostics;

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
fn semantic_all_other_native_operations_release_each_provider_phase_and_reject_old_parent() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL.into_iter().filter(|kind| *kind != Kind::Context) {
        for (call, offsets) in [(Call::Generate, 1..=4), (Call::Decrypt, 1..=6)] {
            for offset in offsets {
                let f = fixture();
                let case = Case::setup(&f, kind);
                let old_head = f.db.commit_seq().unwrap();
                f.provider.arm(call, offset);
                let writing = f.db.clone();
                let first = std::thread::spawn(move || case.execute(&writing, "paused-semantic"));
                if !f.provider.wait() {
                    f.provider.release();
                    panic!(
                        "{kind:?} pause not reached ({call:?}/{offset}): {:?}",
                        first.join()
                    );
                }
                let (sender, receiver) = mpsc::channel();
                let independent = f.db.clone();
                let writer = std::thread::spawn(move || {
                    let pending = independent
                        .metrics()
                        .map(|m| m.storage.prepared_write_pending);
                    let committed = independent.ingest(
                        "tenant-independent",
                        "advance",
                        crate::engine::tests::input(),
                    );
                    let _ = sender.send((pending, committed));
                });
                let concurrent = receiver.recv_timeout(Duration::from_secs(5));
                f.provider.release();
                let independent_done = writer.join();
                let original_done = first.join();
                independent_done.unwrap();
                let original = original_done.unwrap();
                let (pending, committed) = concurrent
                    .expect("semantic provider phase retained Engine or Storage admission");
                assert!(!pending.unwrap(), "{kind:?}/{call:?}/{offset}");
                assert_eq!(committed.unwrap().commit_seq, old_head + 1);
                assert!(
                    matches!(original, Err(Error::Backpressure { .. })),
                    "{kind:?}/{call:?}/{offset}: {original:?}"
                );
                assert_head(&f.db, old_head + 1);
            }
        }
    }
}

#[test]
fn semantic_final_authentication_commits_all_native_operations_and_replays_after_reopen() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let _phase = crate::engine::test_native_phase::enter("semantic-final-auth");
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
            case.execute(&f.db, "final-semantic").unwrap(),
            (expected, false),
            "{kind:?}"
        );
        assert!(f.provider.forbidden.load(Ordering::SeqCst), "{kind:?}");
        assert_eq!(
            case.execute(&f.db, "final-semantic").unwrap(),
            (expected, true)
        );
        assert_head(&f.db, expected);
        f.provider.forbidden.store(false, Ordering::SeqCst);
        if matches!(
            kind,
            Kind::ProjectionBuild | Kind::EmptyBuild | Kind::FailedBuild
        ) {
            let record = f.db.runtime.test_management_record(expected).unwrap();
            let ManagementOperation::BuildProjectionSet {
                rows,
                failure_count,
                ..
            } = record.operation
            else {
                unreachable!()
            };
            match kind {
                Kind::ProjectionBuild => {
                    assert_eq!(rows.len(), 1);
                    assert_eq!(failure_count, 0);
                }
                Kind::EmptyBuild => {
                    assert!(rows.is_empty());
                    assert_eq!(failure_count, 0);
                }
                Kind::FailedBuild => {
                    assert!(rows.is_empty());
                    assert_eq!(failure_count, 1);
                }
                _ => unreachable!(),
            }
        }
        let f = reopen(f);
        assert_head(&f.db, expected);
        assert_eq!(
            case.execute(&f.db, "final-semantic").unwrap(),
            (expected, true)
        );
        assert_head(&f.db, expected);
    }
}

#[test]
fn semantic_every_native_key_rejection_refunds_original_plan_and_preserves_exact_request_retry() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        for (call, offsets) in [(Call::Generate, 1..=4), (Call::Decrypt, 1..=6)] {
            for offset in offsets {
                let f = fixture();
                let io_before = f.db.metrics().map(|m| m.device_io);
                let started = std::time::Instant::now();
                let case = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    Case::setup(&f, kind)
                }))
                .unwrap_or_else(|panic| {
                    eprintln!(
                        "semantic-key-rejection kind={kind:?} call={call:?} offset={offset} phase=prerequisites elapsed_ms={} io_before={io_before:?} io_after={:?}",
                        started.elapsed().as_millis(),
                        f.db.metrics().map(|m| m.device_io)
                    );
                    std::panic::resume_unwind(panic)
                });
                let original = f.db.commit_seq().unwrap();
                let pointer = std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap();
                let (counter, denial) = match call {
                    Call::Generate => (&f.provider.generates, &f.provider.deny_generate),
                    Call::Decrypt => (&f.provider.decrypts, &f.provider.deny_decrypt),
                };
                denial.store(counter.load(Ordering::SeqCst) + offset, Ordering::SeqCst);
                assert!(
                    case.execute(&f.db, "retry-semantic").is_err(),
                    "{kind:?}/{call:?}/{offset}"
                );
                assert_head(&f.db, original);
                assert_eq!(
                    std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap(),
                    pointer
                );
                denial.store(0, Ordering::SeqCst);
                let request_deadline_ms = case.request_deadline_ms();
                let retry_io_before = f.db.resources.resource_governor.device_io().snapshot();
                let sampler = crate::engine::test_native_wait::sampler::Sampler::start(
                    std::env::var_os("COGNIVIUM_NATIVE_WAIT_DIAGNOSTIC")
                        .is_some_and(|value| value == "1"),
                    "semantic-key-rejection",
                    "semantic-native-observer",
                );
                let retry_started = std::time::Instant::now();
                let retry = case.execute(&f.db, "retry-semantic");
                let retry_elapsed = retry_started.elapsed();
                let native = sampler.map(crate::engine::test_native_wait::sampler::Sampler::finish);
                if retry.is_err() {
                    let retry_io_after = f.db.resources.resource_governor.device_io().snapshot();
                    let after = f.db.metrics().map(|m| {
                        (
                            m.wal_head,
                            m.storage_head,
                            m.state_head,
                            m.ready,
                            m.transaction_memory.used,
                            m.storage.prepared_write_pending,
                        )
                    });
                    eprintln!(
                        "semantic-key-rejection kind={kind:?} call={call:?} offset={offset} phase=retry request_deadline_ms={request_deadline_ms} retry_elapsed_us={} original_head={original} result={retry:?} after={after:?} io_before={retry_io_before:?} io_after={retry_io_after:?} native={native:?}",
                        retry_elapsed.as_micros()
                    );
                }
                assert_eq!(retry.unwrap(), (original + 1, false));
                assert_head(&f.db, original + 1);
                let f = reopen(f);
                assert_eq!(
                    case.execute(&f.db, "retry-semantic").unwrap(),
                    (original + 1, true)
                );
            }
        }
    }
}

#[test]
fn semantic_provider_unwind_refunds_each_native_owner_without_poisoning_runtime() {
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
                || case.execute(&f.db, "unwind-semantic")
            ))
            .is_err(),
            "{kind:?}"
        );
        assert_head(&f.db, original);
        f.provider.panic_generate.store(0, Ordering::SeqCst);
        assert_eq!(
            case.execute(&f.db, "unwind-semantic").unwrap(),
            (original + 1, false)
        );
        assert_head(&f.db, original + 1);
    }
}

#[test]
fn semantic_durable_faults_preserve_all_nine_native_contracts_and_reopen_exactly_once() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    use crate::engine::encrypted_index_commit::CommitFault;
    for kind in Kind::ALL {
        for fault in [CommitFault::AfterWalAppend, CommitFault::AfterStateApply] {
            let f = fixture();
            let case = Case::setup(&f, kind);
            let old = f.db.commit_seq().unwrap();
            let observed = durable_diagnostics::execute(&f, &case, kind, fault, old);
            assert!(
                matches!(&observed.result, Err(Error::RecoveryRequired { .. })),
                "{kind:?}/{fault:?}: {:?}",
                observed.result
            );
            assert!(!f.db.metrics().unwrap().ready);
            assert_eq!(f.db.metrics().unwrap().transaction_memory.used, 0);
            let f = reopen(f);
            durable_diagnostics::reopened(&f, kind, fault, old + 1, observed.intended);
            assert_head(&f.db, old + 1);
            assert!(
                observed.intended,
                "{kind:?}/{fault:?} must reach the requested injected failure"
            );
            assert_eq!(
                case.execute(&f.db, "fault-semantic").unwrap(),
                (old + 1, true)
            );
            assert_head(&f.db, old + 1);
        }
    }
}

#[test]
fn semantic_all_original_request_endpoints_expire_without_renewal_and_new_requests_retry() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        let case_started = std::time::Instant::now();
        let f = fixture();
        let case = Case::setup(&f, kind);
        eprintln!(
            "semantic-deadline kind={kind:?} phase=setup elapsed_ms={}",
            case_started.elapsed().as_millis()
        );
        let retry = case.clone();
        let old = f.db.commit_seq().unwrap();
        f.provider.arm(Call::Generate, 1);
        let writing = f.db.clone();
        let writer = std::thread::spawn(move || case.execute(&writing, "expired-semantic"));
        if !f.provider.wait() {
            f.provider.release();
            panic!(
                "{kind:?} original deadline pause not reached: {:?}",
                writer.join()
            );
        }
        eprintln!(
            "semantic-deadline kind={kind:?} phase=paused elapsed_ms={}",
            case_started.elapsed().as_millis()
        );
        std::thread::sleep(Duration::from_secs(5));
        f.provider.release();
        let response = writer.join().unwrap();
        eprintln!(
            "semantic-deadline kind={kind:?} phase=expired elapsed_ms={} result={response:?}",
            case_started.elapsed().as_millis()
        );
        assert!(
            matches!(response, Err(Error::DeadlineExceeded)),
            "{kind:?}: {response:?}"
        );
        assert_head(&f.db, old);
        let io_before = f.db.metrics().unwrap().device_io;
        let retry_started = std::time::Instant::now();
        let retried = retry.execute(&f.db, "expired-semantic");
        eprintln!(
            "semantic-deadline kind={kind:?} phase=retry elapsed_ms={} retry_ms={} result={retried:?}",
            case_started.elapsed().as_millis(),
            retry_started.elapsed().as_millis()
        );
        if retried.is_err() || retry_started.elapsed() >= Duration::from_secs(1) {
            let metrics = f.db.metrics().unwrap();
            eprintln!(
                "semantic-deadline kind={kind:?} phase=retry-receipt heads={}/{}/{} ready={} transaction_used={} storage_pending={} generates={} decrypts={}",
                metrics.wal_head,
                metrics.storage_head,
                metrics.state_head,
                metrics.ready,
                metrics.transaction_memory.used,
                metrics.storage.prepared_write_pending,
                f.provider.generates.load(Ordering::SeqCst),
                f.provider.decrypts.load(Ordering::SeqCst)
            );
            eprintln!("semantic-deadline kind={kind:?} phase=io-before snapshot={io_before:?}");
            eprintln!(
                "semantic-deadline kind={kind:?} phase=io-after snapshot={:?}",
                metrics.device_io
            );
        }
        assert_eq!(
            retried.unwrap_or_else(|error| panic!(
                "{kind:?} original fresh request retry failed: {error:?}"
            )),
            (old + 1, false)
        );
        assert_head(&f.db, old + 1);
    }
}

#[test]
fn semantic_original_native_candidates_drop_before_every_remaining_real_charge_is_refunded() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    use crate::engine::encrypted_index_commit::{SemanticDropProbe, SemanticDropScope};
    for kind in Kind::ALL {
        let f = fixture();
        let case = Case::setup(&f, kind);
        let old = f.db.commit_seq().unwrap();
        let counters = (
            f.provider.generates.load(Ordering::SeqCst),
            f.provider.decrypts.load(Ordering::SeqCst),
        );
        let probe = SemanticDropProbe::new();
        {
            let _scope = SemanticDropScope::enter(probe.clone());
            let result = case.execute(&f.db, "owner-semantic");
            assert!(
                matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "ENCRYPTED_SEMANTIC_DROP_PROBE"),
                "{kind:?}: {result:?}"
            );
        }
        let expected = probe.expected.load(Ordering::SeqCst);
        assert!(expected > 0 && expected < usize::MAX, "{kind:?}");
        assert_eq!(
            probe.observed.load(Ordering::SeqCst),
            expected,
            "{kind:?}: original record/compiled/row owner was refunded before the actual Storage candidate destructor"
        );
        assert_eq!(
            (
                f.provider.generates.load(Ordering::SeqCst),
                f.provider.decrypts.load(Ordering::SeqCst)
            ),
            counters
        );
        assert_head(&f.db, old);
        assert_eq!(
            case.execute(&f.db, "owner-semantic").unwrap(),
            (old + 1, false)
        );
        assert_head(&f.db, old + 1);
    }
}
