use super::cases::{Case, Kind};
use super::*;
use crate::engine::encrypted_index_commit::{
    CommitFault, GovernanceDropProbe, GovernanceDropScope,
};
use crate::engine::encrypted_index_commit::{GovernanceClockProbe, GovernanceClockScope};
use std::sync::atomic::Ordering;

#[test]
fn governance_expired_actual_reaper_endpoint_still_allows_independent_write_in_original_window() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let case = Case::setup(&f, Kind::ReaperReview);
    let head = f.db.commit_seq().unwrap();
    let clock = GovernanceClockProbe::new();
    let observer = clock.clone();
    f.provider.arm(Call::Generate, 1);
    let writing = f.db.clone();
    let writer = std::thread::spawn(move || {
        let _scope = GovernanceClockScope::enter(observer);
        case.execute(&writing, "expired-but-unlocked-governance")
    });
    if !f.provider.wait() {
        f.provider.release();
        panic!("native reaper pause not reached: {:?}", writer.join());
    }
    std::thread::sleep(Duration::from_secs(1));
    let actual = clock.observed();
    let independent = f.db.clone();
    let (sender, receiver) = mpsc::channel();
    let independent_writer = std::thread::spawn(move || {
        let pending = independent
            .metrics()
            .map(|m| m.storage.prepared_write_pending);
        let result = independent.ingest(
            "tenant-independent",
            "after-reaper-endpoint",
            crate::engine::tests::input(),
        );
        let _ = sender.send((pending, result));
    });
    let advanced = receiver.recv_timeout(Duration::from_secs(5));
    f.provider.release();
    let independent_done = independent_writer.join();
    let original_done = writer.join();
    independent_done.unwrap();
    let original = original_done.unwrap();
    let (pending, response) =
        advanced.expect("independent write must complete within original five seconds");
    assert!(!pending.unwrap());
    assert_eq!(response.unwrap().commit_seq, head + 1);
    assert!(
        actual
            .expect("real reaper endpoint captured")
            .check()
            .is_err()
    );
    assert!(
        matches!(original, Err(Error::DeadlineExceeded)),
        "{original:?}"
    );
    assert_head(&f.db, head + 1);
}

#[test]
fn governance_durable_faults_fence_every_form_and_reopen_one_exact_record() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        for fault in [CommitFault::AfterWalAppend, CommitFault::AfterStateApply] {
            let f = fixture();
            let case = Case::setup(&f, kind);
            let old_head = f.db.commit_seq().unwrap();
            let started = std::time::Instant::now();
            let result = case.execute_fault(&f.db, "fault-governance", fault);
            let intended_fault_reached = matches!(&result, Err(Error::RecoveryRequired { message, .. })
            if message == if matches!(fault, CommitFault::AfterWalAppend) {
                "injected failure after encrypted WAL append"
            } else {
                "injected failure after encrypted State apply and before derived state"
            });
            eprintln!(
                "governance-durable kind={kind:?} fault={fault:?} phase=execute original_head={old_head} elapsed_ms={} intended_fault_reached={intended_fault_reached} result={result:?}",
                started.elapsed().as_millis()
            );
            assert!(
                matches!(result, Err(Error::RecoveryRequired { .. })),
                "{kind:?}/{fault:?}: {result:?}"
            );
            let metrics = f.db.metrics().unwrap();
            assert!(!metrics.ready);
            assert_eq!(metrics.transaction_memory.used, 0);
            let f = super::matrix::reopen(f);
            let reopened = f.db.metrics().unwrap();
            eprintln!(
                "governance-durable kind={kind:?} fault={fault:?} phase=reopen intended_fault_reached={intended_fault_reached} expected_head={} actual_heads={}/{}/{}",
                old_head + 1,
                reopened.wal_head,
                reopened.storage_head,
                reopened.state_head
            );
            assert_head(&f.db, old_head + 1);
            assert!(
                intended_fault_reached,
                "{kind:?}/{fault:?} must reach the requested injected failure"
            );
            assert_eq!(
                case.execute(&f.db, "fault-governance").unwrap(),
                (old_head + 1, true),
                "{kind:?}/{fault:?}"
            );
            assert_head(&f.db, old_head + 1);
        }
    }
}

fn expire_original_request(kind: Kind, duration: Duration) {
    let f = fixture();
    let case = Case::setup(&f, kind);
    let retry = case.clone();
    let head = f.db.commit_seq().unwrap();
    f.provider.arm(Call::Generate, 1);
    let writing = f.db.clone();
    let writer = std::thread::spawn(move || case.execute(&writing, "expired-governance"));
    if !f.provider.wait() {
        f.provider.release();
        panic!(
            "{kind:?} original endpoint pause not reached: {:?}",
            writer.join()
        );
    }
    std::thread::sleep(duration);
    f.provider.release();
    let result = writer.join().unwrap();
    assert!(
        matches!(result, Err(Error::DeadlineExceeded)),
        "{kind:?}: {result:?}"
    );
    assert_head(&f.db, head);
    let io_before = f.db.metrics().map(|m| m.device_io);
    let started = std::time::Instant::now();
    let retried = retry.execute(&f.db, "expired-governance");
    assert_eq!(
        retried.unwrap_or_else(|error| {
            let after = f.db.metrics().map(|m| (m.wal_head, m.storage_head, m.state_head, m.device_io));
            panic!("governance-expiry kind={kind:?} phase=retry-after-original-expiry original_head={head} elapsed_ms={} io_before={io_before:?} after={after:?} error={error:?}", started.elapsed().as_millis());
        }),
        (head + 1, false),
        "{kind:?}"
    );
    assert_head(&f.db, head + 1);
}

#[test]
fn governance_five_explicit_original_thirty_second_clocks_are_never_renewed() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in [
        Kind::Claim,
        Kind::Batch,
        Kind::Open,
        Kind::Resolve,
        Kind::ExpiryReview,
    ] {
        expire_original_request(kind, Duration::from_secs(30));
    }
}

#[test]
fn governance_reaper_original_default_one_second_clock_is_never_renewed() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in [Kind::ReaperReview, Kind::ReaperRejected] {
        expire_original_request(kind, Duration::from_secs(1));
    }
}

#[test]
fn governance_real_candidate_drops_with_original_record_and_expiry_source_fees_still_live() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        let f = fixture();
        let case = Case::setup(&f, kind);
        let head = f.db.commit_seq().unwrap();
        let probe = GovernanceDropProbe::new();
        let _scope = GovernanceDropScope::enter(probe.clone());
        assert!(
            matches!(case.execute(&f.db, "drop-governance"), Err(Error::Backpressure { ref code, .. }) if code == "ENCRYPTED_GOVERNANCE_DROP_PROBE"),
            "{kind:?}"
        );
        let expected = probe.expected.load(Ordering::SeqCst);
        assert!(expected > 0 && expected < usize::MAX);
        assert_eq!(probe.observed.load(Ordering::SeqCst), expected, "{kind:?}");
        assert_head(&f.db, head);
        let io_before = f.db.metrics().map(|m| m.device_io);
        let started = std::time::Instant::now();
        let retried = case.execute(&f.db, "drop-governance");
        assert_eq!(
            retried.unwrap_or_else(|error| {
                let after = f.db.metrics().map(|m| (m.wal_head, m.storage_head, m.state_head, m.device_io));
                panic!("governance-drop kind={kind:?} phase=retry-after-original-drop-proofs original_head={head} expected_fees={expected} elapsed_ms={} io_before={io_before:?} after={after:?} error={error:?}", started.elapsed().as_millis());
            }),
            (head + 1, false),
            "{kind:?}"
        );
        assert_head(&f.db, head + 1);
    }
}
