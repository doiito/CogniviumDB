//! Cached native authority must reuse its already paid exclusive claim.
use super::*;
use crate::engine::encrypted_index_commit::ReclamationFault;

#[test]
fn reclaim_actual_original_detached_ticket_replay_wins_parent_account_and_reuses_paid_claim() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for leased in [false, true] {
        let f = fixture();
        let _lease = leased.then(|| f.runtime.pin_reclamation_generation_for_test().unwrap());
        let head = f.runtime.heads().unwrap().0;
        let account = f.runtime.test_reencryption_transaction_account().unwrap();
        let observed = account.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        observe_wal_control(
            &f.provider,
            Arc::new(move |_| {
                let usage = observed.usage();
                assert_ne!(
                    usage.used, usage.limit,
                    "cached original ticket must not ask for provider under full original account"
                );
                seen.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }),
        );
        let response = f
            .runtime
            .reclaim_with_commit_fault_for_test(
                "original-reclaim-ticket",
                &request(),
                ReclamationFault::ReplayOriginalTicket,
            )
            .unwrap();
        assert!(
            calls.load(Ordering::SeqCst) > 0,
            "native competing record must authenticate actual WAL"
        );
        assert!(response.transaction.idempotent_replay);
        assert_eq!(response.transaction.commit_seq, head + 1);
        assert_eq!(
            response.reclaimed_generations,
            if leased { vec![] } else { vec![2] }
        );
        assert_eq!(account.usage().used, 0);
        assert_eq!(f.runtime.heads().unwrap(), (head + 1, head + 1, head + 1));
        eprintln!("reclaim original-ticket leased={leased} response={response:?}");
        assert_eq!(
            response.physical_pending, 0,
            "must reuse the paid, still-held claim without refilling the original candidate budget"
        );
        assert_eq!(quarantine_count(f.directory.path()), usize::from(!leased));
    }
}

#[test]
fn reclaim_original_ticket_empty_winner_releases_uncommitted_claim_without_quarantine() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let head = f.runtime.heads().unwrap().0;
    let account = f.runtime.test_reencryption_transaction_account().unwrap();
    let replay = f
        .runtime
        .reclaim_with_commit_fault_for_test(
            "empty-original-ticket",
            &request(),
            ReclamationFault::ReplayOriginalTicketEmptyWinner,
        )
        .unwrap();
    assert!(replay.transaction.idempotent_replay);
    assert_eq!(replay.transaction.commit_seq, head + 1);
    assert!(replay.reclaimed_generations.is_empty());
    assert_eq!(replay.physical_pending, 0);
    assert_eq!(quarantine_count(f.directory.path()), 0);
    assert_eq!(account.usage().used, 0);
    assert_eq!(
        f.runtime
            .index_generation_snapshot("system", "claim-fulltext", Some(Generation(2)))
            .unwrap()
            .unwrap()
            .state,
        LifecycleState::Retired
    );
    let next = f
        .runtime
        .reclaim_index_generations(
            "system",
            "claim-fulltext",
            "after-empty-original-ticket",
            &request(),
        )
        .unwrap();
    assert_eq!(next.transaction.commit_seq, head + 2);
    assert_eq!(next.reclaimed_generations, [2]);
    assert_eq!(next.physical_pending, 0);
    assert_eq!(quarantine_count(f.directory.path()), 1);
    assert_eq!(account.usage().used, 0);
}

#[test]
fn reclaim_original_ticket_expired_work_keeps_winner_and_debt_until_next_cached_window() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let head = f.runtime.heads().unwrap().0;
    let account = f.runtime.test_reencryption_transaction_account().unwrap();
    let events = Arc::new(Mutex::new(Vec::new()));
    let observed = events.clone();
    let replay = f
        .runtime
        .with_reclamation_clock_probe_for_test(
            Arc::new(move |replay, deadline| {
                observed
                    .lock()
                    .unwrap()
                    .push((replay, deadline.check().is_err()));
            }),
            || {
                f.runtime.reclaim_with_commit_fault_for_test(
                    "expired-original-ticket",
                    &request(),
                    ReclamationFault::ReplayOriginalTicketExpired,
                )
            },
        )
        .unwrap();
    assert_eq!(*events.lock().unwrap(), [(false, false), (true, true)]);
    assert!(replay.transaction.idempotent_replay);
    assert_eq!(replay.transaction.commit_seq, head + 1);
    assert_eq!(replay.reclaimed_generations, [2]);
    assert_eq!(replay.physical_pending, 1);
    assert_eq!(replay.quarantined_bytes, 0);
    assert_eq!(quarantine_count(f.directory.path()), 0);
    assert_eq!(account.usage().used, 0);
    let recovered = f
        .runtime
        .reclaim_index_generations(
            "system",
            "claim-fulltext",
            "expired-original-ticket",
            &request(),
        )
        .unwrap();
    assert!(recovered.transaction.idempotent_replay);
    assert_eq!(recovered.transaction.trace_id, replay.transaction.trace_id);
    assert_eq!(recovered.transaction.commit_seq, head + 1);
    assert_eq!(recovered.reclaimed_generations, [2]);
    assert_eq!(recovered.physical_pending, 0);
    assert_eq!(quarantine_count(f.directory.path()), 1);
    assert_eq!(account.usage().used, 0);
    assert_eq!(f.runtime.heads().unwrap(), (head + 1, head + 1, head + 1));
}

#[test]
fn reclaim_cached_paid_claim_real_io_queue_releases_engine_and_retains_original_fee() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    use cognivium_resource_governor::{IoClass, IoRequest, WorkloadId};
    let f = fixture();
    let head = f.runtime.heads().unwrap().0;
    let account = f.runtime.test_reencryption_transaction_account().unwrap();
    let gate = Arc::new(Gate::default());
    let entered = gate.clone();
    let runtime = f.runtime.clone();
    let worker = std::thread::spawn(move || {
        runtime.reclaim_with_replay_physical_hook_for_test(
            "paid-claim-queue",
            &request(),
            move || entered.enter(),
        )
    });
    if !gate.wait() {
        gate.release();
        panic!(
            "actual cached replay did not reach physical work: {:?}",
            worker.join()
        );
    }
    let maximum = f.device_io.snapshot().unwrap().max_inflight_operations;
    let held: Vec<_> = (0..maximum)
        .map(|ordinal| {
            f.device_io
                .acquire(
                    IoRequest::metadata(IoClass::Bulk, WorkloadId(96_000 + ordinal as u64)),
                    Deadline::unbounded(),
                )
                .unwrap()
        })
        .collect();
    gate.release();
    let began = std::time::Instant::now();
    let queued = loop {
        if f.device_io
            .snapshot()
            .unwrap()
            .classes
            .values()
            .any(|class| class.queued != 0)
        {
            break true;
        }
        if began.elapsed() >= Duration::from_secs(5) {
            break false;
        }
        std::thread::sleep(Duration::from_millis(1));
    };
    let (send, receive) = mpsc::channel();
    let runtime = f.runtime.clone();
    let observer = std::thread::spawn(move || {
        let _ = send.send(runtime.metrics_snapshot());
    });
    let concurrent = receive.recv_timeout(Duration::from_secs(5));
    drop(held);
    observer.join().unwrap();
    let result = worker.join().unwrap();
    assert!(
        queued,
        "original paid claim did not enter device queue: {result:?}"
    );
    let metrics = concurrent
        .expect("Engine was held during original claim physical I/O")
        .unwrap();
    assert!(metrics.ready && !metrics.storage.prepared_write_pending);
    assert_eq!(metrics.state_head, head + 1);
    assert!(
        metrics.transaction_memory.used > 0,
        "original plan must retain its paid metadata"
    );
    let replay = result.unwrap();
    assert!(replay.transaction.idempotent_replay);
    assert_eq!(replay.transaction.commit_seq, head + 1);
    assert_eq!(replay.reclaimed_generations, [2]);
    assert_eq!(replay.physical_pending, 0);
    assert_eq!(quarantine_count(f.directory.path()), 1);
    assert_eq!(account.usage().used, 0);
    assert_eq!(f.device_io.snapshot().unwrap().inflight_operations, 0);
}

#[test]
fn reclaim_actual_common_wal_window_replay_wins_old_authenticated_parent_and_full_original_account()
{
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for leased in [false, true] {
        let f = fixture();
        let _lease = leased.then(|| f.runtime.pin_reclamation_generation_for_test().unwrap());
        let head = f.runtime.heads().unwrap().0;
        let account = f.runtime.test_reencryption_transaction_account().unwrap();
        let observed = account.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        observe_wal_control(
            &f.provider,
            Arc::new(move |_| {
                let usage = observed.usage();
                assert_ne!(
                    usage.used, usage.limit,
                    "original authenticated WAL window must resolve cached without more keys under full account"
                );
                seen.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }),
        );
        let replay = f
            .runtime
            .reclaim_with_commit_fault_for_test(
                "actual-original-wal-replay",
                &request(),
                ReclamationFault::ReplayOriginalWalWindow,
            )
            .unwrap();
        assert!(
            calls.load(Ordering::SeqCst) >= 16,
            "original and competing actual WAL windows must both authenticate"
        );
        assert!(replay.transaction.idempotent_replay);
        assert_eq!(replay.transaction.commit_seq, head + 1);
        assert_eq!(
            replay.reclaimed_generations,
            if leased { vec![] } else { vec![2] }
        );
        assert_eq!(replay.physical_pending, 0);
        assert_eq!(quarantine_count(f.directory.path()), usize::from(!leased));
        assert_eq!(account.usage().used, 0);
        assert_eq!(f.runtime.heads().unwrap(), (head + 1, head + 1, head + 1));
        assert_eq!(
            f.runtime
                .test_integration_record(head + 1)
                .unwrap()
                .audit
                .id,
            replay.transaction.trace_id
        );
        eprintln!(
            "reclaim common-WAL leased={leased} actual_provider_calls={}",
            calls.load(Ordering::SeqCst)
        );
    }
}
