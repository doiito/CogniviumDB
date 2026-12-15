//! Preserve the original physical endpoint while the logical final stays None.
use super::*;
use std::sync::atomic::AtomicBool;

#[test]
fn reclaim_original_work_expiry_before_wal_leaves_durable_debt_then_cached_replay_recovers() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let head = f.runtime.heads().unwrap().0;
    let original = Arc::new(Mutex::new(None::<Deadline>));
    let seen = original.clone();
    let claimed = Arc::new(Gate::default());
    let claim_hook = claimed.clone();
    let wal_gate = Arc::new(Gate::default());
    let entered = wal_gate.clone();
    let calls = AtomicUsize::new(0);
    observe_wal_control(
        &f.provider,
        Arc::new(move |phase| {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                eprintln!("reclaim expired-work first_WAL_phase={phase:?}");
                entered.enter();
            }
            Ok(())
        }),
    );
    let runtime = f.runtime.clone();
    let worker = std::thread::spawn(move || {
        runtime.with_reclamation_clock_probe_for_test(
            Arc::new(move |replay, deadline| {
                assert!(!replay);
                *seen.lock().unwrap() = Some(deadline);
            }),
            || {
                runtime.reclaim_index_generations_with_claim_hook_for_test(
                    "system",
                    "claim-fulltext",
                    "expired-original-work",
                    &request(),
                    move || {
                        claim_hook.enter();
                        Ok(())
                    },
                )
            },
        )
    });
    if !claimed.wait() {
        claimed.release();
        wal_gate.release();
        panic!("original claim was not acquired: {:?}", worker.join());
    }
    let deadline = *original.lock().unwrap();
    let Some(deadline) = deadline else {
        claimed.release();
        wal_gate.release();
        panic!(
            "original physical endpoint was not observed: {:?}",
            worker.join()
        );
    };
    let before = f.runtime.metrics_snapshot();
    let began = std::time::Instant::now();
    // This bounds observation only. The actual unchanged fixture endpoint,
    // created after selection, is the sole expiry predicate.
    let expired = loop {
        if deadline.check().is_err() {
            break true;
        }
        if began.elapsed() >= Duration::from_secs(35) {
            break false;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    claimed.release();
    if !wal_gate.wait() {
        wal_gate.release();
        panic!(
            "None final did not reach actual WAL after original work expired: {:?}",
            worker.join()
        );
    }
    let in_wal = f.runtime.metrics_snapshot();
    let still_expired = deadline.check().is_err();
    wal_gate.release();
    let result = worker.join().unwrap();
    assert!(expired && still_expired);
    for metrics in [before.unwrap(), in_wal.unwrap()] {
        assert_eq!(metrics.state_head, head);
        assert!(!metrics.storage.prepared_write_pending);
        assert!(metrics.ready && metrics.transaction_memory.used > 0);
    }
    let committed = result.unwrap();
    assert_eq!(committed.transaction.commit_seq, head + 1);
    assert!(!committed.transaction.idempotent_replay);
    assert_eq!(committed.reclaimed_generations, [2]);
    assert_eq!(committed.physical_pending, 1);
    assert_eq!(committed.quarantined_bytes, 0);
    assert_eq!(quarantine_count(f.directory.path()), 0);
    assert_eq!(
        f.runtime
            .metrics_snapshot()
            .unwrap()
            .transaction_memory
            .used,
        0
    );
    observe_wal_control(&f.provider, Arc::new(|_| Ok(())));
    let new_window = Arc::new(AtomicBool::new(false));
    let saw_new = new_window.clone();
    let replay = f
        .runtime
        .with_reclamation_clock_probe_for_test(
            Arc::new(move |replay, deadline| {
                assert!(replay && deadline.check().is_ok());
                saw_new.store(true, Ordering::SeqCst);
            }),
            || {
                f.runtime.reclaim_index_generations(
                    "system",
                    "claim-fulltext",
                    "expired-original-work",
                    &request(),
                )
            },
        )
        .unwrap();
    assert!(new_window.load(Ordering::SeqCst));
    assert!(replay.transaction.idempotent_replay);
    assert_eq!(replay.transaction.trace_id, committed.transaction.trace_id);
    assert_eq!(replay.transaction.id, "claim-fulltext");
    assert_eq!(replay.reclaimed_generations, [2]);
    assert_eq!(replay.physical_pending, 0);
    assert_eq!(quarantine_count(f.directory.path()), 1);
    assert_eq!(f.runtime.heads().unwrap(), (head + 1, head + 1, head + 1));
    assert_eq!(
        f.runtime
            .metrics_snapshot()
            .unwrap()
            .transaction_memory
            .used,
        0
    );
}
