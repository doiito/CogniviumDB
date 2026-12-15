//! Real claim I/O queue and the unchanged original work endpoint.
use super::kms::observe;
use super::*;
use crate::model::{IndexReclaimRequest, IndexReclaimResponse};
use cognivium_resource_governor::{IoClass, IoRequest, WorkloadId};
use std::sync::{Mutex, mpsc};

fn reclaim(
    runtime: &crate::engine::initialization::encrypted_bootstrap::index_runtime::EncryptedDatabaseRuntime,
    key: &str,
) -> crate::engine::Result<IndexReclaimResponse> {
    runtime.reclaim_index_generations("system", "claim-fulltext", key, &request())
}

fn request() -> IndexReclaimRequest {
    IndexReclaimRequest {
        retain_retired_generations: 0,
        minimum_retired_commits: 0,
        max_reclaims: 1,
        quarantine_grace_seconds: 3_600,
    }
}

fn hold_original_device(
    f: &ReencryptionRuntimeFixture,
) -> Vec<cognivium_resource_governor::IoPermit> {
    let limit = f.device_io.snapshot().unwrap().max_inflight_operations;
    (0..limit)
        .map(|ordinal| {
            f.device_io
                .acquire(
                    IoRequest::metadata(IoClass::Bulk, WorkloadId(95_000 + ordinal as u64)),
                    Deadline::unbounded(),
                )
                .unwrap()
        })
        .collect()
}
fn wait_for_actual_queue(f: &ReencryptionRuntimeFixture) -> bool {
    let started = std::time::Instant::now();
    loop {
        if f.device_io
            .snapshot()
            .unwrap()
            .classes
            .values()
            .any(|c| c.queued != 0)
        {
            return true;
        }
        if started.elapsed() >= Duration::from_secs(5) {
            return false;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn reclaim_authenticated_manifest_uses_no_index_kms() {
    let f = reencryption_runtime_fixture_for(ReencryptionTarget::Retired);
    let phases = Arc::new(Mutex::new(Vec::new()));
    let captured = phases.clone();
    observe(
        &f.provider,
        Arc::new(move |phase| {
            captured.lock().unwrap().push(phase);
            Ok(())
        }),
    );
    let response = reclaim(&f.runtime, "claim-phase-inventory").unwrap();
    assert_eq!(response.transaction.commit_seq, 6);
    assert_eq!(response.reclaimed_generations, [2]);
    assert_eq!(response.physical_pending, 0);
    assert!(phases.lock().unwrap().is_empty());
    eprintln!(
        "reclaim inventory actual_IndexKMS_phases=0; Catalog digest authenticates manifest without payload KMS"
    );
}

#[test]
fn reclaim_actual_io_queue_releases_engine_before_original_work_expires() {
    let f = reencryption_runtime_fixture_for(ReencryptionTarget::Retired);
    let original = Arc::new(Mutex::new(None::<Deadline>));
    let observed = original.clone();
    let limit = f.device_io.snapshot().unwrap().max_inflight_operations;
    let mut held = Vec::with_capacity(limit);
    for ordinal in 0..limit {
        held.push(
            f.device_io
                .acquire(
                    IoRequest::metadata(IoClass::Bulk, WorkloadId(95_000 + ordinal as u64)),
                    Deadline::unbounded(),
                )
                .unwrap(),
        );
    }
    let runtime = f.runtime.clone();
    let returned_clock = original.clone();
    let first = std::thread::spawn(move || {
        let result = runtime.with_reclamation_clock_probe_for_test(
            Arc::new(move |replay, deadline| {
                assert!(!replay);
                *observed.lock().unwrap() = Some(deadline);
            }),
            || reclaim(&runtime, "queued-reclamation"),
        );
        let deadline = returned_clock
            .lock()
            .unwrap()
            .expect("actual original work must be observed");
        (result, deadline.check().is_err())
    });
    let started = std::time::Instant::now();
    let queued = loop {
        let queued = f
            .device_io
            .snapshot()
            .unwrap()
            .classes
            .values()
            .any(|c| c.queued != 0);
        if queued {
            break true;
        }
        if started.elapsed() >= Duration::from_secs(5) {
            break false;
        }
        std::thread::sleep(Duration::from_millis(1));
    };
    if !queued {
        drop(held);
        panic!(
            "claim never entered actual original I/O queue: {:?}",
            first.join()
        );
    }
    let runtime = f.runtime.clone();
    let (send, receive) = mpsc::channel();
    let observer = std::thread::spawn(move || {
        let started = std::time::Instant::now();
        // Preserve the independent B4 Engine probe, then require the B5 full
        // operational metrics while every original device permit is held.
        let heads = runtime.heads().and_then(|heads| {
            runtime.metrics_snapshot().map(|metrics| {
                (
                    heads,
                    metrics.state_head,
                    metrics.storage.prepared_write_pending,
                )
            })
        });
        let deadline = original
            .lock()
            .unwrap()
            .expect("original clock precedes actual claim I/O");
        let expired_at_heads = deadline.check().is_err();
        let _ = send.send((heads, expired_at_heads, started.elapsed().as_millis()));
    });
    let heads = receive.recv_timeout(Duration::from_secs(5));
    // Always release the real permits and join both workers before assertions.
    drop(held);
    observer.join().unwrap();
    let (result, expired_at_return) = first.join().unwrap();
    let (heads, expired_at_heads, elapsed_ms) = heads.unwrap_or_else(|error| {
        panic!("original claim I/O heads five_seconds={error:?} late={:?} result={result:?} expired_at_return={expired_at_return}", receive.try_recv());
    });
    assert_eq!(heads.unwrap(), ((5, 5, 5), 5, false));
    let head = match &result {
        Ok(response) => {
            assert_eq!(response.transaction.commit_seq, 6);
            assert_eq!(response.reclaimed_generations, [2]);
            6
        }
        Err(Error::DeadlineExceeded) if expired_at_return => 5,
        Err(Error::Backpressure { code, .. })
            if expired_at_return
                && (code == "IO_ADMISSION_TIMEOUT" || code == "IO_OPERATION_DEADLINE") =>
        {
            5
        }
        _ => panic!("original_expired={expired_at_return}: {result:?}"),
    };
    assert_eq!(
        f.runtime
            .ingest(
                "tenant-live-set",
                "after-claim-queue",
                crate::engine::tests::input()
            )
            .unwrap()
            .commit_seq,
        head + 1
    );
    let metrics = f.runtime.metrics_snapshot().unwrap();
    assert_eq!(metrics.state_head, head + 1);
    assert!(!metrics.storage.prepared_write_pending);
    assert_eq!(metrics.transaction_memory.used, 0);
    assert_eq!(f.device_io.snapshot().unwrap().inflight_operations, 0);
    assert!(
        !expired_at_heads,
        "Engine heads waited for original claim deadline: heads_ms={elapsed_ms} expired_at_heads={expired_at_heads} expired_at_return={expired_at_return} result={result:?}"
    );
    eprintln!("fresh real claim queue: heads_ms={elapsed_ms}, original_expired={expired_at_heads}");
}

#[test]
fn reclaim_changed_original_parent_releases_claim_without_quarantine_then_retries() {
    let f = reencryption_runtime_fixture_for(ReencryptionTarget::Retired);
    let runtime = f.runtime.clone();
    let result = f
        .runtime
        .reclaim_index_generations_with_claim_hook_for_test(
            "system",
            "claim-fulltext",
            "stale-claim",
            &request(),
            move || {
                let metrics = runtime.metrics_snapshot()?;
                assert_eq!(metrics.state_head, 5);
                assert!(metrics.transaction_memory.used > 0);
                assert!(!metrics.storage.prepared_write_pending);
                assert_eq!(
                    runtime
                        .ingest(
                            "tenant-live-set",
                            "during-claim",
                            crate::engine::tests::input()
                        )?
                        .commit_seq,
                    6
                );
                Ok(())
            },
        );
    assert!(
        matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "ENCRYPTED_INDEX_RECLAIM_STALE"),
        "{result:?}"
    );
    assert_eq!(f.runtime.heads().unwrap(), (6, 6, 6));
    assert_eq!(
        f.runtime
            .index_generation_snapshot("system", "claim-fulltext", Some(Generation(2)))
            .unwrap()
            .unwrap()
            .state,
        LifecycleState::Retired
    );
    assert_eq!(quarantine_count(f.directory.path()), 0);
    assert_eq!(generation_count(f.directory.path()), 2);
    assert_eq!(
        f.runtime
            .metrics_snapshot()
            .unwrap()
            .transaction_memory
            .used,
        0
    );
    let retried = reclaim(&f.runtime, "stale-claim").unwrap();
    assert_eq!(retried.transaction.commit_seq, 7);
    assert_eq!(retried.reclaimed_generations, [2]);
}

#[test]
fn reclaim_postcommit_physical_phase_releases_engine_and_keeps_logical_metrics() {
    let f = reencryption_runtime_fixture_for(ReencryptionTarget::Retired);
    let runtime = f.runtime.clone();
    let response = f
        .runtime
        .reclaim_index_generations_with_physical_hook_for_test(
            "system",
            "claim-fulltext",
            "physical-handoff",
            &request(),
            move || {
                let metrics = runtime.metrics_snapshot().unwrap();
                assert_eq!(metrics.state_head, 6);
                assert_eq!(metrics.reclamation.index_generations_reclaimed_total, 1);
                assert_eq!(metrics.reclamation.index_artifact_quarantines_total, 0);
                assert_eq!(
                    runtime
                        .ingest(
                            "tenant-live-set",
                            "during-physical",
                            crate::engine::tests::input()
                        )
                        .unwrap()
                        .commit_seq,
                    7
                );
            },
        )
        .unwrap();
    assert_eq!(response.transaction.commit_seq, 6);
    assert_eq!(response.reclaimed_generations, [2]);
    assert_eq!(response.physical_pending, 0);
    assert!(response.quarantined_bytes > 0);
    assert_eq!(f.runtime.heads().unwrap(), (7, 7, 7));
    assert_eq!(quarantine_count(f.directory.path()), 1);
    assert_eq!(
        f.runtime
            .metrics_snapshot()
            .unwrap()
            .transaction_memory
            .used,
        0
    );
}

#[test]
fn reclaim_concurrent_same_request_serializes_claim_and_replays_original_result() {
    let f = reencryption_runtime_fixture_for(ReencryptionTarget::Retired);
    let barrier = Arc::new(std::sync::Barrier::new(3));
    let mut workers = Vec::new();
    for _ in 0..2 {
        let runtime = f.runtime.clone();
        let barrier = barrier.clone();
        workers.push(std::thread::spawn(move || {
            barrier.wait();
            reclaim(&runtime, "concurrent-reclaim")
        }));
    }
    barrier.wait();
    let mut results = workers
        .into_iter()
        .map(|w| w.join().unwrap().unwrap())
        .collect::<Vec<_>>();
    results.sort_by_key(|r| r.transaction.idempotent_replay);
    assert!(!results[0].transaction.idempotent_replay);
    assert!(results[1].transaction.idempotent_replay);
    for r in &results {
        assert_eq!(r.transaction.commit_seq, 6);
        assert_eq!(r.reclaimed_generations, [2]);
        assert!(r.leased_generations.is_empty());
        assert_eq!(r.physical_pending, 0);
    }
    assert_eq!(
        results[0].transaction.trace_id,
        results[1].transaction.trace_id
    );
    assert_eq!(f.runtime.heads().unwrap(), (6, 6, 6));
    assert_eq!(
        f.runtime
            .metrics_snapshot()
            .unwrap()
            .reclamation
            .index_generations_reclaimed_total,
        1
    );
}

#[test]
fn reclaim_original_transaction_pressure_refuses_fresh_but_keeps_committed_replay() {
    let f = reencryption_runtime_fixture_for(ReencryptionTarget::Retired);
    let account = f.runtime.test_reencryption_transaction_account().unwrap();
    let pressure = account.reserve(account.usage().limit - 1).unwrap();
    let before = f
        .device_io
        .snapshot()
        .unwrap()
        .classes
        .values()
        .map(|c| c.admitted_total)
        .sum::<u64>();
    let rejected = reclaim(&f.runtime, "pressured-reclaim");
    assert!(
        matches!(rejected, Err(Error::Backpressure { ref code, .. }) if code == "MEMORY_BUDGET_EXCEEDED"),
        "{rejected:?}"
    );
    let after = f
        .device_io
        .snapshot()
        .unwrap()
        .classes
        .values()
        .map(|c| c.admitted_total)
        .sum::<u64>();
    assert_eq!(before, after);
    assert_eq!(f.runtime.heads().unwrap(), (5, 5, 5));
    assert_eq!(account.usage().used, account.usage().limit - 1);
    drop(pressure);
    let committed = reclaim(&f.runtime, "pressured-reclaim").unwrap();
    let pressure = account.reserve(account.usage().limit - 1).unwrap();
    let replay = reclaim(&f.runtime, "pressured-reclaim").unwrap();
    assert!(replay.transaction.idempotent_replay);
    assert_eq!(replay.transaction.trace_id, committed.transaction.trace_id);
    assert_eq!(replay.reclaimed_generations, [2]);
    assert_eq!(replay.physical_pending, 0);
    drop(pressure);
    assert_eq!(account.usage().used, 0);
}

#[test]
fn reclaim_capture_exact_and_one_byte_short_charge_only_original_account() {
    let f = reencryption_runtime_fixture_for(ReencryptionTarget::Retired);
    let account = f.runtime.test_reencryption_transaction_account().unwrap();
    let charge = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = charge.clone();
    let shared = account.clone();
    let result = f
        .runtime
        .reclaim_index_generations_with_claim_hook_for_test(
            "system",
            "claim-fulltext",
            "capture-boundary",
            &request(),
            move || {
                observed.store(shared.usage().used, Ordering::SeqCst);
                Err(Error::Conflict("test stop after actual claims".into()))
            },
        );
    assert!(matches!(result, Err(Error::Conflict(_))));
    let bytes = charge.load(Ordering::SeqCst);
    assert!(bytes > 0);
    assert_eq!(account.usage().used, 0);
    for short in [true, false] {
        let available = bytes - usize::from(short);
        let pressure = account.reserve(account.usage().limit - available).unwrap();
        let entered = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let observed = entered.clone();
        let result = f
            .runtime
            .reclaim_index_generations_with_claim_hook_for_test(
                "system",
                "claim-fulltext",
                "capture-boundary",
                &request(),
                move || {
                    observed.store(true, Ordering::SeqCst);
                    Err(Error::Conflict("test stop after actual claims".into()))
                },
            );
        if short {
            assert!(
                matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "MEMORY_BUDGET_EXCEEDED")
            );
            assert!(!entered.load(Ordering::SeqCst));
        } else {
            assert!(matches!(result, Err(Error::Conflict(_))));
            assert!(entered.load(Ordering::SeqCst));
        }
        assert_eq!(account.usage().used, account.usage().limit - available);
        drop(pressure);
        assert_eq!(account.usage().used, 0);
        assert_eq!(f.runtime.heads().unwrap(), (5, 5, 5));
        assert_eq!(quarantine_count(f.directory.path()), 0);
    }
    assert_eq!(
        reclaim(&f.runtime, "capture-boundary")
            .unwrap()
            .transaction
            .commit_seq,
        6
    );
}

#[test]
fn reclaim_replay_artifact_pressure_keeps_cached_success_then_refunds_and_recovers() {
    let f = reencryption_runtime_fixture_for(ReencryptionTarget::Retired);
    let committed = reclaim(&f.runtime, "artifact-pressure").unwrap();
    let usage = f.runtime.metrics_snapshot().unwrap().artifact_load.memory;
    let pressure = f
        .runtime
        .reserve_reclamation_artifact_memory_for_test(usage.limit - usage.used - 1)
        .unwrap();
    let replay = reclaim(&f.runtime, "artifact-pressure").unwrap();
    assert!(replay.transaction.idempotent_replay);
    assert_eq!(replay.transaction.trace_id, committed.transaction.trace_id);
    assert_eq!(replay.reclaimed_generations, [2]);
    assert!(replay.physical_pending >= 1);
    drop(pressure);
    assert_eq!(
        f.runtime
            .metrics_snapshot()
            .unwrap()
            .artifact_load
            .memory
            .used,
        usage.used
    );
    let retry = reclaim(&f.runtime, "artifact-pressure").unwrap();
    assert!(retry.transaction.idempotent_replay);
    assert_eq!(retry.physical_pending, 0);
    assert_eq!(f.runtime.heads().unwrap(), (6, 6, 6));
}

#[cfg(feature = "fault-injection")]
#[test]
fn reclaim_physical_error_leaves_durable_debt_and_original_replay_recovers_it() {
    let f = reencryption_runtime_fixture_for(ReencryptionTarget::Retired);
    let faults = f.runtime.reclamation_faults_for_test().unwrap();
    faults
        .arm(
            cognivium_index_artifact_local::ReclamationFaultPoint::BeforeRename,
            1,
            cognivium_testkit::fault::FaultAction::Error,
        )
        .unwrap();
    let committed = reclaim(&f.runtime, "physical-debt").unwrap();
    assert_eq!(committed.transaction.commit_seq, 6);
    assert_eq!(committed.physical_pending, 1);
    assert_eq!(generation_count(f.directory.path()), 2);
    let account = f.runtime.test_reencryption_transaction_account().unwrap();
    let pressure = account.reserve(account.usage().limit - 1).unwrap();
    let replay = reclaim(&f.runtime, "physical-debt").unwrap();
    assert!(replay.transaction.idempotent_replay);
    assert_eq!(replay.transaction.trace_id, committed.transaction.trace_id);
    assert_eq!(replay.reclaimed_generations, [2]);
    assert_eq!(replay.physical_pending, 0);
    assert!(replay.quarantined_bytes > 0);
    assert_eq!(generation_count(f.directory.path()), 1);
    drop(pressure);
    assert_eq!(account.usage().used, 0);
}

#[test]
fn reclaim_claim_and_postcommit_unwind_release_engine_but_keep_reopen_barrier() {
    for after_commit in [false, true] {
        let f = reencryption_runtime_fixture_for(ReencryptionTarget::Retired);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if after_commit {
                f.runtime
                    .reclaim_index_generations_with_physical_hook_for_test(
                        "system",
                        "claim-fulltext",
                        "unwind-reclaim",
                        &request(),
                        || panic!("after durable reclaim before physical move"),
                    )
            } else {
                f.runtime
                    .reclaim_index_generations_with_claim_hook_for_test(
                        "system",
                        "claim-fulltext",
                        "unwind-reclaim",
                        &request(),
                        || panic!("after actual physical claim before WAL"),
                    )
            }
        }));
        assert!(result.is_err());
        let head = if after_commit { 6 } else { 5 };
        assert_eq!(f.runtime.heads().unwrap(), (head, head, head));
        assert_eq!(
            f.runtime
                .metrics_snapshot()
                .unwrap()
                .transaction_memory
                .used,
            0
        );
        assert_eq!(quarantine_count(f.directory.path()), 0);
        assert!(
            matches!(reclaim(&f.runtime, "unwind-reclaim"), Err(Error::RecoveryRequired { ref code, .. }) if code == "ENCRYPTED_INDEX_RECLAMATION_POISONED")
        );
        assert_eq!(
            f.runtime
                .ingest(
                    "tenant-live-set",
                    "after-reclaim-unwind",
                    crate::engine::tests::input()
                )
                .unwrap()
                .commit_seq,
            head + 1
        );
    }
}

#[test]
fn reclaim_replay_real_io_queue_releases_engine_with_original_transaction_pressure() {
    let f = reencryption_runtime_fixture_for(ReencryptionTarget::Retired);
    let committed = reclaim(&f.runtime, "replay-queue").unwrap();
    let account = f.runtime.test_reencryption_transaction_account().unwrap();
    let pressure = account.reserve(account.usage().limit - 1).unwrap();
    let held = hold_original_device(&f);
    let original = Arc::new(Mutex::new(None::<Deadline>));
    let observed = original.clone();
    let runtime = f.runtime.clone();
    let first = std::thread::spawn(move || {
        runtime.with_reclamation_clock_probe_for_test(
            Arc::new(move |replay, deadline| {
                assert!(replay);
                *observed.lock().unwrap() = Some(deadline);
            }),
            || reclaim(&runtime, "replay-queue"),
        )
    });
    if !wait_for_actual_queue(&f) {
        drop(held);
        panic!(
            "replay did not enter original device queue: {:?}",
            first.join()
        );
    }
    let (send, receive) = mpsc::channel();
    let runtime = f.runtime.clone();
    let observer = std::thread::spawn(move || {
        let heads = runtime.heads().and_then(|heads| {
            runtime.metrics_snapshot().map(|metrics| {
                (
                    heads,
                    metrics.state_head,
                    metrics.storage.prepared_write_pending,
                )
            })
        });
        let expired = original.lock().unwrap().unwrap().check().is_err();
        let _ = send.send((heads, expired));
    });
    let concurrent = receive.recv_timeout(Duration::from_secs(5));
    drop(held);
    observer.join().unwrap();
    let result = first.join().unwrap();
    let (heads, expired) = concurrent.unwrap_or_else(|error| {
        panic!(
            "replay Engine blocked by physical recovery {error:?} late={:?} result={result:?}",
            receive.try_recv()
        );
    });
    assert_eq!(heads.unwrap(), ((6, 6, 6), 6, false));
    assert!(!expired);
    let replay = result.unwrap();
    assert!(replay.transaction.idempotent_replay);
    assert_eq!(replay.transaction.trace_id, committed.transaction.trace_id);
    assert_eq!(replay.reclaimed_generations, [2]);
    assert_eq!(replay.physical_pending, 0);
    drop(pressure);
    assert_eq!(account.usage().used, 0);
    let metrics = f.runtime.metrics_snapshot().unwrap();
    assert_eq!(metrics.state_head, 6);
    assert!(!metrics.storage.prepared_write_pending);
    assert_eq!(f.device_io.snapshot().unwrap().inflight_operations, 0);
    eprintln!("cached replay real queue: native heads available, original_expired={expired}");
}

#[test]
fn reclaim_actual_original_deadline_expires_without_wal_and_fresh_request_retries() {
    let f = reencryption_runtime_fixture_for(ReencryptionTarget::Retired);
    let held = hold_original_device(&f);
    let original = Arc::new(Mutex::new(None::<Deadline>));
    let observed = original.clone();
    let at_return = original.clone();
    let runtime = f.runtime.clone();
    let (send, receive) = mpsc::channel();
    let first = std::thread::spawn(move || {
        let result = runtime.with_reclamation_clock_probe_for_test(
            Arc::new(move |replay, deadline| {
                assert!(!replay);
                *observed.lock().unwrap() = Some(deadline);
            }),
            || reclaim(&runtime, "original-deadline"),
        );
        let expired = at_return.lock().unwrap().unwrap().check().is_err();
        let _ = send.send((result, expired));
    });
    let queued = wait_for_actual_queue(&f);
    // Wait on the genuine original configured endpoint; 35s is only an outer
    // observer bound for the unchanged 30s fixture work, never a replacement.
    let terminal = receive.recv_timeout(Duration::from_secs(35));
    drop(held);
    first.join().unwrap();
    assert!(queued);
    let (result, expired) = terminal.unwrap_or_else(|error| {
        panic!(
            "native did not respect original endpoint {error:?} late={:?}",
            receive.try_recv()
        );
    });
    assert!(expired, "{result:?}");
    assert!(
        matches!(result, Err(Error::DeadlineExceeded))
            || matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "IO_ADMISSION_TIMEOUT" || code == "IO_OPERATION_DEADLINE"),
        "{result:?}"
    );
    assert_eq!(f.runtime.heads().unwrap(), (5, 5, 5));
    assert_eq!(quarantine_count(f.directory.path()), 0);
    assert_eq!(
        f.runtime
            .metrics_snapshot()
            .unwrap()
            .transaction_memory
            .used,
        0
    );
    let retry = reclaim(&f.runtime, "original-deadline").unwrap();
    assert_eq!(retry.transaction.commit_seq, 6);
    assert_eq!(retry.reclaimed_generations, [2]);
}
