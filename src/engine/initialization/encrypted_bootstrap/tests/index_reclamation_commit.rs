//! Actual reclamation at all observed WAL/Control boundaries.
use super::kms::{Phase, observe_wal_control};
use super::rebinding_open::Gate;
use super::*;
use crate::engine::test_native_wait::native_task_wait;
use crate::model::IndexReclaimRequest;
use std::sync::{Mutex, atomic::AtomicUsize, mpsc};

#[path = "index_reclamation_faults.rs"]
mod faults;
#[path = "index_reclamation_identity.rs"]
mod identity;
#[path = "index_reclamation_ownership.rs"]
mod ownership;
#[path = "index_reclamation_pressure.rs"]
mod pressure;
#[path = "index_reclamation_replay.rs"]
mod replay;
#[path = "index_reclamation_work.rs"]
mod work;

fn request() -> IndexReclaimRequest {
    IndexReclaimRequest {
        retain_retired_generations: 0,
        minimum_retired_commits: 0,
        max_reclaims: 1,
        quarantine_grace_seconds: 3600,
    }
}

fn fixture() -> ReencryptionRuntimeFixture {
    let f = reencryption_runtime_fixture_with_wal(
        ReencryptionTarget::Retired,
        false,
        crate::engine::DEFAULT_INDEX_REENCRYPTION_IO_BUDGET_BYTES,
        Some(1024),
    );
    let head = f.runtime.heads().unwrap().0;
    let mut input = crate::engine::tests::input();
    input.text = "actual reclamation rotation predecessor ".repeat(128);
    assert_eq!(
        f.runtime
            .ingest("reclamation-predecessor", "fill-current", input)
            .unwrap()
            .commit_seq,
        head + 1
    );
    f
}

fn phases() -> Vec<Phase> {
    phases_for(false)
}

fn phases_for(leased: bool) -> Vec<Phase> {
    let f = fixture();
    let _lease = leased.then(|| f.runtime.pin_reclamation_generation_for_test().unwrap());
    let head = f.runtime.heads().unwrap().0;
    let phases = Arc::new(Mutex::new(Vec::new()));
    let observed = phases.clone();
    observe_wal_control(
        &f.provider,
        Arc::new(move |phase| {
            observed.lock().unwrap().push(phase);
            Ok(())
        }),
    );
    let result = f
        .runtime
        .reclaim_index_generations(
            "system",
            "claim-fulltext",
            "actual-reclamation-inventory",
            &request(),
        )
        .unwrap();
    assert_eq!(result.transaction.commit_seq, head + 1);
    assert_eq!(
        result.reclaimed_generations,
        if leased { vec![] } else { vec![2] }
    );
    assert_eq!(
        result.leased_generations,
        if leased { vec![2] } else { vec![] }
    );
    assert_eq!(result.physical_pending, 0);
    let phases = phases.lock().unwrap().clone();
    assert_eq!(
        phases.iter().filter(|p| **p == Phase::Generate).count(),
        4,
        "{phases:?}"
    );
    assert!(
        phases.iter().filter(|p| **p == Phase::Decrypt).count() >= 4,
        "{phases:?}"
    );
    eprintln!("index-reclamation leased={leased} actual_Wal_Control_phases={phases:?}");
    phases
}

#[test]
fn reclaim_every_actual_wal_control_phase_releases_engine_and_preserves_old_claim_parent() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for (offset, phase) in phases().into_iter().enumerate() {
        let f = fixture();
        let head = f.runtime.heads().unwrap().0;
        let id = IndexId::parse("claim-fulltext").unwrap();
        let active = f.runtime.active_index_for_test(&id).unwrap().unwrap();
        let gate = Arc::new(Gate::default());
        let entered = gate.clone();
        let calls = AtomicUsize::new(0);
        observe_wal_control(
            &f.provider,
            Arc::new(move |actual| {
                if calls.fetch_add(1, Ordering::SeqCst) == offset {
                    assert_eq!(actual, phase);
                    entered.enter();
                }
                Ok(())
            }),
        );
        let runtime = f.runtime.clone();
        let worker = std::thread::spawn(move || {
            runtime.reclaim_index_generations(
                "system",
                "claim-fulltext",
                "original-reclamation-parent",
                &request(),
            )
        });
        if !gate.wait() {
            gate.release();
            panic!("WAL {offset}/{phase:?} not reached: {:?}", worker.join());
        }
        let before_io = f.device_io.snapshot().unwrap();
        let (send, receive) = mpsc::channel();
        let (progress, early_progress) = mpsc::channel();
        let (task_send, task_receive) = mpsc::channel();
        let runtime = f.runtime.clone();
        let writer = std::thread::spawn(move || {
            let _ = task_send.send(std::fs::read_link("/proc/thread-self"));
            let started = std::time::Instant::now();
            let metrics = runtime
                .metrics_snapshot()
                .map(|m| (m.state_head, m.storage.prepared_write_pending));
            let metrics_ms = started.elapsed().as_millis();
            let _ = progress.send((
                metrics_ms,
                metrics.as_ref().copied().map_err(|e| format!("{e:?}")),
            ));
            let write = runtime.ingest(
                "independent-reclamation",
                "advance-parent",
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
        let result = worker.join().unwrap();
        let (metrics, metrics_ms, write, total_ms) = concurrent.unwrap_or_else(|error| {
            let after_io = f.device_io.snapshot().unwrap();
            panic!("index-reclamation offset={offset} phase={phase:?} original5s={error:?} early={early:?} late={:?} original={result:?} before_io={before_io:?} after_io={after_io:?} native_wait_before_release={native_wait:?}", receive.try_recv());
        });
        eprintln!(
            "index-reclamation {offset}/{phase:?} metrics_ms={metrics_ms} independent_total_ms={total_ms}"
        );
        assert_eq!(metrics.unwrap(), (head, false));
        assert_eq!(write.unwrap().commit_seq, head + 1);
        assert!(
            matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "ENCRYPTED_INDEX_RECLAIM_STALE" || code == "ENCRYPTED_INDEX_COMMIT_STALE"),
            "{offset}/{phase:?}: {result:?}"
        );
        assert_eq!(f.runtime.heads().unwrap(), (head + 1, head + 1, head + 1));
        assert!(Arc::ptr_eq(
            &active,
            &f.runtime.active_index_for_test(&id).unwrap().unwrap()
        ));
        assert_eq!(active.watermark().delta_seq, CommitSeq(head + 1));
        assert_eq!(
            f.runtime
                .index_generation_snapshot("system", id.as_str(), Some(Generation(2)))
                .unwrap()
                .unwrap()
                .state,
            LifecycleState::Retired
        );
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
        let retry = f
            .runtime
            .reclaim_index_generations(
                "system",
                id.as_str(),
                "original-reclamation-parent",
                &request(),
            )
            .unwrap();
        assert_eq!(retry.transaction.commit_seq, head + 2);
        assert_eq!(retry.reclaimed_generations, [2]);
        assert_eq!(retry.physical_pending, 0);
    }
}
