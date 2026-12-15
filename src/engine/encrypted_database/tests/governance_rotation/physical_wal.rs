//! Exercise the original governance path at real WAL publication boundaries.
use super::cases::{Case, Kind};
use super::*;
use crate::engine::encrypted_index_commit::{GovernanceClockProbe, GovernanceClockScope};
use cognivium_wal::{FaultAction, FaultPoint};
use std::time::Instant;

struct Observed {
    fixture: Fixture,
    point: FaultPoint,
    early: bool,
    query: Result<u64>,
    original_writer_waited: bool,
}

fn physical_window(point: FaultPoint) -> Observed {
    let f = fixture();
    let case = Case::setup(&f, Kind::Claim);
    let head = f.db.commit_seq().unwrap();
    f.db.runtime.enable_retrieve_diagnostics_for_test();
    let faults =
        f.db.runtime
            .encrypted_checkpoint_fault_controller_for_test()
            .unwrap();
    let (early, query, original_writer_waited) = std::thread::scope(|scope| {
        // Closure-local release owner drops before scope joins on every unwind.
        let pause = faults.arm_releasable_pause(point, 1).unwrap();
        let db = f.db.clone();
        let candidate = case.clone();
        let primary = scope.spawn(move || candidate.execute(&db, "physical-governance"));
        assert!(pause.wait_until_entered(Duration::from_secs(10)).unwrap());
        let (sent, received) = mpsc::channel();
        let db = f.db.clone();
        let query = scope.spawn(move || {
            let request = RetrievalRequest {
                query: "governance".into(),
                ..Default::default()
            };
            assert_eq!(request.deadline_ms, 1000);
            let started = Instant::now();
            let result = db.retrieve("tenant-a", &request).map(|b| b.snapshot_seq);
            eprintln!(
                "governance-physical point={point:?} query_elapsed_us={} result={result:?}",
                started.elapsed().as_micros()
            );
            sent.send(result).unwrap();
        });
        let db = f.db.clone();
        let independent = scope.spawn(move || {
            db.ingest(
                "tenant-independent",
                "physical-independent",
                crate::engine::tests::input(),
            )
        });
        let early = received.recv_timeout(Duration::from_secs(5)).ok();
        let mut waited = false;
        if early.is_some() {
            let end = Instant::now() + Duration::from_secs(5);
            while Instant::now() < end {
                if f.db.runtime.waiting_knowledge_writers_for_test().ok() == Some(1) {
                    waited = true;
                    break;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        drop(pause);
        assert_eq!(primary.join().unwrap().unwrap(), (head + 1, false));
        assert_eq!(independent.join().unwrap().unwrap().commit_seq, head + 2);
        query.join().unwrap();
        let returned_early = early.is_some();
        let completed = early.unwrap_or_else(|| received.recv().unwrap());
        (returned_early, completed, waited)
    });
    assert_head(&f.db, head + 2);
    assert_eq!(
        case.execute(&f.db, "physical-governance").unwrap(),
        (head + 1, true)
    );
    Observed {
        fixture: f,
        point,
        early,
        query,
        original_writer_waited,
    }
}

#[test]
fn governance_physical_rotation_and_append_keep_fresh_query_live() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let observed = [FaultPoint::V4HeadReplaced, FaultPoint::V4RecordWritten].map(physical_window);
    // Keep both actual input roots alive until the final verdict.
    for item in &observed {
        let head = item.fixture.db.commit_seq().unwrap();
        assert!(
            item.early
                && item.query.as_ref().ok() == Some(&(head - 2))
                && item.original_writer_waited,
            "governance physical WAL retained Engine at {:?}: early={} query={:?} ordinary_waited={}",
            item.point,
            item.early,
            item.query,
            item.original_writer_waited
        );
    }
    for item in observed {
        let head = item.fixture.db.commit_seq().unwrap();
        let f = super::matrix::reopen(item.fixture);
        assert_head(&f.db, head);
        assert_eq!(
            Case::setup(&f, Kind::Claim)
                .execute(&f.db, "physical-governance")
                .unwrap(),
            (head - 1, true)
        );
    }
}

#[test]
fn governance_durable_witness_result_applies_after_original_reaper_endpoint() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let case = Case::setup(&f, Kind::ReaperReview);
    match &case {
        Case::Reaper(request) => assert_eq!(request.deadline_ms, 1000),
        _ => unreachable!(),
    }
    let head = f.db.commit_seq().unwrap();
    let clock = GovernanceClockProbe::new();
    let faults =
        f.db.runtime
            .encrypted_checkpoint_fault_controller_for_test()
            .unwrap();
    std::thread::scope(|scope| {
        let pause = faults
            .arm_releasable_pause(FaultPoint::V4WitnessFrameSynced, 1)
            .unwrap();
        let db = f.db.clone();
        let candidate = case.clone();
        let observer = clock.clone();
        let primary = scope.spawn(move || {
            let _clock = GovernanceClockScope::enter(observer);
            candidate.execute(&db, "late-durable-governance")
        });
        assert!(pause.wait_until_entered(Duration::from_secs(10)).unwrap());
        let deadline = clock.observed().expect("actual original reaper endpoint");
        let observation_end = Instant::now() + Duration::from_secs(10);
        while deadline.check().is_ok() {
            assert!(Instant::now() < observation_end);
            std::thread::sleep(Duration::from_millis(1));
        }
        drop(pause);
        assert_eq!(primary.join().unwrap().unwrap(), (head + 1, false));
    });
    assert_head(&f.db, head + 1);
    assert_eq!(
        case.execute(&f.db, "late-durable-governance").unwrap(),
        (head + 1, true)
    );
    let f = super::matrix::reopen(f);
    assert_head(&f.db, head + 1);
    assert_eq!(
        case.execute(&f.db, "late-durable-governance").unwrap(),
        (head + 1, true)
    );
}

#[test]
fn governance_physical_wal_unwind_keeps_engine_observable_and_reopens_exact_prefix() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    // Existing process_segment_fault_matrix recovers a complete AEAD record
    // after RecordWritten, even before the witness sync. An in-process unwind
    // preserves those bytes; it does not simulate their loss on power failure.
    for (point, recovered_append) in [
        (FaultPoint::V4SegmentCreated, false),
        (FaultPoint::V4RecordWritten, true),
        (FaultPoint::V4WitnessFrameSynced, true),
    ] {
        let f = fixture();
        let case = Case::setup(&f, Kind::Claim);
        let head = f.db.commit_seq().unwrap();
        f.db.runtime
            .encrypted_checkpoint_fault_controller_for_test()
            .unwrap()
            .arm(point, 1, FaultAction::Panic)
            .unwrap();
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                case.execute(&f.db, "panic-physical-governance")
            }))
            .is_err()
        );
        let metrics =
            f.db.metrics()
                .expect("physical panic must leave Engine observable");
        assert!(!metrics.ready);
        assert!(!metrics.storage.prepared_write_pending);
        assert_eq!(metrics.transaction_memory.used, 0);
        assert!(matches!(
            case.execute(&f.db, "panic-physical-governance"),
            Err(Error::RecoveryRequired { .. })
        ));
        let f = super::matrix::reopen(f);
        assert_head(&f.db, head + u64::from(recovered_append));
        assert_eq!(
            case.execute(&f.db, "panic-physical-governance").unwrap(),
            (head + 1, recovered_append)
        );
        assert_head(&f.db, head + 1);
    }
}
