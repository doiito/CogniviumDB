//! Real native business contracts at physical WAL boundaries.
use super::super::physical_wal_test_support as physical;
use super::cases::{Case, Kind};
use super::*;
use cognivium_wal::{FaultAction, FaultPoint};

fn window_case(f: &Fixture, kind: Kind) -> Case {
    let mut case = Case::setup(f, kind);
    // Only the new pause fixture uses this declared caller budget. The old
    // matrices and the default-clock contract below keep their original values.
    match &mut case {
        Case::Consolidation(request) => request.deadline_ms = 30_000,
        Case::Ttl(request) => request.deadline_ms = 30_000,
        Case::Memory(_) => {}
        _ => unreachable!("selected physical business fixture"),
    }
    case
}

#[test]
fn business_physical_wal_keeps_new_query_live_and_original_writer_serial() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let mut observed = Vec::new();
    for kind in [Kind::Create, Kind::Consolidation, Kind::Ttl] {
        for point in [FaultPoint::V4HeadReplaced, FaultPoint::V4RecordWritten] {
            let f = fixture();
            let case = window_case(&f, kind);
            let candidate = case.clone();
            let window = physical::window(&f.db, point, move |db| {
                candidate.execute(db, "physical-business")
            });
            observed.push((f, case, kind, window));
        }
    }
    // Retain every actual input through the final liveness verdict.
    for (_, _, kind, window) in &observed {
        window.assert_live(&format!("business/{kind:?}"));
    }
    for (f, case, _, window) in observed {
        let head = window.head;
        window.assert_committed(&f.db);
        assert_eq!(f.db.metrics().unwrap().consolidation_memory.memory.used, 0);
        assert_eq!(
            case.execute(&f.db, "physical-business").unwrap(),
            (head + 1, true)
        );
        let f = super::matrix::reopen(f);
        assert_head(&f.db, head + 2);
        assert_eq!(
            case.execute(&f.db, "physical-business").unwrap(),
            (head + 1, true)
        );
    }
}

#[test]
fn business_physical_wal_unwind_keeps_engine_observable_and_recovers_exact_prefix() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in [Kind::Create, Kind::Consolidation, Kind::Ttl] {
        for (point, appended) in [
            (FaultPoint::V4SegmentCreated, false),
            (FaultPoint::V4RecordWritten, true),
            (FaultPoint::V4WitnessFrameSynced, true),
        ] {
            let f = fixture();
            let case = Case::setup(&f, kind);
            let head = f.db.commit_seq().unwrap();
            f.db.runtime
                .encrypted_checkpoint_fault_controller_for_test()
                .unwrap()
                .arm(point, 1, FaultAction::Panic)
                .unwrap();
            if let Ok(outcome) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                case.execute(&f.db, "panic-physical-business")
            })) {
                panic!(
                    "business {kind:?} returned before the expected unwind at {point:?}, head={head}, outcome={outcome:?}"
                );
            }
            physical::assert_unwind_observable(&f.db);
            assert_eq!(f.db.metrics().unwrap().consolidation_memory.memory.used, 0);
            assert!(matches!(
                case.execute(&f.db, "panic-physical-business"),
                Err(Error::RecoveryRequired { .. })
            ));
            let f = super::matrix::reopen(f);
            assert_head(&f.db, head + u64::from(appended));
            assert_eq!(
                case.execute(&f.db, "panic-physical-business").unwrap(),
                (head + 1, appended)
            );
            assert_head(&f.db, head + 1);
        }
    }
}

#[test]
fn business_durable_ttl_applies_after_its_actual_default_endpoint() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let mut case = Case::setup(&f, Kind::Ttl);
    let Case::Ttl(request) = &mut case else {
        unreachable!()
    };
    request.deadline_ms = crate::model::MemoryTtlReapRequest::default().deadline_ms;
    assert_eq!(request.deadline_ms, 1000);
    let head = f.db.commit_seq().unwrap();
    let candidate = case.clone();
    physical::after_original_endpoint(&f.db, move |db| {
        candidate.execute(db, "late-physical-business")
    });
    assert_head(&f.db, head + 1);
    assert_eq!(
        case.execute(&f.db, "late-physical-business").unwrap(),
        (head + 1, true)
    );
    let f = super::matrix::reopen(f);
    assert_head(&f.db, head + 1);
    assert_eq!(
        case.execute(&f.db, "late-physical-business").unwrap(),
        (head + 1, true)
    );
}
