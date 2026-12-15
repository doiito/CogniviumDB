//! Semantic document/management contracts retain their original typed owners.
use super::super::physical_wal_test_support as physical;
use super::cases::{Case, Kind};
use super::*;
use cognivium_wal::{FaultAction, FaultPoint};

fn window_case(f: &Fixture, kind: Kind) -> Case {
    let mut case = Case::setup(f, kind);
    match &mut case {
        Case::Context(request) => request.deadline_ms = 30_000,
        Case::Document(request) => request.deadline_ms = 30_000,
        Case::ProjectionBuild(request) => request.deadline_ms = 30_000,
        _ => unreachable!("selected physical semantic fixture"),
    }
    case
}

#[test]
fn semantic_physical_wal_keeps_new_query_live_and_original_writer_serial() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let mut observed = Vec::new();
    for kind in [Kind::Context, Kind::Document, Kind::ProjectionBuild] {
        for point in [FaultPoint::V4HeadReplaced, FaultPoint::V4RecordWritten] {
            let f = fixture();
            let case = window_case(&f, kind);
            let candidate = case.clone();
            let window = physical::window(&f.db, point, move |db| {
                candidate.execute(db, "physical-semantic")
            });
            observed.push((f, case, kind, window));
        }
    }
    for (_, _, kind, window) in &observed {
        window.assert_live(&format!("semantic/{kind:?}"));
    }
    for (f, case, _, window) in observed {
        let head = window.head;
        window.assert_committed(&f.db);
        assert_eq!(
            case.execute(&f.db, "physical-semantic").unwrap(),
            (head + 1, true)
        );
        let f = super::matrix::reopen(f);
        assert_head(&f.db, head + 2);
        assert_eq!(
            case.execute(&f.db, "physical-semantic").unwrap(),
            (head + 1, true)
        );
    }
}

#[test]
fn semantic_physical_wal_unwind_keeps_engine_observable_and_recovers_exact_prefix() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in [Kind::Context, Kind::Document, Kind::ProjectionBuild] {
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
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    case.execute(&f.db, "panic-physical-semantic")
                }))
                .is_err()
            );
            physical::assert_unwind_observable(&f.db);
            assert!(matches!(
                case.execute(&f.db, "panic-physical-semantic"),
                Err(Error::RecoveryRequired { .. })
            ));
            let f = super::matrix::reopen(f);
            assert_head(&f.db, head + u64::from(appended));
            assert_eq!(
                case.execute(&f.db, "panic-physical-semantic").unwrap(),
                (head + 1, appended)
            );
            assert_head(&f.db, head + 1);
        }
    }
}

#[test]
fn semantic_durable_document_applies_after_its_original_endpoint() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let case = Case::setup(&f, Kind::Document);
    assert_eq!(case.request_deadline_ms(), 5000);
    let head = f.db.commit_seq().unwrap();
    let candidate = case.clone();
    physical::after_original_endpoint(&f.db, move |db| {
        candidate.execute(db, "late-physical-semantic")
    });
    assert_head(&f.db, head + 1);
    assert_eq!(
        case.execute(&f.db, "late-physical-semantic").unwrap(),
        (head + 1, true)
    );
    let f = super::matrix::reopen(f);
    assert_head(&f.db, head + 1);
    assert_eq!(
        case.execute(&f.db, "late-physical-semantic").unwrap(),
        (head + 1, true)
    );
}

fn retry_empty_projection_after_recovery(path: &Path, case: &Case) {
    assert_eq!(case.request_deadline_ms(), 5_000);
    for (before, replayed) in [(2, false), (3, true)] {
        let provider = Arc::new(RotationProvider::default());
        let runtime = DatabaseRuntime::default()
            .with_encryption_key_provider(provider)
            .unwrap();
        let db = EncryptedDatabase::open(config(path), runtime).unwrap();
        assert_head(&db, before);
        let start = std::time::Instant::now();
        let result = case.execute(&db, "retry-semantic");
        eprintln!(
            "empty projection retry before={before} elapsed_us={} result={result:?}",
            start.elapsed().as_micros()
        );
        assert_eq!(result.unwrap(), (3, replayed));
        assert_head(&db, 3);
    }
}

#[test]
fn empty_projection_recovers_exactly_once_after_unpublished_head_sync_fault() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let case = Case::setup(&f, Kind::EmptyBuild);
    assert_head(&f.db, 2);
    let pointer = f._root.path().join("wal/MANIFEST.head");
    let before = std::fs::read(&pointer).unwrap();
    f.db.runtime
        .encrypted_checkpoint_fault_controller_for_test()
        .unwrap()
        .arm(FaultPoint::V4HeadFileSynced, 1, FaultAction::Error)
        .unwrap();
    let error = case.execute(&f.db, "retry-semantic").unwrap_err();
    assert!(
        matches!(&error, Error::RecoveryRequired { code, message }
            if code == "ENCRYPTED_COMMIT_WAL_ROTATION"
                && message.contains("stage=control.head.sync")
                && message.contains("V4HeadFileSynced")),
        "{error:?}"
    );
    assert!(!f.db.metrics().unwrap().ready);
    assert_eq!(std::fs::read(pointer).unwrap(), before);
    drop(f.db);
    retry_empty_projection_after_recovery(f._root.path(), &case);
}

#[test]
#[ignore = "requires the verified working copy of the original empty projection timeout"]
fn retained_empty_projection_timeout_retries_original_request_exactly_once() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let path = Path::new("target/verification/adr-0771/empty-projection-recovery/working-root");
    assert!(path.join("wal/MANIFEST.head").is_file());
    retry_empty_projection_after_recovery(path, &Case::ProjectionBuild(super::cases::build()));
}
