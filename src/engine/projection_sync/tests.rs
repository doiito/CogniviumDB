use super::*;
use crate::engine::retention_control::tests::fixture::{activate, ready};
use crate::engine::retention_projection::delta::projection_scratch_bytes;
use crate::model::{ResourcePayload, ResourceWriteRequest};

pub(in crate::engine) mod boundaries;

#[test]
fn active_retention_pressure_refuses_before_wal_and_authority_publication() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let (root, db) = ready(1, true);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        exercise_pressure_and_retry(db, root.path());
    }));
    if let Err(error) = outcome {
        eprintln!("retained_test_failure_root={:?}", root.keep());
        std::panic::resume_unwind(error);
    }
}

fn exercise_pressure_and_retry(db: std::sync::Arc<Database>, path: &std::path::Path) {
    activate(&db, 1, None);
    let before = db.wal.lock().unwrap().snapshot().head;
    let memory = db.resource_governor.retained_memory();
    let required = projection_scratch_bytes(
        db.config
            .retention_runtime
            .maximum_delta_mutations_per_commit,
    )
    .unwrap();
    let pressure = memory
        .reserve(memory.available_bytes().checked_sub(required - 1).unwrap())
        .unwrap();
    let request = ResourceWriteRequest {
        id: Some("pressure-artifact".into()),
        payload: ResourcePayload::Artifact {
            uri: "urn:pressure-artifact".into(),
            content_digest: "sha256:pressure00000000".into(),
            mime_type: "text/plain".into(),
            license: None,
            retention_class: Some("standard".into()),
            retention_until: Some(6000),
            legal_hold: false,
        },
        attributes: Default::default(),
        expected_version: None,
    };
    let result = db.upsert_resource("tenant-a", "retention-prewal-pressure", &request);
    let wal = db.wal.lock().unwrap().snapshot().head;
    let authority = db.storage.head().unwrap().0;
    let state = db.state.read().unwrap().commit_seq;
    let ready = db.metrics.ready.load(Ordering::Acquire);
    let runtime = db.retention_runtime.snapshot().unwrap();
    drop(pressure);
    eprintln!(
        "RETENTION_PREWAL_COUNTEREXAMPLE before={before} wal={wal} authority={authority} state={state} ready={ready} result={result:?} runtime={runtime:?}"
    );
    assert_eq!(
        (wal, authority, state),
        (before, before, before),
        "memory refusal must precede durability"
    );
    assert!(
        matches!(result, Err(Error::Backpressure { .. })),
        "must return pre-WAL backpressure"
    );
    assert!(
        ready,
        "a refused transaction must not fence the active database"
    );
    let retry = db
        .upsert_resource("tenant-a", "retention-prewal-pressure", &request)
        .unwrap();
    assert_eq!(retry.commit_seq, before + 1);
    assert!(!retry.idempotent_replay);
    let replay = db
        .upsert_resource("tenant-a", "retention-prewal-pressure", &request)
        .unwrap();
    assert_eq!(replay.commit_seq, retry.commit_seq);
    assert!(replay.idempotent_replay);
    assert!(db.metrics.ready.load(Ordering::Acquire));
    assert_eq!(
        db.retention_runtime.snapshot().unwrap().durable_head,
        Some(before + 1)
    );
    drop(db);
    let reopened = crate::engine::retention_control::tests::reopen(path);
    assert_eq!(reopened.storage.head().unwrap().0, before + 1);
    assert_eq!(
        reopened.retention_runtime.snapshot().unwrap().durable_head,
        Some(before + 1)
    );
    assert!(reopened.metrics.ready.load(Ordering::Acquire));
}
