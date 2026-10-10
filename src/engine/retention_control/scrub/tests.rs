use super::*;
use crate::engine::{
    DatabaseAccessMode,
    retention_control::tests::{fixture::*, unrelated},
    test_config,
};
use cognivium_common::{Digest, ResourceBudget};
use cognivium_index_api::{ArtifactKey, ArtifactStore};
use cognivium_retention_control_api::{RetentionFailRequest, RetentionLifecycleState};
use cognivium_types::{Generation, IndexId};

mod admission;

fn scrub(db: &Database, generation: u64) -> Result<RetentionScrubReceipt> {
    db.scrub_retention_generation(
        "system",
        generation,
        &RetentionScrubRequest::default(),
        &manage(),
        Deadline::unbounded(),
    )
}

fn session(db: &Database, generation: u64) -> InspectionSession<'_> {
    InspectionSession::begin(
        db,
        "system",
        generation,
        Default::default(),
        Deadline::unbounded(),
    )
    .unwrap()
}

fn open(
    session: &mut InspectionSession<'_>,
) -> cognivium_retention_runtime::OpenedRetentionProvider {
    let io = session.io.clone();
    run_engine(&io, || session.open()).unwrap()
}

fn key(generation: u64) -> ArtifactKey {
    ArtifactKey {
        index_id: IndexId::parse("retention").unwrap(),
        generation: Generation(generation),
    }
}

fn binding(
    db: &Database,
    generation: u64,
) -> cognivium_retention_catalog::RetentionArtifactBinding {
    db.state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .get(Generation(generation))
        .unwrap()
        .unwrap()
        .artifact
        .unwrap()
}

fn claim(
    db: &Database,
    generation: u64,
) -> cognivium_common::Result<Box<dyn cognivium_index_api::ArtifactReclamationClaim + '_>> {
    db.artifact_store.claim_reclamation(
        &key(generation),
        &binding(db, generation).manifest_digest,
        &mut ResourceBudget::new(1000, 16 * 1024 * 1024, Deadline::unbounded()),
    )
}

#[test]
fn ready_scrub_is_fresh_parent_owned_read_only_and_does_not_install() {
    let (root, db) = ready(1, true);
    let before = namespace_bytes(root.path());
    let head = db.metrics().unwrap().commit_seq;
    let retained = db.resource_governor.retained_memory().usage().used;
    for _ in 0..2 {
        let receipt = scrub(&db, 1).unwrap();
        let response = receipt.view();
        assert_eq!(response.state, RetentionLifecycleState::Ready);
        assert_eq!(response.scope, RetentionScrubScope::BaseArtifact);
        assert!(response.full_artifact && response.checked_pages > 0 && response.checked_bytes > 0);
        assert!(response.device_read_bytes > 0 && response.device_metadata_operations > 0);
        assert!(response.logical_io_bytes > 0 && response.examined_candidates > 0);
        assert_eq!(response.device_write_bytes, 0);
        assert_eq!(response.base_seq, 1);
        assert_eq!(db.retention_read_memory.usage().used, 2048);
        let bytes = serde_json::to_vec(&receipt).unwrap();
        assert!(bytes.len() < 2048);
        assert_eq!(
            serde_json::from_slice::<RetentionScrubResponse>(&bytes).unwrap(),
            *response
        );
        assert_eq!(db.metrics().unwrap().commit_seq, head);
        assert!(db.retention_runtime.active_provider().unwrap().is_none());
        assert_eq!(
            db.resource_governor.retained_memory().usage().used,
            retained + 2048
        );
        drop(receipt);
        assert_eq!(db.retention_read_memory.usage().used, 0);
        assert_eq!(
            db.resource_governor.retained_memory().usage().used,
            retained
        );
    }
    assert_eq!(namespace_bytes(root.path()), before);
}

#[test]
fn active_and_retired_scrub_leave_runtime_and_catalog_unchanged() {
    let (_root, db) = ready(2, true);
    activate(&db, 1, None);
    activate(&db, 2, Some(1));
    let before = db
        .retention_health("system", Deadline::unbounded())
        .unwrap();
    for (generation, expected) in [
        (1, RetentionLifecycleState::Retired),
        (2, RetentionLifecycleState::Active),
    ] {
        assert_eq!(scrub(&db, generation).unwrap().view().state, expected);
    }
    assert_eq!(
        db.retention_health("system", Deadline::unbounded())
            .unwrap(),
        before
    );
    assert_eq!(
        db.retention_runtime
            .active_provider()
            .unwrap()
            .unwrap()
            .descriptor()
            .generation,
        Generation(2)
    );
}

#[test]
fn empty_generation_still_reads_headers_and_is_full_artifact() {
    let (_root, db) = ready(1, false);
    let receipt = scrub(&db, 1).unwrap();
    assert!(receipt.view().full_artifact && receipt.view().checked_bytes > 0);
    assert_eq!(receipt.view().checked_pages, 0);
    assert_eq!(receipt.view().checked_artifacts, 0);
}

#[test]
fn physical_tamper_is_detected_even_after_success_and_health_observation() {
    let (root, db) = ready(1, true);
    drop(scrub(&db, 1).unwrap());
    let path = root
        .path()
        .join("index-artifacts/generations")
        .join(format!(
            "i-{}-g-{:020}",
            Digest::blake3(b"retention").value,
            1
        ))
        .join("schedule.data");
    let original = std::fs::read(&path).unwrap();
    let head = db.metrics().unwrap().commit_seq;
    for offset in [0, original.len() - 1] {
        let mut bytes = original.clone();
        bytes[offset] ^= 1;
        std::fs::write(&path, bytes).unwrap();
        assert!(db.retention_health("system", Deadline::unbounded()).is_ok());
        assert!(scrub(&db, 1).is_err());
        assert_eq!(db.metrics().unwrap().commit_seq, head);
        assert_eq!(db.retention_read_memory.usage().used, 0);
        drop(db.retention_runtime.try_admit_operation().unwrap());
        // Failure must also release the real shared file protection.
        drop(claim(&db, 1).unwrap());
        std::fs::write(&path, &original).unwrap();
        assert!(scrub(&db, 1).unwrap().view().full_artifact);
    }
}

#[test]
fn generation_pin_blocks_exclusive_claim_until_inspected_provider_drops() {
    let (_root, db) = ready(1, true);
    let mut session = session(&db, 1);
    let opened = open(&mut session);
    assert!(matches!(claim(&db, 1), Err(error) if error.code == "ARTIFACT_GENERATION_BUSY"));
    session.revalidate().unwrap();
    drop(opened);
    drop(claim(&db, 1).unwrap());
}

#[test]
fn target_transition_during_inspection_is_not_reported_as_current_success() {
    let (_root, db) = ready(1, true);
    let mut session = session(&db, 1);
    let opened = open(&mut session);
    db.fail_retention_generation(
        "system",
        1,
        "inspection-fail",
        &RetentionFailRequest {
            failure_code: "BUILD_FAILED".into(),
            deadline_ms: 30_000,
        },
        &manage(),
        Deadline::unbounded(),
    )
    .unwrap();
    assert!(
        matches!(session.revalidate(), Err(Error::CodedConflict { ref code, .. }) if code == "RETENTION_SCRUB_LIFECYCLE")
    );
    drop(opened);
}

#[test]
fn unrelated_business_and_other_generation_changes_do_not_require_rehashing_target() {
    let (_root, db) = ready(1, true);
    let mut session = session(&db, 1);
    let _opened = open(&mut session);
    let original = session.revision;
    unrelated(&db);
    register(&db, 2);
    session.revalidate().unwrap();
    assert!(
        db.state
            .read()
            .unwrap()
            .catalog
            .retention_catalog
            .summary()
            .unwrap()
            .revision
            > original
    );
    assert_eq!(session.revision, original);
}

#[test]
fn unwind_releases_inspection_response_memory_permit_and_physical_pin() {
    let (_root, db) = ready(1, true);
    let retained = db.resource_governor.retained_memory().usage().used;
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut session = session(&db, 1);
            let _opened = open(&mut session);
            panic!("inspection owner unwind");
        }))
        .is_err()
    );
    assert_eq!(db.retention_read_memory.usage().used, 0);
    assert_eq!(
        db.resource_governor.retained_memory().usage().used,
        retained
    );
    drop(db.retention_runtime.try_admit_operation().unwrap());
    drop(claim(&db, 1).unwrap());
}

#[test]
fn scrub_can_diagnose_fenced_runtime_but_never_clears_the_fence() {
    let (_root, db) = ready(1, true);
    db.retention_runtime
        .fence(&Error::Conflict("private failure".into()))
        .unwrap();
    let before = db
        .retention_health("system", Deadline::unbounded())
        .unwrap();
    assert!(before.runtime_has_error);
    assert!(scrub(&db, 1).unwrap().view().full_artifact);
    assert_eq!(
        db.retention_health("system", Deadline::unbounded())
            .unwrap(),
        before
    );
}

#[test]
fn replica_scrub_changes_no_file_or_namespace_bytes() {
    let (root, db) = ready(1, true);
    drop(db);
    let before = namespace_bytes(root.path());
    let mut config = test_config::bounded_database_fixture(root.path());
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let replica = Database::open(config).unwrap();
    assert!(scrub(&replica, 1).unwrap().view().full_artifact);
    drop(replica);
    assert_eq!(namespace_bytes(root.path()), before);
}
