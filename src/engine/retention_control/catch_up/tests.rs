use super::super::tests::{fixture::*, reopen, reopen_readonly};
use super::*;
use cognivium_common::ResourceBudget;
use cognivium_index_api::{ArtifactKey, ArtifactStore};
use cognivium_retention_control_api::{RetentionLifecycleState, RetentionSwitchRequest};
use cognivium_types::{CommitSeq, Generation, IndexId, TenantId};
use std::time::Duration;

mod admission;
mod consume;
#[cfg(feature = "fault-injection")]
mod faults;
#[cfg(all(unix, feature = "fault-injection"))]
mod process;

fn request(generation: u64) -> RetentionCatchUpRequest {
    RetentionCatchUpRequest {
        generation,
        limits: Default::default(),
    }
}

fn prepare(db: &Database, generation: u64) -> RetentionCaughtUpGeneration<'_> {
    db.catch_up_retention_generation(
        "system",
        &request(generation),
        &manage(),
        Deadline::unbounded(),
    )
    .unwrap()
}

fn commit(db: &Database, index: u64) {
    db.ingest(
        "tenant-b",
        &format!("catch-up-unrelated-{index}"),
        crate::engine::tests::input(),
    )
    .unwrap();
}

fn claim(
    db: &Database,
    generation: u64,
) -> cognivium_common::Result<Box<dyn cognivium_index_api::ArtifactReclamationClaim + '_>> {
    let record = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .get(Generation(generation))
        .unwrap()
        .unwrap();
    db.artifact_store.claim_reclamation(
        &ArtifactKey {
            index_id: IndexId::parse("retention").unwrap(),
            generation: Generation(generation),
        },
        &record.artifact.unwrap().manifest_digest,
        &mut ResourceBudget::new(
            1000,
            16 * 1024 * 1024,
            Deadline::after(Duration::from_secs(5)),
        ),
    )
}

fn due(provider: &dyn cognivium_retention_api::delta::RetentionMutableProvider) -> Vec<String> {
    provider
        .due_artifacts(
            &TenantId::parse("tenant-a").unwrap(),
            6000,
            None,
            100,
            &mut ResourceBudget::new(1000, 1024 * 1024, Deadline::after(Duration::from_secs(5))),
        )
        .unwrap()
        .iter()
        .map(|row| row.artifact_id.as_str().to_owned())
        .collect()
}

#[test]
fn public_ready_catch_up_owns_actual_pin_budget_and_permit_without_durable_mutation() {
    let (root, db) = ready(1, true);
    let files = namespace_bytes(root.path());
    let before = db.metrics().unwrap().commit_seq;
    let memory = db.resource_governor.retained_memory().usage().used;
    let caught = prepare(&db, 1);
    let response = caught.response().unwrap();
    assert_eq!(response.state, RetentionLifecycleState::Ready);
    assert_eq!(response.base_seq, 1);
    assert_eq!(response.observed_head, before);
    assert!(response.full_artifact && response.checked_bytes > 0 && response.device_read_bytes > 0);
    assert_eq!(response.examined_commits, before - response.base_seq);
    assert_eq!(response.applied_commits, response.examined_commits);
    assert_eq!(response.device_write_bytes, 0);
    assert_eq!(db.metrics().unwrap().commit_seq, before);
    assert!(db.retention_runtime.active_provider().unwrap().is_none());
    assert_eq!(
        due(caught.candidate.provider.as_ref()),
        ["inspection-artifact"]
    );
    assert!(db.retention_read_memory.usage().used >= 4096);
    assert!(db.retention_runtime.try_admit_operation().is_err());
    assert!(matches!(claim(&db, 1), Err(error) if error.code == "ARTIFACT_GENERATION_BUSY"));
    let wire = serde_json::to_vec(&response).unwrap();
    assert!(wire.len() < 4096);
    assert_eq!(
        serde_json::from_slice::<RetentionCatchUpResponse>(&wire).unwrap(),
        response
    );
    drop(caught);
    drop(claim(&db, 1).unwrap());
    drop(db.retention_runtime.try_admit_operation().unwrap());
    assert_eq!(db.retention_read_memory.usage().used, 0);
    assert_eq!(db.resource_governor.retained_memory().usage().used, memory);
    assert_eq!(namespace_bytes(root.path()), files);
}

#[test]
fn same_head_reuses_instance_without_any_work_or_physical_io() {
    let (_root, db) = ready(1, true);
    let caught = prepare(&db, 1);
    let identity = std::sync::Arc::downgrade(&caught.candidate.provider);
    let before = caught.response().unwrap();
    let work = (
        caught.session.work.remaining_candidates(),
        caught.session.work.remaining_io_bytes(),
        caught.session.work.deadline(),
    );
    let caught = caught.advance().unwrap().advance().unwrap();
    assert!(std::sync::Weak::ptr_eq(
        &identity,
        &std::sync::Arc::downgrade(&caught.candidate.provider)
    ));
    assert_eq!(caught.response().unwrap(), before);
    assert_eq!(
        work,
        (
            caught.session.work.remaining_candidates(),
            caught.session.work.remaining_io_bytes(),
            caught.session.work.deadline()
        )
    );
}

#[test]
fn suffix_applies_actual_business_delta_and_only_new_commits_with_cumulative_ledger() {
    use crate::model::{ResourcePayload, ResourceWriteRequest};
    let (_root, db) = ready(1, true);
    let caught = prepare(&db, 1);
    let before = caught.response().unwrap();
    db.upsert_resource(
        "tenant-a",
        "catch-up-later-resource",
        &ResourceWriteRequest {
            id: Some("later-artifact".into()),
            payload: ResourcePayload::Artifact {
                uri: "urn:later-artifact".into(),
                content_digest: "sha256:later00000000".into(),
                mime_type: "text/plain".into(),
                license: None,
                retention_class: Some("standard".into()),
                retention_until: Some(5000),
                legal_hold: false,
            },
            attributes: Default::default(),
            expected_version: None,
        },
    )
    .unwrap();
    let caught = caught.advance().unwrap();
    let after = caught.response().unwrap();
    assert_eq!(after.observed_head, before.observed_head + 1);
    assert_eq!(after.examined_commits, before.examined_commits + 1);
    assert_eq!(after.applied_commits, before.applied_commits + 1);
    assert_eq!(after.applied_mutations, before.applied_mutations + 1);
    assert!(after.examined_candidates > before.examined_candidates);
    assert_eq!(after.checked_bytes, before.checked_bytes);
    assert_eq!(
        due(caught.candidate.provider.as_ref()),
        ["inspection-artifact", "later-artifact"]
    );
    drop(caught);
    assert_eq!(
        due(prepare(&db, 1).candidate.provider.as_ref()),
        ["inspection-artifact", "later-artifact"]
    );
}

#[test]
fn target_lifecycle_change_invalidates_advance_and_releases_owned_resources() {
    let (_root, db) = ready(1, true);
    let caught = prepare(&db, 1);
    db.fail_retention_generation(
        "system",
        1,
        "catch-up-fail",
        &crate::RetentionFailRequest {
            failure_code: "CANCELLED".into(),
            deadline_ms: 30000,
        },
        &manage(),
        Deadline::unbounded(),
    )
    .unwrap();
    assert!(
        matches!(caught.advance(), Err(Error::CodedConflict { code, .. }) if code == "RETENTION_CATCH_UP_LIFECYCLE")
    );
    assert_eq!(db.retention_read_memory.usage().used, 0);
    drop(db.retention_runtime.try_admit_operation().unwrap());
    drop(claim(&db, 1).unwrap());
}

#[test]
fn budget_failure_consumes_handle_without_refreshing_work_and_unwind_releases_it() {
    let (_root, db) = ready(1, true);
    let mut caught = prepare(&db, 1);
    caught
        .session
        .work
        .consume_candidates(caught.session.work.remaining_candidates())
        .unwrap();
    commit(&db, 1);
    assert!(caught.advance().is_err());
    assert_eq!(db.retention_read_memory.usage().used, 0);
    drop(db.retention_runtime.try_admit_operation().unwrap());
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _caught = prepare(&db, 1);
            panic!("catch-up-owner-unwind");
        }))
        .is_err()
    );
    drop(claim(&db, 1).unwrap());
    drop(db.retention_runtime.try_admit_operation().unwrap());
    assert_eq!(db.retention_read_memory.usage().used, 0);
}

#[test]
fn expired_original_deadline_cannot_be_extended_by_advance() {
    let (_root, db) = ready(1, true);
    let mut caught = prepare(&db, 1);
    caught
        .session
        .work
        .tighten_deadline(Deadline::after(Duration::ZERO));
    assert!(matches!(caught.advance(), Err(Error::DeadlineExceeded)));
    drop(claim(&db, 1).unwrap());
    assert_eq!(db.retention_read_memory.usage().used, 0);
}

#[test]
fn cold_open_detects_real_tamper_without_cached_artifact_health() {
    let (root, db) = ready(1, true);
    drop(prepare(&db, 1));
    let path = root
        .path()
        .join("index-artifacts/generations")
        .join(format!(
            "i-{}-g-{:020}",
            cognivium_common::Digest::blake3(b"retention").value,
            1
        ))
        .join("schedule.data");
    let original = std::fs::read(&path).unwrap();
    let mut damaged = original.clone();
    *damaged.last_mut().unwrap() ^= 1;
    std::fs::write(&path, damaged).unwrap();
    assert!(
        db.catch_up_retention_generation("system", &request(1), &manage(), Deadline::unbounded())
            .is_err()
    );
    assert_eq!(db.retention_read_memory.usage().used, 0);
    drop(claim(&db, 1).unwrap());
    std::fs::write(path, original).unwrap();
    assert!(prepare(&db, 1).response().unwrap().full_artifact);
}

#[test]
fn active_and_retired_candidates_preserve_real_lifecycle_and_runtime() {
    let (_root, db) = ready(2, true);
    activate(&db, 1, None);
    activate(&db, 2, Some(1));
    let before = db
        .retention_health("system", Deadline::unbounded())
        .unwrap();
    for (id, state) in [
        (1, RetentionLifecycleState::Retired),
        (2, RetentionLifecycleState::Active),
    ] {
        let caught = prepare(&db, id);
        assert_eq!(caught.response().unwrap().state, state);
        assert_eq!(caught.session.record.state, state);
    }
    assert_eq!(
        db.retention_health("system", Deadline::unbounded())
            .unwrap(),
        before
    );
}
