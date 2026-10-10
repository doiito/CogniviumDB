use super::super::tests::fixture as physical;
use super::*;
use crate::engine::test_config;
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_retention_control_api::{RetentionDiscardFailedRequest, RetentionFailRequest};
use std::time::Duration;

fn plan(
    db: &Database,
    request: &RetentionReclamationPlanRequest,
) -> Result<RetentionReclamationPlanPage> {
    db.plan_retention_reclamation(
        "system",
        request,
        &physical::manage(),
        Deadline::unbounded(),
    )
}
fn business(db: &Database, key: &str) {
    db.ingest("tenant-a", key, crate::engine::tests::input())
        .unwrap();
}
fn retired(count: u64) -> (tempfile::TempDir, std::sync::Arc<Database>) {
    let (root, db) = physical::ready(count, true);
    for id in 1..=count {
        physical::activate(&db, id, (id > 1).then_some(id - 1));
    }
    (root, db)
}
fn fail(db: &Database, generation: u64) {
    db.fail_retention_generation(
        "system",
        generation,
        &format!("plan-fail-{generation}"),
        &RetentionFailRequest {
            failure_code: "PLAN_TEST".into(),
            deadline_ms: 30_000,
        },
        &physical::manage(),
        Deadline::unbounded(),
    )
    .unwrap();
}
fn pin(
    db: &Database,
    root: &std::path::Path,
    generation: u64,
) -> cognivium_index_api::ArtifactRangeSnapshot {
    let digest = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .get(Generation(generation))
        .unwrap()
        .unwrap()
        .artifact
        .unwrap()
        .manifest_digest;
    LocalArtifactStore::open(root.join("index-artifacts"))
        .unwrap()
        .open_range(
            &ArtifactKey {
                index_id: IndexId::parse("retention").unwrap(),
                generation: Generation(generation),
            },
            &digest,
        )
        .unwrap()
}

#[test]
fn actual_catalog_change_after_head_capture_is_conflict_before_grace_classification() {
    let (_root, db) = physical::ready(2, true);
    physical::activate(&db, 1, None);
    let captured = snapshot::CapturedCatalog::take(&db).unwrap();
    physical::activate(&db, 2, Some(1));
    assert!(
        captured
            .catalog
            .metadata(Generation(1))
            .unwrap()
            .unwrap()
            .retired_at
            .unwrap()
            > captured.head
    );
    let error = captured
        .page(
            RetentionCatalogPageRequest::default(),
            &db.retention_read_memory,
            &mut ResourceBudget::new(10, 1024, Deadline::unbounded()),
        )
        .unwrap_err();
    assert!(matches!(error,Error::CodedConflict{code,..} if code=="RETENTION_CATALOG_CURSOR"));
    assert_eq!(db.retention_read_memory.usage().used, 0);
}

#[test]
fn retired_grace_is_commit_based_and_plan_is_a_readonly_owned_observation() {
    let (root, db) = retired(2);
    let request = RetentionReclamationPlanRequest::default();
    let head = db.metrics().unwrap().commit_seq;
    let before = physical::namespace_bytes(root.path());
    let page = plan(&db, &request).unwrap();
    assert_eq!(page.view().rows[0].disposition, Disposition::GracePending);
    assert_eq!(
        page.view().rows[1].disposition,
        Disposition::IncompatibleLifecycle
    );
    assert_eq!(page.io().completed_read_bytes, 0);
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    assert_eq!(physical::namespace_bytes(root.path()), before);
    assert!(db.retention_read_memory.usage().used > 0);
    drop(page);
    assert_eq!(db.retention_read_memory.usage().used, 0);
    business(&db, "plan-grace-advance");
    let before = physical::namespace_bytes(root.path());
    let page = plan(&db, &request).unwrap();
    assert_eq!(page.view().rows[0].disposition, Disposition::Eligible);
    assert!(page.io().completed_read_bytes > 0);
    assert_eq!(page.io().completed_write_bytes, 0);
    assert!(serde_json::to_vec(&page).unwrap().len() <= request.maximum_output_bytes);
    assert_eq!(physical::namespace_bytes(root.path()), before);
    assert_eq!(
        db.retention_runtime
            .active_provider()
            .unwrap()
            .unwrap()
            .descriptor()
            .generation,
        Generation(2)
    );
    drop(db);
    assert!(page.view().revision > 0);
    drop(page);
}

#[test]
fn failed_bound_unbound_busy_and_later_claim_are_explicit_not_reserved() {
    let (root, db) = physical::ready(1, true);
    fail(&db, 1);
    physical::register(&db, 2);
    fail(&db, 2);
    physical::register(&db, 3);
    let request = RetentionReclamationPlanRequest {
        operation: RetentionTerminalKind::DiscardFailed,
        ..Default::default()
    };
    let held = pin(&db, root.path(), 1);
    let before = physical::namespace_bytes(root.path());
    let page = plan(&db, &request).unwrap();
    assert_eq!(
        page.view()
            .rows
            .iter()
            .map(|row| row.disposition)
            .collect::<Vec<_>>(),
        [
            Disposition::Busy,
            Disposition::Eligible,
            Disposition::IncompatibleLifecycle
        ]
    );
    assert_eq!(physical::namespace_bytes(root.path()), before);
    drop(page);
    drop(held);
    let page = plan(&db, &request).unwrap();
    assert_eq!(page.view().rows[0].disposition, Disposition::Eligible);
    let mutation = RetentionDiscardFailedRequest {
        generations: vec![1, 2],
        expected_catalog_revision: page.view().revision,
        limits: Default::default(),
    };
    let held = pin(&db, root.path(), 1);
    assert!(
        db.discard_failed_retention_generations(
            "system",
            "plan-then-discard",
            &mutation,
            &physical::manage(),
            Deadline::unbounded()
        )
        .is_err()
    );
    drop(held);
    assert_eq!(
        db.discard_failed_retention_generations(
            "system",
            "plan-then-discard",
            &mutation,
            &physical::manage(),
            Deadline::unbounded()
        )
        .unwrap()
        .view()
        .generations,
        [1, 2]
    );
}

#[test]
fn continuation_freezes_head_and_authenticates_policy_scope_and_original_catalog() {
    let (root, db) = retired(3);
    let request = RetentionReclamationPlanRequest {
        limit: 1,
        ..Default::default()
    };
    let page = plan(&db, &request).unwrap();
    let position = page.view().continuation.unwrap();
    let frozen = page.view().observed_head;
    let continued = RetentionReclamationPlanRequest {
        continuation: Some(serde_json::to_string(&position).unwrap()),
        ..request.clone()
    };
    business(&db, "plan-between-pages");
    let next = plan(&db, &continued).unwrap();
    assert_eq!(next.view().observed_head, frozen);
    assert_eq!(next.view().rows[0].generation, 2);
    assert_eq!(next.view().rows[0].disposition, Disposition::GracePending);
    for scenario in 0..4 {
        let mut changed = continued.clone();
        match scenario {
            0 => changed.operation = RetentionTerminalKind::DiscardFailed,
            1 => changed.minimum_retired_commits = 2,
            2 => {
                let mut token = position;
                token.observed_head += 1;
                changed.continuation = Some(serde_json::to_string(&token).unwrap());
            }
            _ => {
                let mut token = position;
                token.cursor.after_generation += 1;
                changed.continuation = Some(serde_json::to_string(&token).unwrap());
            }
        }
        assert!(matches!(
            plan(&db, &changed),
            Err(Error::CodedConflict { .. })
        ));
    }
    let other = RetentionManageScope::new("different", 7, [8; 32]).unwrap();
    assert!(matches!(
        db.plan_retention_reclamation("system", &continued, &other, Deadline::unbounded()),
        Err(Error::CodedConflict { .. })
    ));
    physical::register(&db, 4);
    assert!(matches!(
        plan(&db, &continued),
        Err(Error::CodedConflict { .. })
    ));
    let current = plan(&db, &request).unwrap();
    let request = RetentionReclamationPlanRequest {
        continuation: Some(serde_json::to_string(&current.view().continuation.unwrap()).unwrap()),
        ..request
    };
    drop((page, next, current));
    drop(db);
    let reopened = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    assert!(matches!(
        plan(&reopened, &request),
        Err(Error::CodedConflict { .. })
    ));
}

#[test]
fn empty_and_nonmatching_pages_progress_by_examined_and_respect_both_caps() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let empty = plan(&db, &Default::default()).unwrap();
    assert_eq!(empty.view().observed_head, 0);
    assert!(empty.view().rows.is_empty());
    assert!(empty.view().continuation.is_none());
    drop(empty);
    business(&db, "plan-empty-seed");
    for id in 1..=25 {
        physical::register(&db, id);
        fail(&db, id);
    }
    let mut request = RetentionReclamationPlanRequest {
        limit: 256,
        maximum_examined: 2,
        maximum_output_bytes: 4096,
        ..Default::default()
    };
    let mut ids = Vec::new();
    loop {
        let page = plan(&db, &request).unwrap();
        assert!(page.view().examined <= 2 && page.view().rows.len() <= 2);
        assert!(serde_json::to_vec(&page).unwrap().len() <= 4096);
        assert_eq!(page.io().completed_read_bytes, 0);
        assert_eq!(page.io().metadata_operations, 0);
        for row in page.view().rows {
            assert_eq!(row.disposition, Disposition::IncompatibleLifecycle);
            ids.push(row.generation);
        }
        match page.view().continuation {
            Some(token) => request.continuation = Some(serde_json::to_string(&token).unwrap()),
            None => break,
        }
    }
    assert_eq!(ids, (1..=25).collect::<Vec<_>>());
    request.continuation = None;
    request.maximum_examined = 4096;
    let page = plan(&db, &request).unwrap();
    assert_eq!(page.view().rows.len(), 7);
    assert!(serde_json::to_vec(&page).unwrap().len() <= 4096);
}

#[test]
fn parent_budget_caps_deadline_tenant_and_state_contention_refuse_without_mutation() {
    let (root, db) = retired(2);
    business(&db, "plan-admission-grace");
    let before = physical::namespace_bytes(root.path());
    let head = db.metrics().unwrap().commit_seq;
    for scenario in 0..6 {
        let mut request = RetentionReclamationPlanRequest::default();
        match scenario {
            0 => request.limits.maximum_candidates = 1,
            1 => request.limits.maximum_logical_io_bytes = 1,
            2 => request.limits.maximum_device_io_bytes = 1,
            3 => request.limits.maximum_metadata_operations = 1,
            4 => request.limits.deadline_ms = u64::MAX,
            _ => request.limit = 0,
        }
        assert!(plan(&db, &request).is_err(), "{scenario}");
        assert_eq!(db.retention_read_memory.usage().used, 0);
    }
    let held = db
        .retention_read_memory
        .reserve(db.retention_read_memory.usage().limit)
        .unwrap();
    assert!(plan(&db, &Default::default()).is_err());
    drop(held);
    assert!(matches!(
        db.plan_retention_reclamation(
            "tenant-a",
            &Default::default(),
            &physical::manage(),
            Deadline::unbounded()
        ),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        db.plan_retention_reclamation(
            "system",
            &Default::default(),
            &physical::manage(),
            Deadline::after(Duration::ZERO)
        ),
        Err(Error::DeadlineExceeded)
    ));
    {
        let held = db.state.write().unwrap();
        assert!(plan(&db, &Default::default()).is_err());
        drop(held);
    }
    let commit = db.try_lock_commit().unwrap();
    let permit = db.retention_runtime.try_admit_operation().unwrap();
    drop(plan(&db, &Default::default()).unwrap());
    drop((commit, permit));
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    assert_eq!(physical::namespace_bytes(root.path()), before);
    assert_eq!(db.retention_read_memory.usage().used, 0);
}

#[test]
fn readonly_replica_can_plan_and_corrupt_bound_manifest_never_becomes_eligible() {
    let (root, db) = retired(2);
    business(&db, "plan-readonly-grace");
    drop(db);
    let mut config = test_config::bounded_database_fixture(root.path());
    config.access_mode = crate::DatabaseAccessMode::ReadOnlyReplica;
    let db = Database::open(config).unwrap();
    let before = physical::namespace_bytes(root.path());
    let page = plan(&db, &Default::default()).unwrap();
    assert_eq!(page.view().rows[0].disposition, Disposition::Eligible);
    assert_eq!(page.io().completed_write_bytes, 0);
    assert_eq!(physical::namespace_bytes(root.path()), before);
    drop((page, db));
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let snapshot = pin(&db, root.path(), 1);
    let source = snapshot.files.values().next().unwrap().source.clone();
    drop(snapshot);
    drop(source);
    let digest = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .get(Generation(1))
        .unwrap()
        .unwrap()
        .artifact
        .unwrap()
        .manifest_digest;
    let directory = root
        .path()
        .join("index-artifacts/generations")
        .join(format!(
            "i-{}-g-{:020}",
            Digest::blake3(b"retention").value,
            1
        ));
    let path = directory.join("MANIFEST.json");
    let bytes = std::fs::read(&path).unwrap();
    std::fs::write(&path, b"bad").unwrap();
    assert!(plan(&db, &Default::default()).is_err());
    std::fs::write(&path, bytes).unwrap();
    drop(
        db.artifact_store
            .open_range(
                &ArtifactKey {
                    index_id: IndexId::parse("retention").unwrap(),
                    generation: Generation(1),
                },
                &digest,
            )
            .unwrap(),
    );
    assert_eq!(
        plan(&db, &Default::default()).unwrap().view().rows[0].disposition,
        Disposition::Eligible
    );
}
