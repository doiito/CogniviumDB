use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use super::*;

mod publication_pressure;
use publication_pressure::PublicationPressure;
pub(super) use publication_pressure::after_publication;

fn input() -> ObservationInput {
    ObservationInput {
        subject: "entity:artifact-memory-a".into(),
        predicate: "knows".into(),
        object: TypedValue::Resource("entity:artifact-memory-b".into()),
        valid_from: 0,
        valid_to: None,
        confidence: 0.95,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: "urn:artifact-memory".into(),
            content_hash: "sha256:artifact-memory".into(),
            locator: "line:1".into(),
            trust: 0.9,
        },
        text: "governed persistent artifact memory".into(),
        embedding: vec![1.0, 0.0],
        context_hash: None,
        attributes: Default::default(),
    }
}

fn build_and_activate_bm25(db: &Database, operation: &str) {
    db.build_index_generation(
        "system",
        &format!("{operation}-build"),
        &IndexBuildRequest {
            index_id: "claim-fulltext".into(),
            provider: "builtin.bm25".into(),
            config: serde_json::json!({}),
        },
    )
    .unwrap();
    db.activate_index_generation(
        "system",
        "claim-fulltext",
        &format!("{operation}-activate"),
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();
}

fn entry_names(path: &Path) -> BTreeSet<String> {
    fs::read_dir(path)
        .unwrap()
        .map(|entry| {
            entry
                .unwrap()
                .file_name()
                .into_string()
                .expect("artifact entry names are UTF-8")
        })
        .collect()
}

#[test]
fn invalid_artifact_child_limit_fails_before_directory_creation() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("must-not-exist");
    let mut config = DatabaseConfig::new(&path);
    config.resources.index_artifact_load_hard_bytes =
        config.resources.retained_memory_hard_bytes + 1;

    assert!(matches!(
        Database::open(config),
        Err(Error::InvalidInput(message))
            if message.contains("index artifact load memory limit")
    ));
    assert!(!path.exists());
}

#[test]
fn artifact_load_charge_is_visible_and_released_after_provider_open() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.resources.index_artifact_load_hard_bytes = 4 * 1024 * 1024;
    let db = Database::open(config).unwrap();
    db.ingest("tenant-a", "artifact-memory-metrics", input())
        .unwrap();
    build_and_activate_bm25(&db, "artifact-memory-metrics");

    let metrics = db.metrics().unwrap();
    assert_eq!(metrics.index_artifact_load_memory.used, 0);
    assert!(metrics.index_artifact_load_memory.peak > 0);
    assert_eq!(metrics.index_artifact_load_memory.limit, 4 * 1024 * 1024);
    assert_eq!(metrics.index_artifact_load_memory_rejections, 0);
    assert_eq!(metrics.index_artifact_manifest_memory_admissions_total, 1);
    assert_eq!(metrics.index_artifact_snapshot_memory_admissions_total, 1);
    assert!(
        metrics.resource_governor.retained_memory.peak >= metrics.index_artifact_load_memory.peak
    );
}

#[test]
fn empty_startup_rejects_one_byte_artifact_pool_without_bypassing_cleanup() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.resources.index_artifact_load_hard_bytes = 1;
    assert!(matches!(
        Database::open(config),
        Err(Error::Backpressure { ref code, .. }) if code == "ARTIFACT_MEMORY"
    ));
    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_eq!(reopened.metrics().unwrap().commit_seq, 0);
    assert!(
        reopened
            .index_generations("system", "claim-fulltext")
            .unwrap()
            .is_empty()
    );
}

#[test]
fn online_memory_rejection_returns_backpressure_without_catalog_commit() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.resources.index_artifact_load_hard_bytes = 4 * 1024 * 1024;
    let db = Database::open(config).unwrap();
    db.ingest("tenant-a", "artifact-memory-rejection", input())
        .unwrap();
    let head_before = db.metrics().unwrap().commit_seq;
    let wal_head_before = db.wal.lock().unwrap().snapshot().head;
    let parent = db.resource_governor.retained_memory().clone();
    let pressure = PublicationPressure::arm(
        db.artifact_store.load_memory_budget().clone(),
        parent.clone(),
    );
    // Arming must not charge before real staging and publication finish.
    assert_eq!(db.artifact_store.load_memory_budget().usage().used, 0);

    let error = db
        .build_index_generation(
            "system",
            "artifact-memory-rejected-build",
            &IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25".into(),
                config: serde_json::json!({}),
            },
        )
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "ARTIFACT_MEMORY"
    ));
    assert_eq!(pressure.triggers(), 1);
    assert!(
        pressure.preexisting_bytes() > 0,
        "cleanup must be prepaid before pressure"
    );
    assert_eq!(db.metrics().unwrap().commit_seq, head_before);
    assert_eq!(db.wal.lock().unwrap().snapshot().head, wal_head_before);
    assert_eq!(
        db.index_generations("system", "claim-fulltext")
            .unwrap()
            .len(),
        0
    );
    let metrics = db.metrics().unwrap();
    assert_eq!(metrics.index_artifact_load_memory.used, pressure.bytes());
    assert_eq!(
        metrics.index_artifact_load_memory.limit - metrics.index_artifact_load_memory.used,
        pressure.preexisting_bytes() + 1
    );
    assert_eq!(metrics.index_artifact_load_memory_rejections, 1);
    assert_eq!(metrics.index_artifact_manifest_memory_admissions_total, 0);
    assert_eq!(metrics.index_artifact_snapshot_memory_admissions_total, 0);
    assert!(!entry_names(&directory.path().join("index-artifacts/quarantine")).is_empty());
    assert!(entry_names(&directory.path().join("index-artifacts/generations")).is_empty());
    let parent_before_release = parent.usage().used;
    let pressure_bytes = pressure.bytes();
    drop(pressure);
    assert_eq!(db.metrics().unwrap().index_artifact_load_memory.used, 0);
    assert_eq!(parent.usage().used, parent_before_release - pressure_bytes);
    drop(db);
    assert_eq!(parent.usage().used, 0);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_eq!(reopened.metrics().unwrap().commit_seq, head_before);
    assert_eq!(
        reopened.wal.lock().unwrap().snapshot().head,
        wal_head_before
    );
    reopened
        .build_index_generation(
            "system",
            "artifact-memory-rejected-build",
            &IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25".into(),
                config: serde_json::json!({}),
            },
        )
        .unwrap();
    assert_eq!(
        reopened
            .index_generations("system", "claim-fulltext")
            .unwrap()[0]
            .descriptor
            .generation,
        Generation(2)
    );
}

#[test]
fn startup_memory_pressure_preserves_active_artifact_and_retry_succeeds() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.ingest("tenant-a", "artifact-memory-restart", input())
        .unwrap();
    build_and_activate_bm25(&db, "artifact-memory-restart");
    drop(db);

    let generations = directory.path().join("index-artifacts/generations");
    let quarantine = directory.path().join("index-artifacts/quarantine");
    let generations_before = entry_names(&generations);
    let quarantine_before = entry_names(&quarantine);
    assert!(!generations_before.is_empty());

    let mut constrained = DatabaseConfig::new(directory.path());
    constrained.resources.index_artifact_load_hard_bytes = 1;
    assert!(matches!(
        Database::open(constrained),
        Err(Error::Backpressure { ref code, .. }) if code == "ARTIFACT_MEMORY"
    ));
    assert_eq!(entry_names(&generations), generations_before);
    assert_eq!(entry_names(&quarantine), quarantine_before);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_eq!(reopened.metrics().unwrap().claim_index_generation, 2);
    assert!(
        reopened
            .index_generations("system", "claim-fulltext")
            .unwrap()
            .iter()
            .any(|record| record.state == LifecycleState::Active)
    );
}
