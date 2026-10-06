use std::collections::BTreeMap;
use std::path::Path;

use cognivium_index_api::IndexIntegrityDepth;
use cogniviumdb::config::LearnedSparseConfigDocument;
use cogniviumdb::engine::LearnedSparseRuntimeConfig;
use cogniviumdb::model::{
    ClaimStatus, ClaimTransitionRequest, EvidenceInput, IndexActivationRequest, IndexBuildRequest,
    IndexRollbackRequest, ObservationInput, RetrievalMode, RetrievalRequest, TypedValue,
};
use cogniviumdb::{Database, DatabaseConfig};

use super::assets::Fixture;

fn configured(path: &Path, fixture: &Fixture) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path);
    // Explicit functional-fixture policy, not a measured deployment RSS recommendation.
    config.resources.retained_memory_hard_bytes = 8 * 1024 * 1024 * 1024;
    let example: serde_json::Value =
        serde_json::from_str(include_str!("../../examples/config/learned-sparse.json")).unwrap();
    let mut runtime: LearnedSparseRuntimeConfig =
        serde_json::from_value(example["runtime"].clone()).unwrap();
    runtime.bundle_root = fixture.bundle_root.clone();
    runtime.onnx_runtime.library_path = fixture.native_library.clone();
    runtime.onnx_runtime.library_digest = fixture.native_digest.clone();
    let mut provider: cognivium_index_sparse_paged::PagedSparseConfig =
        serde_json::from_slice(&runtime.provider_config).unwrap();
    provider.model = fixture.manifest.identity.clone();
    runtime.provider_config = serde_json::to_vec(&provider).unwrap();
    let document = LearnedSparseConfigDocument::new(runtime, &config.resources).unwrap();
    // Exercise the production JSON bridge and canonical identity, not only a Rust struct.
    let reopened =
        LearnedSparseConfigDocument::parse(document.canonical_json(), &config.resources).unwrap();
    assert_eq!(document.digest(), reopened.digest());
    config.learned_sparse = Some(reopened.runtime().clone());
    config
}

fn input(subject: &str, text: &str) -> ObservationInput {
    ObservationInput {
        subject: subject.into(),
        predicate: "describes".into(),
        object: TypedValue::String(text.into()),
        valid_from: 0,
        valid_to: None,
        confidence: 0.99,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: format!("urn:real-sparse:{subject}"),
            content_hash: cognivium_common::Digest::blake3(text.as_bytes()).value,
            locator: "row:1".into(),
            trust: 0.99,
        },
        text: text.into(),
        embedding: Vec::new(),
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

fn request() -> RetrievalRequest {
    RetrievalRequest {
        query: "car".into(),
        query_vector: Vec::new(),
        max_hops: 0,
        max_candidates: 20,
        max_evidence: 20,
        valid_time: Some(1),
        snapshot_seq: None,
        mode: RetrievalMode::Strict,
    }
}

fn assert_view(db: &Database, expected: &[&str], absent: &[&str], generation: u64) {
    let result = db.retrieve("tenant-a", &request()).unwrap();
    assert_eq!(result.trace.sparse_index_generation, Some(generation));
    assert_eq!(
        result.trace.sparse_index_watermark,
        Some(result.snapshot_seq)
    );
    assert!(result.trace.sparse_candidates > 0);
    assert!(result.trace.index_degradation_reason.is_none());
    for id in expected {
        let fact = result
            .facts
            .iter()
            .find(|fact| fact.claim.id == *id)
            .unwrap_or_else(|| panic!("missing real-model witness {id}; got {:?}", result.facts));
        assert!(
            fact.channels
                .iter()
                .any(|channel| channel == "learned_sparse")
        );
        assert_eq!(fact.claim.tenant_id, "tenant-a");
    }
    for id in absent {
        assert!(!result.facts.iter().any(|fact| fact.claim.id == *id));
    }
    let verified = db.verify().unwrap();
    let sparse = verified
        .index_scrubs
        .iter()
        .find(|scrub| scrub.index_id.as_str() == "claim-sparse")
        .unwrap();
    assert_eq!(sparse.integrity.depth, IndexIntegrityDepth::FullArtifact);
    let metrics = db.metrics().unwrap();
    let pool = metrics.learned_sparse_inference.unwrap();
    assert!(pool.acquisitions > 0);
    assert_eq!(pool.in_use_sessions, 0);
    assert_eq!(pool.available_sessions, pool.configured_sessions);
}

pub fn verify(fixture: &Fixture) {
    let config = configured(&fixture.directory.path().join("database"), fixture);
    let db = Database::open(config.clone()).unwrap();
    let base = db
        .ingest(
            "tenant-a",
            "base",
            input(
                "vehicle-a",
                "An automobile is a motor vehicle used for road transportation.",
            ),
        )
        .unwrap();
    let base_id = &base.claim_ids[0];
    let foreign = db
        .ingest(
            "tenant-b",
            "foreign",
            input("vehicle-b", "A car is a road vehicle with four wheels."),
        )
        .unwrap();
    let foreign_id = &foreign.claim_ids[0];
    let provider: serde_json::Value =
        serde_json::from_slice(&config.learned_sparse.as_ref().unwrap().provider_config).unwrap();
    let build = db
        .build_index_generation(
            "system",
            "build-one",
            &IndexBuildRequest {
                index_id: "claim-sparse".into(),
                provider: "builtin.sparse.paged".into(),
                config: provider.clone(),
            },
        )
        .unwrap();
    let generation = build.version;
    db.activate_index_generation(
        "system",
        "claim-sparse",
        "activate-one",
        &IndexActivationRequest {
            generation,
            expected_active_generation: None,
        },
    )
    .unwrap();
    assert_view(&db, &[base_id], &[foreign_id], generation);

    let delta = db
        .ingest(
            "tenant-a",
            "delta",
            input(
                "vehicle-c",
                "A motorcar carries passengers along the highway.",
            ),
        )
        .unwrap();
    let delta_id = &delta.claim_ids[0];
    assert_view(&db, &[base_id, delta_id], &[foreign_id], generation);
    let contested = db
        .transition_claim(
            "tenant-a",
            base_id,
            "contest",
            &ClaimTransitionRequest {
                expected_system_from: base.commit_seq,
                new_status: ClaimStatus::Contested,
                superseded_by: None,
                actor: "test-reviewer".into(),
                reason: "real-model typed upsert witness".into(),
            },
        )
        .unwrap();
    assert_view(&db, &[base_id, delta_id], &[foreign_id], generation);
    db.transition_claim(
        "tenant-a",
        base_id,
        "retract",
        &ClaimTransitionRequest {
            expected_system_from: contested.commit_seq,
            new_status: ClaimStatus::Rejected,
            superseded_by: None,
            actor: "test-reviewer".into(),
            reason: "real-model typed delete witness".into(),
        },
    )
    .unwrap();
    assert_view(&db, &[delta_id], &[base_id, foreign_id], generation);

    let replacement = db
        .build_index_generation(
            "system",
            "build-two",
            &IndexBuildRequest {
                index_id: "claim-sparse".into(),
                provider: "builtin.sparse.paged".into(),
                config: provider,
            },
        )
        .unwrap()
        .version;
    assert!(replacement > generation);
    db.activate_index_generation(
        "system",
        "claim-sparse",
        "activate-two",
        &IndexActivationRequest {
            generation: replacement,
            expected_active_generation: Some(generation),
        },
    )
    .unwrap();
    assert_view(&db, &[delta_id], &[base_id, foreign_id], replacement);
    db.rollback_index_generation(
        "system",
        "claim-sparse",
        "rollback",
        &IndexRollbackRequest {
            target_generation: generation,
            expected_active_generation: replacement,
        },
    )
    .unwrap();
    assert_view(&db, &[delta_id], &[base_id, foreign_id], generation);
    let backup = fixture.directory.path().join("backup");
    let manifest = db.backup(&backup).unwrap();
    assert!(
        manifest
            .files
            .keys()
            .any(|name| name.starts_with("index-artifacts/generations/"))
    );
    drop(db);
    let reopened = Database::open(config.clone()).unwrap();
    assert_view(&reopened, &[delta_id], &[base_id, foreign_id], generation);
    drop(reopened);
    let mut missing_runtime = config;
    missing_runtime.learned_sparse = None;
    assert!(
        Database::open(missing_runtime).is_err(),
        "active sparse index cannot silently open without its model"
    );
    let restored_path = fixture.directory.path().join("restored");
    cognivium_backup_local::seed_verified_snapshot(&backup, &restored_path, &Default::default())
        .unwrap();
    let restored = Database::open(configured(&restored_path, fixture)).unwrap();
    assert_view(&restored, &[delta_id], &[base_id, foreign_id], generation);
    eprintln!(
        "real Engine: build/activate, cross-tenant filtering, delta/upsert/delete, replacement/rollback, FullArtifact, reopen/catch-up and backup/restore passed"
    );
}
