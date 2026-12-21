use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use super::*;

fn input() -> ObservationInput {
    ObservationInput {
        subject: "entity:provider-memory-a".into(),
        predicate: "knows".into(),
        object: TypedValue::Resource("entity:provider-memory-b".into()),
        valid_from: 0,
        valid_to: None,
        confidence: 0.95,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: "urn:provider-memory".into(),
            content_hash: "sha256:provider-memory".into(),
            locator: "line:1".into(),
            trust: 0.9,
        },
        text: "governed decoded provider memory with Unicode 索引".into(),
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

fn exact_claim_build_limit(db: &Database) -> usize {
    let state = db.state.read().unwrap();
    let index = db.claim_index.read().unwrap();
    let descriptor = index.descriptor().clone();
    let provider = db.index_registry.provider(&descriptor.provider).unwrap();
    let deltas = state
        .knowledge
        .claims
        .values()
        .filter(|claim| matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested))
        .map(|claim| claim_index_delta(claim, state.commit_seq, DeltaOperation::Upsert).unwrap())
        .collect::<Vec<_>>();
    usize::try_from(
        provider
            .build_memory(&descriptor, b"{}", &deltas)
            .unwrap()
            .with_owner_overhead()
            .unwrap()
            .peak_bytes,
    )
    .unwrap()
}

#[test]
fn invalid_provider_child_limit_fails_before_directory_creation() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("must-not-exist");
    let mut config = DatabaseConfig::new(&path);
    config.resources.index_provider_memory_hard_bytes =
        config.resources.retained_memory_hard_bytes + 1;

    assert!(matches!(
        Database::open(config),
        Err(Error::InvalidInput(message)) if message.contains("index provider memory limit")
    ));
    assert!(!path.exists());
}

#[test]
fn provider_charge_is_visible_and_last_database_owner_releases_it() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.resources.index_provider_memory_hard_bytes = 64 * 1024 * 1024;
    let db = Database::open(config).unwrap();
    db.ingest("tenant-a", "provider-memory-metrics", input())
        .unwrap();

    let metrics = db.metrics().unwrap();
    assert!(metrics.index_provider_memory.used > 0);
    assert!(metrics.index_provider_memory.peak >= metrics.index_provider_memory.used);
    assert_eq!(metrics.index_provider_memory.limit, 64 * 1024 * 1024);
    assert!(metrics.index_provider_build_memory_admissions_total >= 3);
    assert!(metrics.index_provider_apply_memory_admissions_total >= 3);
    assert_eq!(metrics.index_provider_memory_rejections, 0);
    assert_eq!(metrics.index_provider_memory_contract_violations, 0);
    assert!(metrics.resource_governor.retained_memory.used >= metrics.index_provider_memory.used);

    let runtime = db.index_memory.clone();
    drop(db);
    assert_eq!(runtime.snapshot().memory.used, 0);
}

#[test]
fn online_provider_memory_rejection_precedes_publish_and_catalog_commit() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let mut observation = input();
    observation.text = (0..5_000)
        .map(|ordinal| format!("token{ordinal:04} "))
        .collect();
    db.ingest("tenant-a", "provider-memory-rejection", observation)
        .unwrap();
    let startup_peak = db.metrics().unwrap().index_provider_memory.peak;
    drop(db);

    let mut constrained = DatabaseConfig::new(directory.path());
    constrained.resources.index_provider_memory_hard_bytes = startup_peak;
    let db = Database::open(constrained).unwrap();
    let generations = directory.path().join("index-artifacts/generations");
    let quarantine = directory.path().join("index-artifacts/quarantine");
    let generations_before = entry_names(&generations);
    let quarantine_before = entry_names(&quarantine);

    let error = db
        .build_index_generation(
            "system",
            "provider-memory-rejected-build",
            &IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25".into(),
                config: serde_json::json!({}),
            },
        )
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "INDEX_MEMORY"
    ));
    assert!(
        db.index_generations("system", "claim-fulltext")
            .unwrap()
            .is_empty()
    );
    assert_eq!(entry_names(&generations), generations_before);
    assert_eq!(entry_names(&quarantine), quarantine_before);
    assert_eq!(db.metrics().unwrap().index_provider_memory_rejections, 1);
}

#[test]
fn startup_provider_pressure_preserves_active_artifact_and_retry_succeeds() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let mut observation = input();
    observation.text = (0..5_000)
        .map(|ordinal| format!("token{ordinal:04} "))
        .collect();
    db.ingest("tenant-a", "provider-memory-restart", observation)
        .unwrap();
    let exact_build_limit = exact_claim_build_limit(&db);
    build_and_activate_bm25(&db, "provider-memory-restart");
    drop(db);

    let generations = directory.path().join("index-artifacts/generations");
    let quarantine = directory.path().join("index-artifacts/quarantine");
    let generations_before = entry_names(&generations);
    let quarantine_before = entry_names(&quarantine);

    let mut constrained = DatabaseConfig::new(directory.path());
    constrained.resources.index_provider_memory_hard_bytes = exact_build_limit;
    let error = Database::open(constrained).unwrap_err();
    assert!(
        matches!(error, Error::Backpressure { ref code, .. } if code == "INDEX_MEMORY"),
        "unexpected startup error: {error:?}"
    );
    assert_eq!(entry_names(&generations), generations_before);
    assert_eq!(entry_names(&quarantine), quarantine_before);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_eq!(reopened.metrics().unwrap().claim_index_generation, 2);
}

#[test]
fn distinct_chinese_bm25_build_publishes_and_reopens_under_udkp_quotas() {
    let distinct: String = (0..288)
        .map(|i| char::from_u32(0x4e00 + i).unwrap())
        .collect();
    for (total, index) in [(16_usize, 12_usize), (24, 20)] {
        for (text, query) in [("公开样本".repeat(72), "公开"), (distinct.clone(), "一丁")] {
            let root = tempfile::tempdir().unwrap();
            let mut config = DatabaseConfig::new(root.path());
            config.resources.retained_memory_hard_bytes = total << 30;
            config.resources.index_provider_memory_hard_bytes = index << 30;
            let db = Database::open(config.clone()).unwrap();
            let mut observation = input();
            observation.text = format!("record 259\n项目记录\n{text}");
            let claim = db
                .ingest("tenant-a", "body", observation)
                .unwrap()
                .claim_ids[0]
                .clone();
            let build = IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25".into(),
                config: serde_json::json!({}),
            };
            let built = db
                .build_index_generation("system", "build", &build)
                .unwrap();
            db.activate_index_generation(
                "system",
                "claim-fulltext",
                "activate",
                &IndexActivationRequest {
                    generation: 2,
                    expected_active_generation: None,
                },
            )
            .unwrap();
            let request = RetrievalRequest {
                query: query.into(),
                query_vector: vec![1.0, 0.0],
                max_candidates: 10,
                max_evidence: 10,
                valid_time: Some(1),
                mode: RetrievalMode::Strict,
                ..RetrievalRequest::default()
            };
            let result = db.retrieve("tenant-a", &request).unwrap();
            assert!(result.facts.iter().any(|fact| fact.claim.id == claim));
            assert_eq!(result.trace.text_index_generation, 2);
            assert!(db.retrieve("tenant-b", &request).unwrap().facts.is_empty());
            assert_eq!(
                db.metrics()
                    .unwrap()
                    .index_provider_memory_contract_violations,
                0
            );
            drop(db);
            let reopened = Database::open(config).unwrap();
            let replay = reopened
                .build_index_generation("system", "build", &build)
                .unwrap();
            assert_eq!(replay.commit_seq, built.commit_seq);
            assert!(replay.idempotent_replay);
            let result = reopened.retrieve("tenant-a", &request).unwrap();
            assert!(result.facts.iter().any(|fact| fact.claim.id == claim));
            assert_eq!(result.trace.text_index_generation, 2);
            assert_eq!(
                reopened
                    .metrics()
                    .unwrap()
                    .index_provider_memory_contract_violations,
                0
            );
        }
    }
}

#[test]
fn live_hybrid_growth_preserves_exact_claim_seeks_after_bm25_activation() {
    use super::query_tests::{query_request, resource_request};
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    build_and_activate_bm25(&db, "growth");
    let mut q = query_request(
        "MATCH (c:Claim) WHERE c.subject = 'entity:provider-memory-a' AND c.status = 'verified' RETURN c LIMIT 2",
        0,
    );
    q.max_scan_rows = 8;
    for i in 0..257 {
        let mut row = input();
        if i != 0 {
            row.subject = format!("urn:noise:{i}");
        }
        db.ingest("t", &format!("claim-{i}"), row).unwrap();
        db.upsert_resource(
            "t",
            &format!("res-{i}"),
            &resource_request(i, Default::default()),
        )
        .unwrap();
        if matches!(i, 111 | 112 | 224 | 256) {
            let metrics = db.metrics().unwrap();
            assert_eq!(metrics.index_provider_memory_contract_violations, 0);
            let result = db.query("t", &q).unwrap();
            assert_eq!(result.rows.len(), 1);
            assert_eq!(result.plan.scanned_rows, Some(1));
            assert_eq!(
                result.plan.index_watermarks["claim-scalar"],
                metrics.commit_seq
            );
        }
    }
}
