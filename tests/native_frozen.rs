//! Real immutable artifact/authority sessions. All fixtures live on persistent disk.
use cogniviumdb::model::{
    ClaimStatus, ClaimTransitionRequest, EvidenceInput, IndexActivationRequest, IndexBuildRequest,
    IndexReclaimRequest, ObservationInput, TypedValue,
};
use cogniviumdb::{Database, DatabaseConfig, FrozenClaimQuery, FrozenClaimResponse};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use tempfile::TempDir;

fn database(configure: impl FnOnce(&mut DatabaseConfig)) -> (TempDir, Arc<Database>) {
    let root = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(root.path());
    config.auto_promote_confidence = 0.0;
    config.min_source_trust = 0.0;
    configure(&mut config);
    (root, Arc::new(Database::open(config).unwrap()))
}

fn ingest(db: &Database, tenant: &str, key: &str, text: &str) -> (String, u64) {
    let result = db
        .ingest(
            tenant,
            key,
            ObservationInput {
                subject: format!("source:{key}"),
                predicate: "contains".into(),
                object: TypedValue::String(key.into()),
                valid_from: 0,
                valid_to: None,
                confidence: 1.0,
                evidence: EvidenceInput {
                    artifact_id: None,
                    artifact_uri: format!("fixture://{key}"),
                    content_hash: format!("hash-{key}"),
                    locator: "page=1".into(),
                    trust: 1.0,
                },
                text: text.into(),
                embedding: vec![1.0, 0.0],
                context_hash: None,
                attributes: BTreeMap::new(),
            },
        )
        .unwrap();
    (result.claim_ids[0].clone(), result.commit_seq)
}

fn build(db: &Database, index: &str, tag: &str, activate: Option<Option<u64>>) -> u64 {
    let (provider, config) = if index == "claim-fulltext" {
        ("builtin.bm25", json!({}))
    } else {
        ("builtin.ann", json!({"dimension":2}))
    };
    let built = db
        .build_index_generation(
            "system",
            &format!("build-{index}-{tag}"),
            &IndexBuildRequest {
                index_id: index.into(),
                provider: provider.into(),
                config,
            },
        )
        .unwrap();
    if let Some(expected) = activate {
        db.activate_index_generation(
            "system",
            index,
            &format!("activate-{index}-{tag}"),
            &IndexActivationRequest {
                generation: built.version,
                expected_active_generation: expected,
            },
        )
        .unwrap();
    }
    built.version
}

fn fixture() -> (TempDir, Arc<Database>, String, u64, u64) {
    let (root, db) = database(|_| {});
    let (id, _) = ingest(&db, "tenant-a", "a", "capacity137 old published text");
    ingest(&db, "tenant-b", "foreign", "capacity137 foreign text");
    let text = build(&db, "claim-fulltext", "initial", Some(None));
    let vector = build(&db, "claim-vector", "initial", Some(None));
    (root, db, id, text, vector)
}

fn query(vector: bool) -> FrozenClaimQuery {
    FrozenClaimQuery {
        terms: if vector {
            vec![]
        } else {
            vec!["capacity137".into()]
        },
        vector: if vector { vec![1.0, 0.0] } else { vec![] },
        limit: 20,
        valid_time: 0,
        max_index_work: 1_000_000,
        max_index_io_bytes: 64 * 1024 * 1024,
        deadline_ms: 1000,
    }
}

fn signature(response: &FrozenClaimResponse) -> Vec<(String, u32, String, Vec<f32>)> {
    assert!(response.tenant_identity_checked);
    assert_eq!(response.claims.len(), response.channel.scores.len());
    response
        .channel
        .scores
        .iter()
        .zip(&response.claims)
        .map(|(score, claim)| {
            let claim = claim
                .as_ref()
                .expect("native artifact must resolve to authority");
            assert_eq!(score.id.as_str(), claim.id);
            assert_eq!(claim.status, ClaimStatus::Verified);
            assert!(claim.visible_at(response.snapshot_seq, response.valid_time));
            (
                claim.id.clone(),
                score.score.to_bits(),
                claim.text.clone(),
                claim.embedding.clone(),
            )
        })
        .collect()
}

#[test]
fn frozen_native_scores_and_authority_ignore_later_staging_and_retirement() {
    let (_root, db, id, text, vector) = fixture();
    let lexical = db
        .frozen_claim_index("tenant-a", "claim-fulltext", text)
        .unwrap();
    let visual = db
        .frozen_claim_index("tenant-a", "claim-vector", vector)
        .unwrap();
    let before_text = lexical.search(&query(false)).unwrap();
    let before_vector = visual.search(&query(true)).unwrap();
    let expected_text = signature(&before_text);
    let expected_vector = signature(&before_vector);
    assert_eq!(expected_text.len(), 1);
    assert_eq!(expected_vector.len(), 1);
    assert_eq!(expected_text[0].0, id);
    assert!(
        lexical.snapshot_seq() < visual.snapshot_seq(),
        "separate builds have separate exact source watermarks"
    );
    let old = before_text.claims[0].as_ref().unwrap();
    for number in 0..130 {
        ingest(
            &db,
            "tenant-a",
            &format!("draft-{number}"),
            "capacity137 staged",
        );
    }
    db.transition_claim(
        "tenant-a",
        &id,
        "retire-old",
        &ClaimTransitionRequest {
            expected_system_from: old.system_from,
            new_status: ClaimStatus::Rejected,
            superseded_by: None,
            actor: "frozen-contract".into(),
            reason: "replace old".into(),
        },
    )
    .unwrap();
    assert_eq!(
        signature(&lexical.search(&query(false)).unwrap()),
        expected_text
    );
    assert_eq!(
        signature(&visual.search(&query(true)).unwrap()),
        expected_vector
    );
    assert_eq!(lexical.generation(), text);
    assert_eq!(visual.generation(), vector);
}

#[test]
fn frozen_retired_generation_reopens_without_catching_up_to_head() {
    let (root, db, _id, text, _vector) = fixture();
    let lexical = db
        .frozen_claim_index("tenant-a", "claim-fulltext", text)
        .unwrap();
    let before = lexical.search(&query(false)).unwrap();
    let expected = signature(&before);
    let source = lexical.snapshot_seq();
    drop(before);
    drop(lexical);
    ingest(&db, "tenant-a", "new", "capacity137 newer text");
    build(&db, "claim-fulltext", "replacement", Some(Some(text)));
    drop(db);
    let reopened = Arc::new(Database::open(DatabaseConfig::new(root.path())).unwrap());
    assert!(reopened.metrics().unwrap().commit_seq > source);
    let old = reopened
        .frozen_claim_index("tenant-a", "claim-fulltext", text)
        .unwrap();
    assert_eq!(old.snapshot_seq(), source);
    assert_eq!(signature(&old.search(&query(false)).unwrap()), expected);
}

#[test]
fn frozen_shared_runtime_and_reclaim_pin_release_after_last_reader() {
    let (_root, db, _id, text, _vector) = fixture();
    let baseline = db.metrics().unwrap();
    let first = db
        .frozen_claim_index("tenant-a", "claim-fulltext", text)
        .unwrap();
    let first_memory = db.metrics().unwrap();
    let second = db
        .frozen_claim_index("tenant-a", "claim-fulltext", text)
        .unwrap();
    let shared_memory = db.metrics().unwrap();
    assert_eq!(
        first_memory.index_provider_memory.used, shared_memory.index_provider_memory.used,
        "shared frozen generation must not reopen a second provider runtime"
    );
    assert!(shared_memory.query_result_memory.used > baseline.query_result_memory.used);
    build(&db, "claim-fulltext", "replacement", Some(Some(text)));
    let reclaim = IndexReclaimRequest {
        retain_retired_generations: 0,
        minimum_retired_commits: 0,
        max_reclaims: 256,
        quarantine_grace_seconds: 3600,
    };
    let result = db
        .reclaim_index_generations("system", "claim-fulltext", "reclaim-pinned-1", &reclaim)
        .unwrap();
    assert!(result.leased_generations.contains(&text));
    assert!(!result.reclaimed_generations.contains(&text));
    drop(first);
    let result = db
        .reclaim_index_generations("system", "claim-fulltext", "reclaim-pinned-2", &reclaim)
        .unwrap();
    assert!(result.leased_generations.contains(&text));
    assert_eq!(signature(&second.search(&query(false)).unwrap()).len(), 1);
    drop(second);
    assert_eq!(
        db.metrics().unwrap().query_result_memory.used,
        baseline.query_result_memory.used
    );
    let result = db
        .reclaim_index_generations("system", "claim-fulltext", "reclaim-unpinned", &reclaim)
        .unwrap();
    assert!(result.reclaimed_generations.contains(&text));
    assert!(
        db.frozen_claim_index("tenant-a", "claim-fulltext", text)
            .is_err()
    );
}

#[test]
fn frozen_tenant_and_channel_contracts_are_enforced_without_partial_results() {
    let (_root, db, id, text, vector) = fixture();
    let lexical = db
        .frozen_claim_index("tenant-a", "claim-fulltext", text)
        .unwrap();
    let foreign = db
        .frozen_claim_index("tenant-b", "claim-fulltext", text)
        .unwrap();
    let hidden = db
        .frozen_claim_index("tenant-empty", "claim-fulltext", text)
        .unwrap();
    assert_eq!(signature(&lexical.search(&query(false)).unwrap())[0].0, id);
    assert_ne!(signature(&foreign.search(&query(false)).unwrap())[0].0, id);
    let missing = hidden.search(&query(false)).unwrap();
    assert!(missing.claims.is_empty());
    assert!(missing.channel.scores.is_empty());
    assert!(lexical.search(&query(true)).is_err());
    let vector = db
        .frozen_claim_index("tenant-a", "claim-vector", vector)
        .unwrap();
    assert!(vector.search(&query(false)).is_err());
    for mutate in [
        (|r: &mut FrozenClaimQuery| r.limit = 0) as fn(&mut FrozenClaimQuery),
        |r| r.limit = 1001,
        |r| r.deadline_ms = 0,
        |r| r.deadline_ms = 1001,
        |r| r.max_index_io_bytes = 0,
        |r| r.max_index_io_bytes = 64 * 1024 * 1024 + 1,
        |r| r.max_index_work = 0,
        |r| r.terms = vec![" ".into()],
    ] {
        let mut bad = query(false);
        mutate(&mut bad);
        assert!(lexical.search(&bad).is_err());
    }
    let mut invalid = query(true);
    invalid.vector[0] = f32::NAN;
    assert!(vector.search(&invalid).is_err());
    assert!(
        db.frozen_claim_index("tenant-a", "claim-graph", text)
            .is_err()
    );
    assert!(
        db.frozen_claim_index("tenant-a", "claim-fulltext", 0)
            .is_err()
    );
    assert!(
        db.frozen_claim_index("tenant-a", "claim-fulltext", u64::MAX)
            .is_err()
    );
    assert_eq!(signature(&lexical.search(&query(false)).unwrap()).len(), 1);
}

#[test]
fn frozen_work_and_memory_rejections_release_charges_and_allow_retry() {
    let (_root, db, _id, text, _vector) = fixture();
    let reader = db
        .frozen_claim_index("tenant-a", "claim-fulltext", text)
        .unwrap();
    let before = db.metrics().unwrap().query_result_memory.used;
    let mut limited = query(false);
    limited.max_index_work = 1;
    let error = reader.search(&limited).unwrap_err();
    assert!(error.to_string().contains("BUDGET_EXCEEDED"), "{error}");
    assert_eq!(db.metrics().unwrap().query_result_memory.used, before);
    let output = reader.search(&query(false)).unwrap();
    assert!(db.metrics().unwrap().query_result_memory.used > before);
    drop(output);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, before);
    let (_small, small) = database(|config| config.resources.query_result_memory_hard_bytes = 64);
    ingest(&small, "tenant-a", "a", "capacity137");
    let generation = build(&small, "claim-fulltext", "small", Some(None));
    let error = small
        .frozen_claim_index("tenant-a", "claim-fulltext", generation)
        .unwrap_err();
    assert!(error.to_string().contains("QUERY_RESULT"), "{error}");
    assert_eq!(small.metrics().unwrap().query_result_memory.used, 0);
    let (_bounded, bounded) =
        database(|config| config.resources.query_result_memory_hard_bytes = 64 * 1024);
    ingest(&bounded, "tenant-a", "a", "capacity137");
    let generation = build(&bounded, "claim-fulltext", "bounded", Some(None));
    let reader = bounded
        .frozen_claim_index("tenant-a", "claim-fulltext", generation)
        .unwrap();
    let retained = bounded.metrics().unwrap().query_result_memory.used;
    let error = reader.search(&query(false)).unwrap_err();
    assert!(error.to_string().contains("QUERY_RESULT"), "{error}");
    assert_eq!(
        bounded.metrics().unwrap().query_result_memory.used,
        retained
    );
    let mut retry = query(false);
    retry.limit = 1;
    assert_eq!(signature(&reader.search(&retry).unwrap()).len(), 1);
    assert_eq!(
        bounded.metrics().unwrap().query_result_memory.used,
        retained
    );
}

#[test]
fn frozen_corrupt_artifact_never_uses_mutable_handle_or_rebuild_fallback() {
    let (root, db, _id, text, _vector) = fixture();
    let manifest = root
        .path()
        .join("index-artifacts/generations")
        .join(format!(
            "i-{}-g-{text:020}",
            blake3::hash(b"claim-fulltext").to_hex()
        ))
        .join("MANIFEST.json");
    assert!(manifest.is_file());
    let before = db.metrics().unwrap();
    std::fs::write(&manifest, b"broken immutable artifact fixture").unwrap();
    assert!(
        db.frozen_claim_index("tenant-a", "claim-fulltext", text)
            .is_err()
    );
    let after = db.metrics().unwrap();
    assert_eq!(after.commit_seq, before.commit_seq);
    assert_eq!(
        after.index_artifact_fallbacks_total,
        before.index_artifact_fallbacks_total
    );
    assert_eq!(
        after.query_result_memory.used,
        before.query_result_memory.used
    );
}

#[test]
fn frozen_distinct_generation_cap_releases_capacity_after_drop() {
    let (_root, db) = database(|_| {});
    ingest(&db, "tenant-a", "a", "capacity137");
    let mut readers = Vec::new();
    for number in 0..64 {
        let generation = build(&db, "claim-fulltext", &format!("capacity-{number}"), None);
        readers.push(
            db.frozen_claim_index("tenant-a", "claim-fulltext", generation)
                .unwrap(),
        );
    }
    let extra = build(&db, "claim-fulltext", "overflow", None);
    let error = db
        .frozen_claim_index("tenant-a", "claim-fulltext", extra)
        .unwrap_err();
    assert!(
        error.to_string().contains("FROZEN_INDEX_HANDLES"),
        "{error}"
    );
    drop(readers.pop());
    let retry = db
        .frozen_claim_index("tenant-a", "claim-fulltext", extra)
        .unwrap();
    assert_eq!(signature(&retry.search(&query(false)).unwrap()).len(), 1);
    drop(retry);
    drop(readers);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn frozen_open_and_reclaim_have_one_serialized_outcome() {
    let (_root, db) = database(|_| {});
    ingest(&db, "tenant-a", "a", "capacity137");
    let mut active = None;
    for number in 0..8 {
        let old = build(
            &db,
            "claim-fulltext",
            &format!("race-old-{number}"),
            Some(active),
        );
        let new = build(
            &db,
            "claim-fulltext",
            &format!("race-new-{number}"),
            Some(Some(old)),
        );
        active = Some(new);
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let opened = scope.spawn(|| {
                barrier.wait();
                let result = db.frozen_claim_index("tenant-a", "claim-fulltext", old);
                match result {
                    Ok(reader) => {
                        assert_eq!(signature(&reader.search(&query(false)).unwrap()).len(), 1);
                    }
                    Err(error) => assert!(
                        error.to_string().contains("FROZEN_INDEX_UNAVAILABLE"),
                        "{error}"
                    ),
                }
            });
            barrier.wait();
            db.reclaim_index_generations(
                "system",
                "claim-fulltext",
                &format!("race-reclaim-{number}"),
                &IndexReclaimRequest {
                    retain_retired_generations: 0,
                    minimum_retired_commits: 0,
                    max_reclaims: 256,
                    quarantine_grace_seconds: 3600,
                },
            )
            .unwrap();
            opened.join().unwrap();
        });
    }
}

#[test]
fn multiple_retired_generations_reclaim_in_canonical_order_without_frozen_readers() {
    let (root, db) = database(|_| {});
    ingest(&db, "tenant-a", "a", "capacity137");
    let first = build(&db, "claim-fulltext", "first", Some(None));
    let second = build(&db, "claim-fulltext", "second", Some(Some(first)));
    build(&db, "claim-fulltext", "third", Some(Some(second)));
    let reclaimed = db
        .reclaim_index_generations(
            "system",
            "claim-fulltext",
            "reclaim-both",
            &IndexReclaimRequest {
                retain_retired_generations: 0,
                minimum_retired_commits: 0,
                max_reclaims: 256,
                quarantine_grace_seconds: 3600,
            },
        )
        .unwrap();
    assert_eq!(reclaimed.reclaimed_generations, vec![first, second]);
    let head = reclaimed.transaction.commit_seq;
    drop(db);
    let reopened = Database::open(DatabaseConfig::new(root.path())).unwrap();
    assert_eq!(reopened.metrics().unwrap().commit_seq, head);
    reopened.verify().unwrap();
}

#[test]
fn frozen_session_owns_database_until_last_session_is_released() {
    let (root, db, id, text, _vector) = fixture();
    let reader = db
        .frozen_claim_index("tenant-a", "claim-fulltext", text)
        .unwrap();
    drop(db);
    assert_eq!(signature(&reader.search(&query(false)).unwrap())[0].0, id);
    assert!(matches!(
        Database::open(DatabaseConfig::new(root.path())),
        Err(cogniviumdb::Error::AlreadyOpen(_))
    ));
    drop(reader);
    let reopened = Database::open(DatabaseConfig::new(root.path())).unwrap();
    assert!(reopened.is_ready());
}

#[test]
fn scalar_subject_seek_survives_bm25_activation_and_reopen() {
    let (dir, db) = database(|_| {});
    build(&db, "claim-fulltext", "scalar", Some(None));
    for i in 0..32 {
        ingest(&db, "t", &format!("doc-{i}"), "needle");
    }
    ingest(&db, "other", "doc-1", "needle");
    let verify = |db: &Database| {
        let request = serde_json::from_value(json!({
            "cypher": "MATCH (c:Claim) WHERE c.subject = $key AND c.status = 'verified' RETURN c LIMIT 2",
            "parameters":{"key":"source:doc-1"},
            "max_rows": 2, "max_scan_rows":8, "valid_time":0, "deadline_ms":3000
        })).unwrap();
        let result = db.query("t", &request).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0]["subject"], "source:doc-1");
        assert_eq!(result.plan.scanned_rows, Some(1));
        assert_eq!(
            result.plan.index_watermarks["claim-scalar"],
            result.snapshot_seq
        );
        assert_eq!(
            json!(result.plan.actual_access_operator),
            "exact_index_lookup"
        );
    };
    verify(&db);
    drop(db);
    verify(&Database::open(DatabaseConfig::new(dir.path())).unwrap());
}
