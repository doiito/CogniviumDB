use super::*;
use std::sync::Arc;

fn fixture() -> (
    tempfile::TempDir,
    Arc<Database>,
    FrozenClaimIndex,
    String,
    String,
) {
    let root = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(root.path());
    config.auto_promote_confidence = 0.0;
    config.min_source_trust = 0.0;
    let db = Arc::new(Database::open(config).unwrap());
    let input = |text: &str| ObservationInput {
        subject: format!("urn:source:{}", text.replace(' ', "_")),
        predicate: "value".into(),
        object: TypedValue::String(text.into()),
        valid_from: 0,
        valid_to: None,
        confidence: 1.0,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: "fixture://document".into(),
            content_hash: text.into(),
            locator: "page=1".into(),
            trust: 1.0,
        },
        text: text.into(),
        embedding: vec![],
        context_hash: None,
        attributes: BTreeMap::new(),
    };
    let committed = db
        .ingest("tenant-a", "first", input("original body"))
        .unwrap();
    let foreign = db
        .ingest("tenant-b", "foreign", input("foreign body"))
        .unwrap();
    let built = db
        .build_index_generation(
            "system",
            "native-source",
            &IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25".into(),
                config: serde_json::json!({}),
            },
        )
        .unwrap();
    let reader = db
        .frozen_claim_index("tenant-a", "claim-fulltext", built.version)
        .unwrap();
    (
        root,
        db,
        reader,
        committed.claim_ids[0].clone(),
        foreign.claim_ids[0].clone(),
    )
}

#[test]
fn pinned_claim_points_keep_original_authority_and_release_payload_memory() {
    let (_root, db, reader, id, foreign) = fixture();
    let request = ClaimPointReadRequest {
        ids: vec![id.clone(), foreign, "missing".into(), id.clone()],
        snapshot_seq: None,
        deadline_ms: 1000,
    };
    let before = reader.claim_points(&request, 64 * 1024 * 1024).unwrap();
    let original = before.claims[0].as_ref().unwrap().clone();
    assert_eq!(
        serde_json::to_value(&before.claims[0]).unwrap(),
        serde_json::to_value(&before.claims[3]).unwrap()
    );
    assert!(before.claims[1].is_none());
    assert!(before.claims[2].is_none());
    drop(before);
    db.transition_claim(
        "tenant-a",
        &id,
        "retire",
        &ClaimTransitionRequest {
            expected_system_from: original.system_from,
            new_status: ClaimStatus::Rejected,
            superseded_by: None,
            actor: "fixture".into(),
            reason: "replace".into(),
        },
    )
    .unwrap();
    db.checkpoint().unwrap();
    let baseline = db.metrics().unwrap().query_result_memory.used;
    let pinned = reader.claim_points(&request, 64 * 1024 * 1024).unwrap();
    assert_eq!(pinned.snapshot_seq, reader.snapshot_seq());
    assert!(pinned.tenant_identity_checked);
    assert_eq!(
        serde_json::to_value(pinned.claims[0].as_ref().unwrap()).unwrap(),
        serde_json::to_value(&original).unwrap()
    );
    assert_eq!(
        pinned.claims[0].as_ref().unwrap().status,
        ClaimStatus::Verified
    );
    assert!(db.metrics().unwrap().query_result_memory.used > baseline);
    drop(pinned);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
    assert_eq!(
        db.claim_points_at("tenant-a", &request).unwrap().claims[0]
            .as_ref()
            .unwrap()
            .status,
        ClaimStatus::Rejected
    );
    assert!(
        matches!(reader.claim_points(&request,1),Err(Error::Backpressure{ref code,..}) if code=="CLAIM_POINT_BYTES")
    );
    assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
}

#[test]
fn pinned_claim_points_ignore_engine_lock_and_reject_snapshot_or_caps() {
    let (_root, db, reader, id, _) = fixture();
    let request = ClaimPointReadRequest {
        ids: vec![id],
        snapshot_seq: Some(reader.snapshot_seq()),
        deadline_ms: 10,
    };
    let guard = db.state.write().unwrap();
    assert!(matches!(
        db.claim_points_at("tenant-a", &request),
        Err(Error::DeadlineExceeded)
    ));
    let pinned = reader.claim_points(&request, 64 * 1024 * 1024).unwrap();
    assert_eq!(pinned.resolved_claims, 1);
    drop(pinned);
    drop(guard);
    assert_eq!(
        db.claim_points_at("tenant-a", &request)
            .unwrap()
            .resolved_claims,
        1
    );
    let wrong = ClaimPointReadRequest {
        snapshot_seq: Some(reader.snapshot_seq() + 1),
        ..request.clone()
    };
    assert!(
        matches!(reader.claim_points(&wrong,64*1024*1024),Err(Error::CodedConflict{ref code,..}) if code=="FROZEN_CLAIM_SNAPSHOT")
    );
    for cap in [0, 64 * 1024 * 1024 + 1] {
        assert!(matches!(
            reader.claim_points(&request, cap),
            Err(Error::InvalidInput(_))
        ));
    }
    assert_eq!(
        reader
            .claim_points(
                &ClaimPointReadRequest {
                    ids: vec!["missing".into()],
                    ..request
                },
                1
            )
            .unwrap()
            .resolved_claims,
        0
    );
}
