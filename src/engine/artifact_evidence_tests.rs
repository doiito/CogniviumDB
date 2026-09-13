use super::*;

fn artifact(id: Option<&str>, expected_version: Option<u64>) -> ResourceWriteRequest {
    ResourceWriteRequest {
        id: id.map(str::to_owned),
        payload: ResourcePayload::Artifact {
            uri: "urn:artifact:bound".into(),
            content_digest: "sha256:bound-content".into(),
            mime_type: "text/plain".into(),
            license: None,
            retention_class: Some("standard".into()),
            retention_until: Some(9_999_999),
            legal_hold: false,
        },
        attributes: BTreeMap::new(),
        expected_version,
    }
}

fn bound_input(artifact_id: &str) -> ObservationInput {
    let mut input = tests::input();
    input.evidence.artifact_id = Some(artifact_id.into());
    input.evidence.artifact_uri = "urn:artifact:bound".into();
    input.evidence.content_hash = "sha256:bound-content".into();
    input
}

#[test]
fn artifact_evidence_binds_exact_version_and_survives_update_delete_restart_and_backup() {
    let directory = tempfile::tempdir().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("backup");
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let created = db
        .upsert_resource("tenant", "artifact-create", &artifact(None, None))
        .unwrap();
    let ingested = db
        .ingest("tenant", "bound-ingest", bound_input(&created.id))
        .unwrap();
    assert_eq!(ingested.status, ObservationStatus::Committed);
    let evidence_id = {
        let state = db.state.read().unwrap();
        let evidence = state.knowledge.evidence.values().next().unwrap();
        assert_eq!(
            evidence.artifact_ref,
            Some(ArtifactEvidenceRef {
                artifact_id: created.id.clone(),
                artifact_version: 1,
                artifact_system_from: created.commit_seq,
            })
        );
        evidence.id.clone()
    };
    {
        let state = db.state.read().unwrap();
        let mut observation = state
            .knowledge
            .observations
            .values()
            .next()
            .unwrap()
            .clone();
        let mut evidence = state.knowledge.evidence.get(&evidence_id).unwrap().clone();
        observation.artifact_ref.as_mut().unwrap().artifact_version = 99;
        evidence.artifact_ref = observation.artifact_ref.clone();
        let record = TransactionRecord {
            format_version: 1,
            commit_seq: ingested.commit_seq,
            committed_at: 0,
            observation,
            evidence: Some(evidence),
            claim: state.knowledge.claims.values().next().cloned(),
            audit: state
                .delivery
                .audits
                .iter()
                .find(|item| item.commit_seq == ingested.commit_seq)
                .unwrap()
                .clone(),
            outbox: state
                .delivery
                .outbox
                .iter()
                .find(|item| item.commit_seq == ingested.commit_seq)
                .cloned(),
        };
        assert!(matches!(
            artifact_evidence::validate_record(&state, &record),
            Err(Error::Corruption { .. })
        ));
    }
    let query = db
        .query(
            "tenant",
            &QueryRequest {
                cypher: format!(
                    "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) AS OF SYSTEM TIME 2 WHERE e.artifact_id = '{}' RETURN e.artifact_id, e.artifact_version, e.artifact_system_from LIMIT 1",
                    created.id
                ),
                parameters: BTreeMap::new(),
                valid_time: Some(1),
                max_rows: 1,
                max_scan_rows: 10,
                max_join_build_rows: 10,
                max_path_frontier: 10,
                max_expanded_edges: 10,
                max_sort_rows: 10,
                deadline_ms: 1_000,
                consistency: "strict".into(),
            },
        )
        .unwrap();
    assert_eq!(query.rows.len(), 1);
    assert_eq!(query.rows[0]["e.artifact_id"], created.id);
    assert_eq!(query.rows[0]["e.artifact_version"], 1);
    assert_eq!(query.rows[0]["e.artifact_system_from"], created.commit_seq);

    db.upsert_resource(
        "tenant",
        "artifact-update",
        &artifact(Some(&created.id), Some(1)),
    )
    .unwrap();
    db.delete_resource(
        "tenant",
        &created.id,
        "artifact-delete",
        &DeleteRequest {
            expected_version: 2,
            reason: "lifecycle".into(),
        },
    )
    .unwrap();
    assert!(db.resource("tenant", &created.id, None).is_err());
    assert_eq!(
        db.state
            .read()
            .unwrap()
            .knowledge
            .evidence
            .get(&evidence_id)
            .unwrap()
            .artifact_ref
            .as_ref()
            .unwrap()
            .artifact_version,
        1
    );
    assert_eq!(db.verify().unwrap().commit_seq, 4);
    db.checkpoint().unwrap();
    db.backup(&backup).unwrap();
    drop(db);

    for root in [directory.path(), backup.as_path()] {
        let reopened = Database::open(DatabaseConfig::new(root)).unwrap();
        assert_eq!(reopened.verify().unwrap().commit_seq, 4);
        let state = reopened.state.read().unwrap();
        let reference = state
            .knowledge
            .evidence
            .get(&evidence_id)
            .unwrap()
            .artifact_ref
            .as_ref()
            .unwrap();
        assert_eq!(reference.artifact_id, created.id);
        assert_eq!(reference.artifact_version, 1);
        assert_eq!(reference.artifact_system_from, created.commit_seq);
    }
}

#[test]
fn invalid_artifact_references_are_audited_without_evidence_or_claim() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let missing = db
        .ingest("tenant", "missing", bound_input("missing-artifact"))
        .unwrap();
    assert_eq!(missing.status, ObservationStatus::Rejected);
    assert_eq!(
        missing.violations[0].reason_code,
        "INVALID_ARTIFACT_REFERENCE"
    );

    let created = db
        .upsert_resource("tenant", "artifact", &artifact(None, None))
        .unwrap();
    let cross_tenant = db
        .ingest("other", "cross-tenant", bound_input(&created.id))
        .unwrap();
    assert_eq!(cross_tenant.status, ObservationStatus::Rejected);

    let mut wrong_uri = bound_input(&created.id);
    wrong_uri.evidence.artifact_uri = "urn:artifact:wrong".into();
    assert_eq!(
        db.ingest("tenant", "wrong-uri", wrong_uri).unwrap().status,
        ObservationStatus::Rejected
    );
    let mut wrong_digest = bound_input(&created.id);
    wrong_digest.evidence.content_hash = "sha256:wrong".into();
    assert_eq!(
        db.ingest("tenant", "wrong-digest", wrong_digest)
            .unwrap()
            .status,
        ObservationStatus::Rejected
    );
    db.delete_resource(
        "tenant",
        &created.id,
        "delete-artifact",
        &DeleteRequest {
            expected_version: 1,
            reason: "test deleted reference".into(),
        },
    )
    .unwrap();
    assert_eq!(
        db.ingest("tenant", "deleted", bound_input(&created.id))
            .unwrap()
            .status,
        ObservationStatus::Rejected
    );

    let resource = ResourceWriteRequest {
        id: Some("ordinary-resource".into()),
        payload: ResourcePayload::Resource {
            iri: "urn:ordinary".into(),
            types: Vec::new(),
            scope: "test".into(),
        },
        attributes: BTreeMap::new(),
        expected_version: None,
    };
    db.upsert_resource("tenant", "ordinary", &resource).unwrap();
    let non_artifact = db
        .ingest("tenant", "non-artifact", bound_input("ordinary-resource"))
        .unwrap();
    assert_eq!(non_artifact.status, ObservationStatus::Rejected);

    let state = db.state.read().unwrap();
    assert!(state.knowledge.evidence.is_empty());
    assert!(state.knowledge.claims.is_empty());
    assert_eq!(state.knowledge.observations.len(), 6);
}

#[test]
fn promotion_rejects_an_artifact_version_changed_after_review_without_wal_advance() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let created = db
        .upsert_resource("tenant", "artifact", &artifact(None, None))
        .unwrap();
    let mut input = bound_input(&created.id);
    input.confidence = 0.1;
    let reviewed = db.ingest("tenant", "review", input).unwrap();
    assert_eq!(reviewed.status, ObservationStatus::ReviewRequired);
    db.upsert_resource(
        "tenant",
        "artifact-update",
        &artifact(Some(&created.id), Some(1)),
    )
    .unwrap();
    let head = db.metrics().unwrap().commit_seq;
    let error = db
        .promote(
            "tenant",
            &reviewed.external_observation_id,
            "promote",
            &PromotionRequest {
                expected_commit_seq: reviewed.commit_seq,
                reviewer: "reviewer".into(),
                reason: "approved".into(),
            },
        )
        .unwrap_err();
    assert!(matches!(error, Error::Conflict(_)));
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    assert!(db.state.read().unwrap().knowledge.evidence.is_empty());
}

#[test]
fn legacy_evidence_json_without_artifact_fields_remains_compatible() {
    let input: EvidenceInput = serde_json::from_value(serde_json::json!({
        "artifact_uri": "urn:legacy",
        "content_hash": "sha256:legacy",
        "locator": "line:1",
        "trust": 0.8
    }))
    .unwrap();
    assert_eq!(input.artifact_id, None);
    let evidence: Evidence = serde_json::from_value(serde_json::json!({
        "id": "evidence-legacy",
        "tenant_id": "tenant",
        "artifact_uri": "urn:legacy",
        "content_hash": "sha256:legacy",
        "locator": "line:1",
        "trust": 0.8,
        "commit_seq": 1
    }))
    .unwrap();
    assert_eq!(evidence.artifact_ref, None);
}
