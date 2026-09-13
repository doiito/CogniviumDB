use std::collections::BTreeMap;
use std::time::Duration;

use cognivium_common::{Deadline, StableError};
use cognivium_retention_paged::build::RetentionExternalTableSource;
use cognivium_retention_paged::format::{RetentionKey, RetentionRecord};

use super::profile::profile_authority_retention_sources;
use super::source::{project_claim, project_resource};
use crate::engine::authority::AuthorityRepository;
use crate::engine::{Database, DatabaseConfig};
use crate::model::{
    Claim, ClaimStatus, ObservationInput, ResourceObject, ResourcePayload, ResourceWriteRequest,
    TypedValue,
};

fn artifact_request(id: &str, deadline: Option<i64>) -> ResourceWriteRequest {
    ResourceWriteRequest {
        id: Some(id.into()),
        payload: ResourcePayload::Artifact {
            uri: format!("urn:{id}"),
            content_digest: format!("sha256:{id}00000000"),
            mime_type: "text/plain".into(),
            license: None,
            retention_class: Some("standard".into()),
            retention_until: deadline,
            legal_hold: false,
        },
        attributes: BTreeMap::new(),
        expected_version: None,
    }
}

fn collect(source: &RetentionExternalTableSource) -> Vec<RetentionRecord> {
    let mut output = Vec::new();
    source
        .records()
        .scan(Deadline::after(Duration::from_secs(5)), &mut |record| {
            output.push(record);
            Ok(true)
        })
        .unwrap();
    output
}

#[test]
fn profiled_sources_are_pinned_to_disk_authority_and_ignore_engine_mirrors() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let artifact = db
        .upsert_resource(
            "tenant",
            "artifact-a",
            &artifact_request("artifact-a", Some(5_000)),
        )
        .unwrap();
    let chunk = db
        .upsert_resource(
            "tenant",
            "chunk-a",
            &ResourceWriteRequest {
                id: Some("chunk-a".into()),
                payload: ResourcePayload::Chunk {
                    artifact_id: artifact.id.clone(),
                    locator: "line:1".into(),
                    text: "durable evidence".into(),
                    content_digest: Some("sha256:chunk00000000".into()),
                },
                attributes: BTreeMap::new(),
                expected_version: None,
            },
        )
        .unwrap();
    let mut input: ObservationInput = crate::engine::tests::input();
    input.evidence.artifact_id = Some(artifact.id.clone());
    input.evidence.artifact_uri = "urn:artifact-a".into();
    input.evidence.content_hash = "sha256:artifact-a00000000".into();
    let ingest = db.ingest("tenant", "bound-evidence", input).unwrap();
    let (evidence_id, claim_id) = {
        let state = db.state.read().unwrap();
        (
            state.knowledge.evidence.values().next().unwrap().id.clone(),
            state.knowledge.claims.values().next().unwrap().id.clone(),
        )
    };

    let profiled = profile_authority_retention_sources(
        &db.storage,
        ingest.commit_seq,
        Deadline::after(Duration::from_secs(5)),
    )
    .unwrap();
    assert_eq!(profiled.source_head, ingest.commit_seq);
    assert_ne!(profiled.source_digest, [0; 32]);
    assert_eq!(profiled.tables.schedule.shape().records, 1);
    assert_eq!(profiled.tables.chunk.shape().records, 1);
    assert_eq!(profiled.tables.evidence.shape().records, 1);
    assert_eq!(profiled.tables.claim.shape().records, 1);

    db.upsert_resource(
        "tenant",
        "artifact-after-capture",
        &artifact_request("artifact-after-capture", Some(6_000)),
    )
    .unwrap();
    {
        let mut state = db.state.write().unwrap();
        state.resource.resources.clear();
        state.resource.resource_versions.clear();
        state.knowledge.evidence.clear();
        state.knowledge.claims.clear();
        state.knowledge.claim_versions.clear();
    }

    let schedule = collect(&profiled.tables.schedule);
    let chunks = collect(&profiled.tables.chunk);
    let evidence = collect(&profiled.tables.evidence);
    let claims = collect(&profiled.tables.claim);
    assert!(matches!(
        &schedule[0],
        RetentionRecord::Schedule {
            key: RetentionKey::Schedule {
                tenant,
                retention_until: 5_000,
                artifact_id,
            },
            value,
        } if tenant == "tenant"
            && artifact_id == &artifact.id
            && value.artifact_version == artifact.version
            && value.artifact_system_from == artifact.commit_seq
    ));
    assert!(matches!(
        &chunks[0],
        RetentionRecord::Chunk {
            key: RetentionKey::Chunk { artifact_id, chunk_id, .. },
            value,
        } if artifact_id == &artifact.id
            && chunk_id == &chunk.id
            && value.chunk_system_from == chunk.commit_seq
    ));
    assert!(matches!(
        &evidence[0],
        RetentionRecord::Evidence {
            key: RetentionKey::Evidence { artifact_id, evidence_id: id, .. },
            value,
        } if artifact_id == &artifact.id
            && id == &evidence_id
            && value.artifact_version == artifact.version
            && value.artifact_system_from == artifact.commit_seq
            && value.evidence_system_from == ingest.commit_seq
    ));
    assert!(matches!(
        &claims[0],
        RetentionRecord::Claim {
            key: RetentionKey::Claim { evidence_id: id, claim_id: claim, .. },
            value,
        } if id == &evidence_id
            && claim == &claim_id
            && value.claim_system_from == ingest.commit_seq
            && value.eligible_for_expiry
    ));
}

#[test]
fn legacy_schedule_and_claim_expansion_follow_the_frozen_projection_rules() {
    let legacy = ResourceObject {
        id: "legacy".into(),
        tenant_id: "tenant".into(),
        payload: ResourcePayload::Artifact {
            uri: "urn:legacy".into(),
            content_digest: "sha256:legacy00000000".into(),
            mime_type: "text/plain".into(),
            license: None,
            retention_class: Some("legacy".into()),
            retention_until: None,
            legal_hold: false,
        },
        attributes: BTreeMap::new(),
        version: 1,
        system_from: 3,
        system_to: None,
        deleted: false,
    };
    assert!(
        project_resource(
            cognivium_retention_paged::format::RetentionTable::Schedule,
            3,
            &legacy,
        )
        .unwrap()
        .is_none()
    );

    let claim = Claim {
        id: "claim".into(),
        tenant_id: "tenant".into(),
        subject: "s".into(),
        predicate: "p".into(),
        object: TypedValue::String("o".into()),
        status: ClaimStatus::Rejected,
        valid_from: 0,
        valid_to: None,
        system_from: 4,
        system_to: None,
        evidence_ids: vec!["e2".into(), "e1".into()],
        confidence: 1.0,
        text: String::new(),
        embedding: Vec::new(),
        observation_id: "observation".into(),
        attributes: BTreeMap::new(),
        superseded_by: None,
    };
    let mut records = Vec::new();
    assert!(
        project_claim(4, &claim, &mut |record| {
            records.push(record);
            Ok(true)
        })
        .unwrap()
    );
    assert_eq!(records.len(), 2);
    assert!(records.iter().all(|record| matches!(
        record,
        RetentionRecord::Claim { value, .. } if !value.eligible_for_expiry
    )));
}

#[test]
fn historical_authority_stream_and_downstream_failure_fail_closed() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let first = db
        .upsert_resource(
            "tenant",
            "artifact",
            &artifact_request("artifact", Some(5_000)),
        )
        .unwrap();
    db.upsert_resource(
        "tenant",
        "artifact-two",
        &artifact_request("artifact-two", Some(6_000)),
    )
    .unwrap();
    let historical = AuthorityRepository::capture_authority(&db.storage, 2, 1).unwrap();
    let error = historical
        .visit_current_resources(Deadline::after(Duration::from_secs(5)), &mut |_| Ok(true))
        .unwrap_err();
    assert!(matches!(error, crate::Error::Conflict(_)));

    let profiled = profile_authority_retention_sources(
        &db.storage,
        2,
        Deadline::after(Duration::from_secs(5)),
    )
    .unwrap();
    let error = profiled
        .tables
        .schedule
        .records()
        .scan(Deadline::after(Duration::from_secs(5)), &mut |_| {
            Err(StableError::new("TEST_RETENTION_SINK", "stop"))
        })
        .unwrap_err();
    assert_eq!(error.code, "TEST_RETENTION_SINK");
    assert_eq!(profiled.source_head, 2);
    assert_eq!(first.commit_seq, 1);
}
