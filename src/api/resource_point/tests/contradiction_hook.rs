use super::claim_transition_hook::{json, knowledge_app, signed_event_rule};
use super::*;
use crate::{
    engine::ObjectPolicyPrincipal,
    model::{
        ContradictionClaimRef, ContradictionEvidenceLink, ContradictionEvidencePolarity,
        ContradictionRelation, ContradictionResolution, ContradictionResolutionKind,
        ContradictionResolver, ContradictionResolverKind, ContradictionStatus, IngestResponse,
        ManagementOperation, ManagementResponse, OpenContradictionRequest,
        ResolveContradictionRequest,
    },
};
use cognivium_common::SharedMemoryBudget;
use cognivium_hook_ir::{Action, Clause, Field, TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

fn ingest_claim(key: &str, value: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/knowledge/external-observations")
        .header("authorization", "Bearer claim-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(
            serde_json::json!({
                "subject": "entity:contradiction-hook",
                "predicate": "state",
                "object": {"type": "string", "value": value},
                "confidence": 0.99,
                "evidence": {
                    "artifact_uri": format!("urn:contradiction-hook:{value}"),
                    "content_hash": format!("sha256:contradiction-hook:{value}"),
                    "locator": "line:1",
                    "trust": 0.99
                }
            })
            .to_string(),
        ))
        .unwrap()
}

async fn create_pair(fixture: &Fixture, suffix: &str) -> [IngestResponse; 2] {
    let first_response = knowledge_app(fixture)
        .oneshot(ingest_claim(
            &format!("contradiction-hook-{suffix}-a"),
            &format!("{suffix}-online"),
        ))
        .await
        .unwrap();
    assert_eq!(first_response.status(), StatusCode::CREATED);
    let first = json(first_response).await;
    let second_response = knowledge_app(fixture)
        .oneshot(ingest_claim(
            &format!("contradiction-hook-{suffix}-b"),
            &format!("{suffix}-offline"),
        ))
        .await
        .unwrap();
    assert_eq!(second_response.status(), StatusCode::CREATED);
    let second = json(second_response).await;
    [first, second]
}

fn open_request(
    fixture: &Fixture,
    pair: &[IngestResponse; 2],
    actor: &str,
) -> OpenContradictionRequest {
    let claims: [(String, u64, String); 2] = std::array::from_fn(|index| {
        let created = &pair[index];
        let claim = fixture
            .db
            .test_current_claim(&created.claim_ids[0])
            .unwrap();
        (claim.id, claim.system_from, claim.evidence_ids[0].clone())
    });
    OpenContradictionRequest {
        claims: [
            ContradictionClaimRef {
                claim_id: claims[1].0.clone(),
                expected_system_from: claims[1].1,
            },
            ContradictionClaimRef {
                claim_id: claims[0].0.clone(),
                expected_system_from: claims[0].1,
            },
        ],
        evidence_links: vec![
            ContradictionEvidenceLink {
                claim_id: claims[0].0.clone(),
                evidence_id: claims[0].2.clone(),
                polarity: ContradictionEvidencePolarity::Support,
            },
            ContradictionEvidenceLink {
                claim_id: claims[0].0.clone(),
                evidence_id: claims[1].2.clone(),
                polarity: ContradictionEvidencePolarity::Refute,
            },
            ContradictionEvidenceLink {
                claim_id: claims[1].0.clone(),
                evidence_id: claims[1].2.clone(),
                polarity: ContradictionEvidencePolarity::Support,
            },
            ContradictionEvidenceLink {
                claim_id: claims[1].0.clone(),
                evidence_id: claims[0].2.clone(),
                polarity: ContradictionEvidencePolarity::Refute,
            },
        ],
        expected_relation_system_from: None,
        actor: actor.into(),
        reason_code: "VALUE_CONFLICT".into(),
        reason: "independent sources disagree".into(),
    }
}

fn resolve_request(
    fixture: &Fixture,
    relation: &ContradictionRelation,
    resolver: &str,
) -> ResolveContradictionRequest {
    let claims = [&relation.left_claim_id, &relation.right_claim_id].map(|claim_id| {
        let claim = fixture.db.test_current_claim(claim_id).unwrap();
        ContradictionClaimRef {
            claim_id: claim.id,
            expected_system_from: claim.system_from,
        }
    });
    ResolveContradictionRequest {
        expected_relation_system_from: relation.system_from,
        claims,
        resolution: ContradictionResolution {
            kind: ContradictionResolutionKind::ContextDependent,
            dominant_claim_id: None,
            resolver: ContradictionResolver {
                kind: ContradictionResolverKind::Reviewer,
                id: resolver.into(),
                version: None,
            },
            reason_code: "CONTEXT_SPLIT".into(),
            reason: "both values apply in separate contexts".into(),
        },
    }
}

fn open_http(key: &str, request: &OpenContradictionRequest) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/knowledge/contradictions")
        .header("authorization", "Bearer claim-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(serde_json::to_vec(request).unwrap()))
        .unwrap()
}

fn resolve_http(
    key: &str,
    relation_id: &str,
    request: &ResolveContradictionRequest,
) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(format!(
            "/v1/knowledge/contradictions/{relation_id}/resolutions"
        ))
        .header("authorization", "Bearer claim-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(serde_json::to_vec(request).unwrap()))
        .unwrap()
}

async fn management(response: Response) -> ManagementResponse {
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(
        status,
        StatusCode::OK,
        "unexpected contradiction response: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn authenticated_contradiction_lifecycle_routes_signed_events_from_durable_status() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[78; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let backup_roots = roots.clone();
    let fixture = fixture_with_config(move |config| config.hook_trust_roots = roots);
    let admin = ObjectPolicyPrincipal::authenticated(
        "tenant-a",
        "admin",
        7,
        [37; 32],
        ObjectPolicyRequestScope {
            agent: None,
            purpose: None,
            workspace: None,
        },
    )
    .unwrap();

    let (open_rule, open_stamp) = signed_event_rule(
        &key,
        1,
        None,
        vec![Clause {
            field: Field::EventType,
            equals: "contradiction.opened".into(),
        }],
        Action::RouteOutbox {
            route: "contradiction-open-index".into(),
        },
    );
    let publication = fixture
        .db
        .publish_hook_rule(&admin, "contradiction-open-event", &open_rule)
        .unwrap();
    let first_pair = create_pair(&fixture, "route").await;
    let first_open_request = open_request(&fixture, &first_pair, "request-open-actor");
    let opened_response = knowledge_app(&fixture)
        .oneshot(open_http("contradiction-open-route", &first_open_request))
        .await
        .unwrap();
    assert_eq!(opened_response.status(), StatusCode::OK);
    let opened = management(opened_response).await;
    let open_record = fixture
        .db
        .test_management_record(opened.commit_seq)
        .unwrap();
    assert_eq!(open_record.format_version, 4);
    assert!(open_record.supported_format_pair());
    assert_eq!(
        open_record.outbox.hook.as_ref().unwrap(),
        &crate::model::OutboxHookRoute {
            stamp: open_stamp,
            route: Some("contradiction-open-index".into()),
        }
    );
    fixture
        .db
        .test_validate_management_event_record(&open_record)
        .unwrap();
    let encoded =
        serde_json::to_vec(&DurableRecord::Management(Box::new(open_record.clone()))).unwrap();
    crate::security_wire::preflight(&encoded).unwrap();
    let memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
    assert!(
        crate::security_wire::decode_with(&encoded, |bytes| memory.reserve(bytes))
            .unwrap()
            .supported_format_pair()
    );

    let mut wrong_route = open_record.clone();
    wrong_route.outbox.hook.as_mut().unwrap().route = Some("forged-route".into());
    let mut wrong_stamp = open_record.clone();
    wrong_stamp.outbox.hook.as_mut().unwrap().stamp.digest[0] ^= 1;
    let mut wrong_event = open_record.clone();
    wrong_event.outbox.event_type = "contradiction.resolved".into();
    let mut wrong_tenant = open_record.clone();
    wrong_tenant.outbox.tenant_id = "tenant-b".into();
    let mut wrong_time = open_record.clone();
    wrong_time.outbox.created_at += 1;
    let mut wrong_sequence = open_record.clone();
    wrong_sequence.outbox.commit_seq += 1;
    let mut wrong_status = open_record.clone();
    if let ManagementOperation::ApplyContradiction { relation, .. } = &mut wrong_status.operation {
        relation.status = ContradictionStatus::Resolved;
    }
    for invalid in [
        wrong_route,
        wrong_stamp,
        wrong_event,
        wrong_tenant,
        wrong_time,
        wrong_sequence,
        wrong_status,
    ] {
        assert!(
            fixture
                .db
                .test_validate_management_event_record(&invalid)
                .is_err()
        );
    }
    let mut missing_hook = open_record.clone();
    missing_hook.outbox.hook = None;
    assert!(!missing_hook.supported_format_pair());
    let encoded = serde_json::to_vec(&DurableRecord::Management(Box::new(missing_hook))).unwrap();
    let memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
    assert!(crate::security_wire::decode_with(&encoded, |bytes| memory.reserve(bytes)).is_err());
    for format in [2, 3] {
        let mut wrong_format = open_record.clone();
        wrong_format.format_version = format;
        assert!(!wrong_format.supported_format_pair());
    }

    let relation = match &open_record.operation {
        ManagementOperation::ApplyContradiction { relation, .. } => relation.as_ref().clone(),
        _ => unreachable!("opened response must persist a contradiction"),
    };
    let (resolve_rule, resolve_stamp) = signed_event_rule(
        &key,
        2,
        Some(open_stamp),
        vec![Clause {
            field: Field::EventType,
            equals: "contradiction.resolved".into(),
        }],
        Action::RouteOutbox {
            route: "contradiction-resolution-index".into(),
        },
    );
    fixture
        .db
        .publish_hook_rule(&admin, "contradiction-resolve-event", &resolve_rule)
        .unwrap();
    let open_replay = management(
        knowledge_app(&fixture)
            .oneshot(open_http("contradiction-open-route", &first_open_request))
            .await
            .unwrap(),
    )
    .await;
    assert!(open_replay.idempotent_replay);
    assert_eq!(open_replay.commit_seq, opened.commit_seq);

    let first_resolve_request = resolve_request(&fixture, &relation, "request-resolver");
    let resolved = management(
        knowledge_app(&fixture)
            .oneshot(resolve_http(
                "contradiction-resolve-route",
                &relation.id,
                &first_resolve_request,
            ))
            .await
            .unwrap(),
    )
    .await;
    let resolve_record = fixture
        .db
        .test_management_record(resolved.commit_seq)
        .unwrap();
    assert_eq!(resolve_record.format_version, 4);
    assert_eq!(
        resolve_record.outbox.hook.as_ref().unwrap(),
        &crate::model::OutboxHookRoute {
            stamp: resolve_stamp,
            route: Some("contradiction-resolution-index".into()),
        }
    );

    let (subject_only, subject_stamp) = signed_event_rule(
        &key,
        3,
        Some(resolve_stamp),
        vec![Clause {
            field: Field::Subject,
            equals: "request-resolver".into(),
        }],
        Action::RouteOutbox {
            route: "untrusted-contradiction-subject".into(),
        },
    );
    fixture
        .db
        .publish_hook_rule(&admin, "contradiction-subject-event", &subject_only)
        .unwrap();
    let resolve_replay = management(
        knowledge_app(&fixture)
            .oneshot(resolve_http(
                "contradiction-resolve-route",
                &relation.id,
                &first_resolve_request,
            ))
            .await
            .unwrap(),
    )
    .await;
    assert!(resolve_replay.idempotent_replay);
    assert_eq!(resolve_replay.commit_seq, resolved.commit_seq);

    let second_pair = create_pair(&fixture, "no-match").await;
    let second_open_request = open_request(&fixture, &second_pair, "request-resolver");
    let second_opened = management(
        knowledge_app(&fixture)
            .oneshot(open_http(
                "contradiction-open-no-match",
                &second_open_request,
            ))
            .await
            .unwrap(),
    )
    .await;
    let second_open_record = fixture
        .db
        .test_management_record(second_opened.commit_seq)
        .unwrap();
    assert_eq!(
        second_open_record.outbox.hook.as_ref().unwrap(),
        &crate::model::OutboxHookRoute {
            stamp: subject_stamp,
            route: None,
        }
    );
    let second_relation = match &second_open_record.operation {
        ManagementOperation::ApplyContradiction { relation, .. } => relation.as_ref().clone(),
        _ => unreachable!("opened response must persist a contradiction"),
    };
    let second_resolve_request = resolve_request(&fixture, &second_relation, "request-resolver");
    let second_resolved = management(
        knowledge_app(&fixture)
            .oneshot(resolve_http(
                "contradiction-resolve-no-match",
                &second_relation.id,
                &second_resolve_request,
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        fixture
            .db
            .test_management_record(second_resolved.commit_seq)
            .unwrap()
            .outbox
            .hook
            .as_ref()
            .unwrap(),
        &crate::model::OutboxHookRoute {
            stamp: subject_stamp,
            route: None,
        }
    );

    let third_pair = create_pair(&fixture, "revoke").await;
    let third_open_request = open_request(&fixture, &third_pair, "request-resolver");
    let (revoke, _) = signed_event_rule(&key, 4, Some(subject_stamp), Vec::new(), Action::Revoke);
    fixture
        .db
        .publish_hook_rule(&admin, "contradiction-event-revoke", &revoke)
        .unwrap();
    let before = fixture.db.metrics().unwrap().commit_seq;
    let rejected = knowledge_app(&fixture)
        .oneshot(open_http("contradiction-open-revoke", &third_open_request))
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::FORBIDDEN);
    assert_eq!(fixture.db.metrics().unwrap().commit_seq, before);
    for created in &third_pair {
        assert_eq!(
            fixture
                .db
                .test_current_claim(&created.claim_ids[0])
                .unwrap()
                .status,
            crate::model::ClaimStatus::Verified
        );
    }

    let events = fixture
        .db
        .outbox_for_consumer(
            "tenant-a",
            "contradiction-event-reader",
            Some(publication.commit_seq),
            64,
        )
        .unwrap();
    for commit in [opened.commit_seq, resolved.commit_seq] {
        assert_eq!(
            events
                .iter()
                .filter(|event| event.commit_seq == commit)
                .count(),
            1
        );
    }

    fixture.db.verify().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("contradiction-event-backup");
    fixture.db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = backup_roots;
    let recovered = Database::open(backup_config).unwrap();
    assert_eq!(
        recovered.verify().unwrap().commit_seq,
        fixture.db.metrics().unwrap().commit_seq
    );
}
