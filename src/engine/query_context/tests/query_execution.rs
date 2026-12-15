mod evidence;
mod evidence_pages;
use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_hook_ir::{
    Action as HookAction, Clause as HookClause, FailurePolicy, Field as HookField,
    Rule as HookRule, RuleStamp, Stage, TrustedKey, TrustedKeys,
};
use ring::{
    digest,
    signature::{Ed25519KeyPair, KeyPair},
};

fn publish_query_prefix_rule(
    fixture: &Fixture,
    key: &Ed25519KeyPair,
    generation: u64,
    previous: Option<RuleStamp>,
    prefix: &str,
) -> RuleStamp {
    publish_query_rule(
        fixture,
        key,
        generation,
        previous,
        HookAction::ConstrainQuery {
            maximum: 10,
            primary_id_prefix: prefix.into(),
        },
    )
}

fn publish_query_rule(
    fixture: &Fixture,
    key: &Ed25519KeyPair,
    generation: u64,
    previous: Option<RuleStamp>,
    action: HookAction,
) -> RuleStamp {
    let rule = HookRule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "query-relation-key".into(),
        generation,
        expected_previous_generation: previous.map(|stamp| stamp.generation),
        expected_previous_digest: previous.map(|stamp| stamp.digest),
        stage: Stage::Query,
        expires_at_unix_ms: u64::try_from(now_millis()).unwrap() + 120_000,
        failure: FailurePolicy::Reject,
        clauses: vec![HookClause {
            field: HookField::Subject,
            equals: "reader".into(),
        }],
        action,
    };
    let document = serde_json::to_string(&rule).unwrap();
    let mut signed = b"cognivium-hook-ir-v1\0".to_vec();
    signed.extend_from_slice(document.as_bytes());
    let mut hash = [0_u8; 32];
    hash.copy_from_slice(digest::digest(&digest::SHA256, &signed).as_ref());
    fixture
        .db
        .publish_hook_rule(
            &manager(),
            &format!("query-relation-{generation}"),
            &crate::model::HookRulePublishRequest {
                change: crate::model::HookRuleChange {
                    document,
                    signature_base64: STANDARD_NO_PAD.encode(key.sign(&signed).as_ref()),
                    key_id: "query-relation-key".into(),
                    stage: Stage::Query,
                },
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    RuleStamp {
        generation,
        digest: hash,
    }
}

#[test]
fn query_audit_format_four_replays_without_resident_audit_or_business_projection() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[110; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-audit-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let reopen_roots = roots.clone();
    let fixture =
        fixture_with_config_and_pre_anchor(move |config| config.hook_trust_roots = roots, |_| {});
    let rule = HookRule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "query-audit-key".into(),
        generation: 1,
        expected_previous_generation: None,
        expected_previous_digest: None,
        stage: Stage::Query,
        expires_at_unix_ms: u64::try_from(now_millis()).unwrap() + 120_000,
        failure: FailurePolicy::Reject,
        clauses: vec![HookClause {
            field: HookField::Subject,
            equals: "reader".into(),
        }],
        action: HookAction::AuditQuery {
            maximum: 10,
            primary_id_prefix: None,
        },
    };
    let document = serde_json::to_string(&rule).unwrap();
    let mut signed = b"cognivium-hook-ir-v1\0".to_vec();
    signed.extend_from_slice(document.as_bytes());
    fixture
        .db
        .publish_hook_rule(
            &manager(),
            "query-audit-rule",
            &crate::model::HookRulePublishRequest {
                change: crate::model::HookRuleChange {
                    document,
                    signature_base64: STANDARD_NO_PAD.encode(key.sign(&signed).as_ref()),
                    key_id: "query-audit-key".into(),
                    stage: Stage::Query,
                },
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    let state = fixture.db.state.read().unwrap();
    let seq = state.commit_seq + 1;
    let stamp = state.hooks.stamp("tenant-a", Stage::Query).unwrap();
    let at = now_millis();
    let page = crate::model::QueryAuditPage {
        execution_id: "0123456789abcdef0123456789abcdef".into(),
        page_ordinal: 0,
        identity_digest: [1; 32],
        rule_stamp: stamp,
        authorization_digest: [2; 32],
        plan_digest: [3; 32],
        snapshot_seq: state.commit_seq,
        request_digest: [4; 32],
        publication: crate::model::QueryAuditPublication::Atomic,
        row_count: 0,
        result_digest: [5; 32],
    };
    let record = crate::model::IntegrationRecord {
        decoded_memory: None,
        format_version: 4,
        commit_seq: seq,
        committed_at: at,
        tenant_id: "tenant-a".into(),
        idempotency_key: format!("query-audit:{}:0", page.execution_id),
        request_digest: None,
        hook_stamp: None,
        operation: crate::model::IntegrationOperation::RecordQueryAudit {
            page: Box::new(page),
        },
        audit: crate::model::AuditEvent {
            id: "query-audit:0123456789abcdef0123456789abcdef:0".into(),
            tenant_id: "tenant-a".into(),
            action: "query_page_prepared".into(),
            subject: "reader".into(),
            object_ids: vec![],
            outcome: "committed".into(),
            timestamp: at,
            commit_seq: seq,
            hook: None,
        },
        outbox: None,
    };
    assert!(record.supported_format_pair());
    let durable = crate::model::DurableRecord::Integration(Box::new(record.clone()));
    let bytes = serde_json::to_vec(&durable).unwrap();
    let memory = cognivium_common::SharedMemoryBudget::new(1024 * 1024);
    let decoded = crate::security_wire::decode_with(&bytes, |size| memory.reserve(size)).unwrap();
    assert!(decoded.supported_format_pair());
    let mut wrong_format = record.clone();
    wrong_format.format_version = 3;
    assert!(!wrong_format.supported_format_pair());
    let wrong_bytes = serde_json::to_vec(&crate::model::DurableRecord::Integration(Box::new(
        wrong_format,
    )))
    .unwrap();
    assert!(crate::security_wire::decode_with(&wrong_bytes, |size| memory.reserve(size)).is_err());
    let mut wrong_tenant = record.clone();
    wrong_tenant.audit.tenant_id = "tenant-b".into();
    assert!(
        super::super::super::query_audit::validate(
            &state,
            &wrong_tenant,
            match &wrong_tenant.operation {
                crate::model::IntegrationOperation::RecordQueryAudit { page } => page,
                _ => unreachable!(),
            }
        )
        .is_err()
    );
    let mut wrong_stamp = record.clone();
    if let crate::model::IntegrationOperation::RecordQueryAudit { page } =
        &mut wrong_stamp.operation
    {
        page.rule_stamp.generation += 1;
    }
    let crate::model::IntegrationOperation::RecordQueryAudit { page } = &wrong_stamp.operation
    else {
        unreachable!()
    };
    assert!(super::super::super::query_audit::validate(&state, &wrong_stamp, page).is_err());
    let authority = crate::engine::authority::AuthorityRepository::capture_authority(
        &fixture.db.storage,
        state.commit_seq,
        state.commit_seq,
    )
    .unwrap();
    let batch =
        crate::engine::persistence::storage_record_batch(&durable, false, authority.as_ref())
            .unwrap();
    assert_eq!(batch.mutations.len(), 3);
    assert_eq!(
        batch
            .mutations
            .iter()
            .filter(|mutation| mutation.type_url == "cognivium.query-audit.locator.v1")
            .count(),
        2
    );
    drop(authority);
    drop(state);
    let _commit = fixture.db.lock_commit().unwrap();
    let prepared = fixture.db.prepare_storage_record(&durable).unwrap();
    fixture.db.append_wal_record(&durable).unwrap();
    fixture.db.publish_prepared_record(prepared, seq).unwrap();
    let mut state = fixture.db.state.write().unwrap();
    let before = (
        state.delivery.audits.len(),
        state.delivery.outbox.len(),
        state.resource.integration_idempotency.len(),
        state.resource.integration_request_digests.len(),
    );
    crate::engine::persistence::apply_integration_record(&mut state, record.clone()).unwrap();
    assert_eq!(state.commit_seq, seq);
    assert_eq!(
        before,
        (
            state.delivery.audits.len(),
            state.delivery.outbox.len(),
            state.resource.integration_idempotency.len(),
            state.resource.integration_request_digests.len(),
        )
    );
    drop(state);
    let authority = crate::engine::authority::AuthorityRepository::capture_authority(
        &fixture.db.storage,
        seq,
        seq,
    )
    .unwrap();
    assert!(
        authority
            .query_audit_duplicate("tenant-a", "0123456789abcdef0123456789abcdef", 0)
            .unwrap()
    );
    assert!(
        !authority
            .query_audit_duplicate("tenant-b", "0123456789abcdef0123456789abcdef", 0)
            .unwrap()
    );
    let mut duplicate = record.clone();
    duplicate.commit_seq += 1;
    duplicate.audit.commit_seq += 1;
    assert!(
        fixture
            .db
            .prepare_storage_record(&crate::model::DurableRecord::Integration(Box::new(
                duplicate
            )))
            .is_err()
    );
    drop(authority);
    let page_request = crate::model::QueryAuditHistoryRequest {
        through_seq: None,
        after_seq: 0,
        max_rows: 1,
        max_materialized_bytes: 64 * 1024,
        deadline_ms: 30_000,
    };
    assert!(matches!(
        fixture.db.query_audit_history("tenant-a", &page_request),
        Err(Error::Backpressure { code, .. }) if code == "QUERY_AUDIT_READ_BUSY"
    ));
    drop(_commit);
    let first = fixture
        .db
        .query_audit_history("tenant-a", &page_request)
        .unwrap();
    assert_eq!(first.through_seq, seq);
    assert_eq!(first.entries.len(), 1);
    assert_eq!(first.entries[0].audit.commit_seq, seq);
    assert_eq!(first.next_after_seq, Some(seq));
    assert!(first._memory.as_ref().unwrap().bytes() > 0);
    let foreign = fixture
        .db
        .query_audit_history("tenant-b", &page_request)
        .unwrap();
    assert!(foreign.entries.is_empty());
    assert!(foreign.next_after_seq.is_none());
    assert!(
        fixture
            .db
            .query_audit_history(
                "tenant-a",
                &crate::model::QueryAuditHistoryRequest {
                    through_seq: Some(seq + 1),
                    ..page_request.clone()
                }
            )
            .is_err()
    );
    assert!(
        fixture
            .db
            .query_audit_history(
                "tenant-a",
                &crate::model::QueryAuditHistoryRequest {
                    max_rows: 0,
                    ..page_request.clone()
                }
            )
            .is_err()
    );
    assert!(matches!(
        fixture.db.query_audit_history(
            "tenant-a",
            &crate::model::QueryAuditHistoryRequest {
                max_materialized_bytes: 512,
                ..page_request.clone()
            }
        ),
        Err(Error::Backpressure { .. })
    ));
    assert!(
        fixture
            .db
            .query_audit_history(
                "tenant-a",
                &crate::model::QueryAuditHistoryRequest {
                    deadline_ms: 0,
                    ..page_request.clone()
                }
            )
            .is_err()
    );

    let mut second = record;
    second.commit_seq = seq + 1;
    second.audit.commit_seq = seq + 1;
    second.idempotency_key = "query-audit:fedcba9876543210fedcba9876543210:0".into();
    second.audit.id = second.idempotency_key.clone();
    if let crate::model::IntegrationOperation::RecordQueryAudit { page } = &mut second.operation {
        page.execution_id = "fedcba9876543210fedcba9876543210".into();
    }
    let durable_second = crate::model::DurableRecord::Integration(Box::new(second.clone()));
    let _commit = fixture.db.lock_commit().unwrap();
    let prepared = fixture.db.prepare_storage_record(&durable_second).unwrap();
    fixture.db.append_wal_record(&durable_second).unwrap();
    fixture
        .db
        .publish_prepared_record(prepared, seq + 1)
        .unwrap();
    crate::engine::persistence::apply_integration_record(
        &mut fixture.db.state.write().unwrap(),
        second,
    )
    .unwrap();
    drop(_commit);
    let frozen = fixture
        .db
        .query_audit_history(
            "tenant-a",
            &crate::model::QueryAuditHistoryRequest {
                through_seq: Some(first.through_seq),
                after_seq: seq,
                ..page_request.clone()
            },
        )
        .unwrap();
    assert!(frozen.entries.is_empty());
    assert!(frozen.next_after_seq.is_none());
    assert!(
        fixture
            .db
            .query_audit_history(
                "tenant-a",
                &crate::model::QueryAuditHistoryRequest {
                    through_seq: Some(seq + 1),
                    after_seq: seq + 2,
                    ..page_request.clone()
                }
            )
            .is_err()
    );
    let current = fixture
        .db
        .query_audit_history(
            "tenant-a",
            &crate::model::QueryAuditHistoryRequest {
                after_seq: seq,
                ..page_request.clone()
            },
        )
        .unwrap();
    assert_eq!(current.through_seq, seq + 1);
    assert_eq!(current.entries.len(), 1);
    assert_eq!(
        current.entries[0].page.execution_id,
        "fedcba9876543210fedcba9876543210"
    );
    let all = fixture
        .db
        .query_audit_history(
            "tenant-a",
            &crate::model::QueryAuditHistoryRequest {
                max_rows: 2,
                ..page_request.clone()
            },
        )
        .unwrap();
    assert_eq!(all.entries.len(), 2);
    assert_eq!(all.next_after_seq, Some(seq + 1));
    let backup = fixture._root.path().join("query-audit-backup");
    fixture.db.backup(&backup).unwrap();
    let mut config = test_config::bounded_database_fixture(&backup);
    config.hook_trust_roots = reopen_roots.clone();
    let reopened = Database::open(config).unwrap();
    let recovered = reopened.state.read().unwrap();
    assert_eq!(recovered.commit_seq, seq + 1);
    assert_eq!(recovered.delivery.audits.len(), before.0);
    let recovered_authority = crate::engine::authority::AuthorityRepository::capture_authority(
        &reopened.storage,
        seq + 1,
        seq + 1,
    )
    .unwrap();
    assert!(
        recovered_authority
            .query_audit_duplicate("tenant-a", "0123456789abcdef0123456789abcdef", 0)
            .unwrap()
    );
    let reopened_page = reopened
        .query_audit_history(
            "tenant-a",
            &crate::model::QueryAuditHistoryRequest {
                max_rows: 2,
                through_seq: Some(seq + 1),
                ..page_request.clone()
            },
        )
        .unwrap();
    assert_eq!(reopened_page.entries.len(), 2);
    assert_eq!(
        reopened_page.entries[0].page.result_digest,
        all.entries[0].page.result_digest
    );
    assert_eq!(
        reopened_page.entries[1].page.execution_id,
        all.entries[1].page.execution_id
    );
    let replica_root = fixture._root.path().join("query-audit-replica");
    fixture.db.backup(&replica_root).unwrap();
    let mut replica_config = test_config::bounded_database_fixture(&replica_root);
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    replica_config.hook_trust_roots = reopen_roots;
    let replica = Database::open(replica_config).unwrap();
    let replica_page = replica
        .query_audit_history(
            "tenant-a",
            &crate::model::QueryAuditHistoryRequest {
                max_rows: 2,
                through_seq: Some(seq + 1),
                ..page_request
            },
        )
        .unwrap();
    assert_eq!(replica_page.entries.len(), 2);
    assert_eq!(
        replica_page.entries[1].page.execution_id,
        all.entries[1].page.execution_id
    );
}

fn request(cypher: impl Into<String>, max_rows: usize) -> QueryRequest {
    QueryRequest {
        cypher: cypher.into(),
        parameters: BTreeMap::new(),
        valid_time: Some(1),
        max_rows,
        max_scan_rows: 1_000,
        max_join_build_rows: 100,
        max_path_frontier: 100,
        max_expanded_edges: 1_000,
        max_sort_rows: 100,
        deadline_ms: 1_000,
        consistency: "strict".into(),
    }
}

fn ids(response: &QueryResponse) -> Vec<String> {
    response
        .rows
        .iter()
        .map(|row| row["id"].as_str().unwrap().to_owned())
        .collect()
}

fn linked_subject_fixture() -> (Fixture, String) {
    linked_relationship_fixture(
        true,
        true,
        "subject",
        serde_json::json!({"type":"string","value":"online"}),
    )
}

fn linked_relationship_fixture(
    label_claim: bool,
    label_target: bool,
    relationship_type: &str,
    object: serde_json::Value,
) -> (Fixture, String) {
    linked_relationship_fixture_configured(
        label_claim,
        label_target,
        relationship_type,
        object,
        |_| {},
    )
}

fn linked_relationship_fixture_configured(
    label_claim: bool,
    label_target: bool,
    relationship_type: &str,
    object: serde_json::Value,
    configure: impl FnOnce(&mut DatabaseConfig),
) -> (Fixture, String) {
    let mut claim_id = String::new();
    let fixture = fixture_with_config_and_pre_anchor(configure, |db| {
        let resource: ResourceWriteRequest = serde_json::from_value(serde_json::json!({
            "id":"linked-entity",
            "payload":{"kind":"entity","canonical_id":"entity:shared","entity_type":"thing","state":"active"}
        }))
        .unwrap();
        let created = db
            .upsert_resource("tenant-a", "linked-entity", &resource)
            .unwrap();
        let other: ResourceWriteRequest = serde_json::from_value(serde_json::json!({
            "id":"other-entity",
            "payload":{"kind":"entity","canonical_id":"entity:other","entity_type":"thing","state":"active"}
        }))
        .unwrap();
        let created_other = db
            .upsert_resource("tenant-a", "other-entity", &other)
            .unwrap();
        let observation: ObservationInput = serde_json::from_value(serde_json::json!({
            "subject":"entity:shared","predicate":"state",
            "object":object,
            "valid_from":0,"valid_to":1000,"confidence":0.99,
            "text":"online","embedding":[1.0,0.0],
            "evidence":{"artifact_uri":"urn:linked","content_hash":"sha256:linked","locator":"line:1","trust":0.99}
        }))
        .unwrap();
        let ingested = db.ingest("tenant-a", "linked-claim", observation).unwrap();
        claim_id = ingested.claim_ids[0].clone();
        for (index, (target, version, commit)) in [
            (
                ObjectLabelTarget {
                    kind: ObjectKind::Entity,
                    id: created.id,
                },
                1,
                created.commit_seq,
            ),
            (
                ObjectLabelTarget {
                    kind: ObjectKind::Claim,
                    id: claim_id.clone(),
                },
                ingested.commit_seq,
                ingested.commit_seq,
            ),
            (
                ObjectLabelTarget {
                    kind: ObjectKind::Entity,
                    id: created_other.id,
                },
                1,
                created_other.commit_seq,
            ),
        ]
        .into_iter()
        .enumerate()
        {
            if (index == 0 && !label_target) || (index == 1 && !label_claim) {
                continue;
            }
            db.update_object_labels(
                &super::object_authorization::label_principal(),
                &format!("linked-label-{index}"),
                &ObjectLabelUpdateRequest {
                    target,
                    expected_object_version: version,
                    expected_object_commit: commit,
                    expected_revision: None,
                    metadata: ObjectLabelMetadata {
                        workspace: Some("space-a".into()),
                        owner: Some("owner-a".into()),
                        classification: Some("private".into()),
                        source: Some("ingest".into()),
                        labels: BTreeMap::new(),
                        denied: false,
                    },
                    deadline_ms: 30_000,
                },
            )
            .unwrap();
        }
        let document = serde_json::json!({
            "format":"cognivium.object-policy.v1","tenant":"tenant-a","generation":2,
            "rules":[
                {"id":"manage","effect":"allow","actions":["security.policy.manage","security.labels.manage","security.labels.read"],"selector":{"subjects":["admin"]},"fields":{"all":true,"names":[]}},
                {"id":"nodes","effect":"allow","actions":["resource.read"],"selector":{"subjects":["reader"],"purposes":["research"],"workspaces":["space-a"],"classifications":["private"],"owners":["owner-a"],"kinds":["claim","entity"]},"fields":{"all":true,"names":[]}},
                {"id":"subject-edge","effect":"allow","actions":["resource.read"],"selector":{"subjects":["reader"],"purposes":["research"],"workspaces":["space-a"],"classifications":["private"],"owners":["owner-a"],"kinds":["relationship"],"relationship_types":[relationship_type],"relationship_directions":["outgoing"]},"fields":{"all":true,"names":[]}}
            ]
        })
        .to_string();
        db.publish_object_policy(
            &manager(),
            "linked-policy",
            &ObjectPolicyPublishRequest {
                document,
                expected_generation: Some(1),
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    });
    (fixture, claim_id)
}

#[test]
fn governed_subject_query_requires_real_derived_edge_and_both_labeled_endpoints() {
    let (fixture, claim_id) = linked_subject_fixture();
    let mut query_context = context(&fixture, grant(), options()).unwrap();
    let result = fixture
        .db
        .query_with_security_context(
            &mut query_context,
            &request(
                "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN c.id, r.id LIMIT 10",
                10,
            ),
        )
        .unwrap();
    assert_eq!(
        result.value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"c.id":claim_id,"r.id":"linked-entity"})]
    );
}

#[test]
fn signed_query_prefix_constrains_relationship_and_count_without_granting_missing_labels() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[109; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-relation-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let (fixture, claim_id) = linked_relationship_fixture_configured(
        true,
        true,
        "subject",
        serde_json::json!({"type":"string","value":"online"}),
        {
            let roots = roots.clone();
            move |config| config.hook_trust_roots = roots
        },
    );
    let relation = request(
        "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN c.id, r.id LIMIT 10",
        10,
    );
    let count = request(
        "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN COUNT(*) LIMIT 1",
        1,
    );
    let query = |request: &QueryRequest| {
        let mut ctx = context(&fixture, grant(), options()).unwrap();
        fixture
            .db
            .query_with_security_context(&mut ctx, request)
            .unwrap()
    };
    let baseline = query(&relation);
    assert_eq!(
        baseline.value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"c.id":claim_id,"r.id":"linked-entity"})]
    );
    assert_eq!(
        query(&count).value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"count":1})]
    );
    let first = publish_query_prefix_rule(&fixture, &key, 1, None, "no-match:");
    assert!(matches!(baseline.value(&fixture.db), Err(Error::Forbidden)));
    let filtered = query(&relation);
    assert!(filtered.value(&fixture.db).unwrap().rows.is_empty());
    assert_eq!(
        query(&count).value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"count":0})]
    );
    let second = publish_query_prefix_rule(&fixture, &key, 2, Some(first), &claim_id);
    assert_eq!(second.generation, 2);
    assert!(matches!(filtered.value(&fixture.db), Err(Error::Forbidden)));
    assert_eq!(
        query(&relation).value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"c.id":claim_id,"r.id":"linked-entity"})]
    );
    assert_eq!(
        query(&count).value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"count":1})]
    );

    let (unlabeled, unlabeled_claim_id) = linked_relationship_fixture_configured(
        false,
        true,
        "subject",
        serde_json::json!({"type":"string","value":"online"}),
        move |config| config.hook_trust_roots = roots,
    );
    publish_query_prefix_rule(&unlabeled, &key, 1, None, &unlabeled_claim_id);
    let mut ctx = context(&unlabeled, grant(), options()).unwrap();
    let result = unlabeled
        .db
        .query_with_security_context(&mut ctx, &relation)
        .unwrap();
    assert!(result.value(&unlabeled.db).unwrap().rows.is_empty());
    let mut ctx = context(&unlabeled, grant(), options()).unwrap();
    let result = unlabeled
        .db
        .query_with_security_context(&mut ctx, &count)
        .unwrap();
    assert_eq!(
        result.value(&unlabeled.db).unwrap().rows,
        vec![serde_json::json!({"count":0})]
    );
}

#[test]
fn signed_query_audit_records_relationship_rows_and_count_at_their_snapshots() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[112; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-relation-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let (fixture, claim_id) = linked_relationship_fixture_configured(
        true,
        true,
        "subject",
        serde_json::json!({"type":"string","value":"online"}),
        move |config| config.hook_trust_roots = roots,
    );
    let stamp = publish_query_rule(
        &fixture,
        &key,
        1,
        None,
        HookAction::AuditQuery {
            maximum: 10,
            primary_id_prefix: Some(claim_id.clone()),
        },
    );
    let original_head = fixture.db.metrics().unwrap().commit_seq;
    let resident_audits = fixture.db.audit("tenant-a", 0, 10_000).unwrap().len();
    let relation = request(
        "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN c.id, r.id LIMIT 10",
        10,
    );
    let count = request(
        "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN COUNT(*) LIMIT 1",
        1,
    );
    let mut relation_context = context(&fixture, grant(), options()).unwrap();
    let relation_result = fixture
        .db
        .query_with_security_context(&mut relation_context, &relation)
        .unwrap();
    let relation_value = relation_result.value(&fixture.db).unwrap();
    assert_eq!(relation_value.snapshot_seq, original_head);
    assert_eq!(
        relation_value.rows,
        vec![serde_json::json!({"c.id":claim_id,"r.id":"linked-entity"})]
    );
    let mut count_context = context(&fixture, grant(), options()).unwrap();
    let count_result = fixture
        .db
        .query_with_security_context(&mut count_context, &count)
        .unwrap();
    let count_value = count_result.value(&fixture.db).unwrap();
    assert_eq!(count_value.snapshot_seq, original_head + 1);
    assert_eq!(count_value.rows, vec![serde_json::json!({"count":1})]);
    let history = fixture
        .db
        .query_audit_history(
            "tenant-a",
            &crate::model::QueryAuditHistoryRequest {
                through_seq: None,
                after_seq: 0,
                max_rows: 10,
                max_materialized_bytes: 64 * 1024,
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    assert_eq!(history.entries.len(), 2);
    assert_eq!(history.entries[0].page.rule_stamp, stamp);
    assert_eq!(history.entries[1].page.rule_stamp, stamp);
    assert_eq!(history.entries[0].page.snapshot_seq, original_head);
    assert_eq!(history.entries[1].page.snapshot_seq, original_head + 1);
    assert_eq!(history.entries[0].page.row_count, 1);
    assert_eq!(history.entries[1].page.row_count, 1);
    assert_ne!(
        history.entries[0].page.result_digest,
        history.entries[1].page.result_digest
    );
    assert_eq!(fixture.db.metrics().unwrap().commit_seq, original_head + 2);
    assert_eq!(
        fixture.db.audit("tenant-a", 0, 10_000).unwrap().len(),
        resident_audits
    );
    fixture.db.verify().unwrap();
}

#[test]
fn governed_derived_relationship_rejects_missing_labels_and_wrong_type() {
    let cypher = "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN COUNT(*) LIMIT 1";
    for (label_claim, label_target, relation_type) in [
        (false, true, "subject"),
        (true, false, "subject"),
        (true, true, "object"),
    ] {
        let (fixture, _) = linked_relationship_fixture(
            label_claim,
            label_target,
            relation_type,
            serde_json::json!({"type":"string","value":"online"}),
        );
        let mut query_context = context(&fixture, grant(), options()).unwrap();
        let result = fixture
            .db
            .query_with_security_context(&mut query_context, &request(cypher, 1))
            .unwrap();
        assert_eq!(
            result.value(&fixture.db).unwrap().rows,
            vec![serde_json::json!({"count":0})]
        );
    }
}

#[test]
fn governed_object_query_requires_object_policy_and_link() {
    let (fixture, claim_id) = linked_relationship_fixture(
        true,
        true,
        "object",
        serde_json::json!({"type":"resource","value":"entity:shared"}),
    );
    let mut query_context = context(&fixture, grant(), options()).unwrap();
    let result = fixture
        .db
        .query_with_security_context(
            &mut query_context,
            &request(
                "MATCH (c:Claim)-[:OBJECT]->(r:Resource) RETURN c.id, r.id LIMIT 10",
                10,
            ),
        )
        .unwrap();
    assert_eq!(
        result.value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"c.id":claim_id,"r.id":"linked-entity"})]
    );
}

#[test]
fn governed_subject_historical_snapshot_uses_current_labels_and_real_versions() {
    let (fixture, claim_id) = linked_subject_fixture();
    let claim_from = fixture.db.state.read().unwrap().knowledge.claims[&claim_id].system_from;
    let mut historical = options();
    historical.snapshot_seq = Some(claim_from);
    let mut query_context = context(&fixture, grant(), historical).unwrap();
    let result = fixture
        .db
        .query_with_security_context(
            &mut query_context,
            &request(
                format!(
                    "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) AS OF SYSTEM TIME {claim_from} RETURN c.id, r.id LIMIT 10"
                ),
                10,
            ),
        )
        .unwrap();
    assert_eq!(
        result.value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"c.id":claim_id,"r.id":"linked-entity"})]
    );
    let before_claim = claim_from - 1;
    let mut historical = options();
    historical.snapshot_seq = Some(before_claim);
    let mut query_context = context(&fixture, grant(), historical).unwrap();
    let absent = fixture
        .db
        .query_with_security_context(
            &mut query_context,
            &request(
                format!(
                    "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) AS OF SYSTEM TIME {before_claim} RETURN COUNT(*) LIMIT 1"
                ),
                1,
            ),
        )
        .unwrap();
    assert_eq!(
        absent.value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"count":0})]
    );
}

fn evidence_fixture(
    label_claim: bool,
    label_evidence: bool,
    relationship_type: &str,
) -> (Fixture, (String, String)) {
    evidence_fixture_custom(label_claim, label_evidence, relationship_type, false)
}

fn evidence_fixture_custom(
    label_claim: bool,
    label_evidence: bool,
    relationship_type: &str,
    deny_locator: bool,
) -> (Fixture, (String, String)) {
    let (fixture, mut pairs) = evidence_fixture_sized(
        label_claim,
        label_evidence,
        relationship_type,
        deny_locator,
        "line:1",
        1,
    );
    (fixture, pairs.pop().unwrap())
}

fn evidence_fixture_sized(
    label_claim: bool,
    label_evidence: bool,
    relationship_type: &str,
    deny_locator: bool,
    locator: &str,
    count: usize,
) -> (Fixture, Vec<(String, String)>) {
    let mut pairs = Vec::new();
    let fixture = fixture_with_pre_anchor(|db| {
        for ordinal in 0..count {
            let mut ids = (String::new(), String::new());
            let observation: ObservationInput = serde_json::from_value(serde_json::json!({
            "subject":"entity:evidence","predicate":"state",
            "object":{"type":"string","value":"known"},
            "valid_from":0,"valid_to":1000,"confidence":0.99,
            "text":"known","embedding":[1.0,0.0],
            "evidence":{"artifact_uri":"urn:evidence","content_hash":"sha256:evidence","locator":locator,"trust":0.99}
        }))
        .unwrap();
            let key = if ordinal == 0 {
                "evidence-claim".to_owned()
            } else {
                format!("evidence-extra-{ordinal}")
            };
            let ingested = db.ingest("tenant-a", &key, observation).unwrap();
            ids.0 = ingested.claim_ids[0].clone();
            ids.1 = db.state.read().unwrap().knowledge.claims[&ids.0].evidence_ids[0].clone();
            for (index, target) in [
                ObjectLabelTarget {
                    kind: ObjectKind::Claim,
                    id: ids.0.clone(),
                },
                ObjectLabelTarget {
                    kind: ObjectKind::Evidence,
                    id: ids.1.clone(),
                },
            ]
            .into_iter()
            .enumerate()
            {
                if (index == 0 && !label_claim) || (index == 1 && !label_evidence) {
                    continue;
                }
                db.update_object_labels(
                    &super::object_authorization::label_principal(),
                    &format!("evidence-label-{}", ordinal * 2 + index),
                    &ObjectLabelUpdateRequest {
                        expected_object_version: if target.kind == ObjectKind::Evidence {
                            1
                        } else {
                            ingested.commit_seq
                        },
                        target,
                        expected_object_commit: ingested.commit_seq,
                        expected_revision: None,
                        metadata: ObjectLabelMetadata {
                            workspace: Some("space-a".into()),
                            owner: Some("owner-a".into()),
                            classification: Some("private".into()),
                            source: Some("ingest".into()),
                            labels: BTreeMap::new(),
                            denied: false,
                        },
                        deadline_ms: 30_000,
                    },
                )
                .unwrap();
            }
            pairs.push(ids);
        }
        let mut rules = vec![
            serde_json::json!({"id":"manage","effect":"allow","actions":["security.policy.manage","security.labels.manage","security.labels.read"],"selector":{"subjects":["admin"]},"fields":{"all":true,"names":[]}}),
            serde_json::json!({"id":"nodes","effect":"allow","actions":["resource.read"],"selector":{"subjects":["reader"],"purposes":["research"],"workspaces":["space-a"],"classifications":["private"],"owners":["owner-a"],"kinds":["claim","evidence"]},"fields":{"all":true,"names":[]}}),
            serde_json::json!({"id":"evidence-edge","effect":"allow","actions":["resource.read"],"selector":{"subjects":["reader"],"purposes":["research"],"workspaces":["space-a"],"classifications":["private"],"owners":["owner-a"],"kinds":["relationship"],"relationship_types":[relationship_type],"relationship_directions":["outgoing"]},"fields":{"all":true,"names":[]}}),
        ];
        if deny_locator {
            rules.push(serde_json::json!({
                "id":"deny-evidence-locator","effect":"deny","actions":["resource.read"],
                "selector":{"subjects":["reader"],"kinds":["evidence"]},
                "fields":{"all":false,"names":["locator"]}
            }));
        }
        let document = serde_json::json!({
            "format":"cognivium.object-policy.v1","tenant":"tenant-a","generation":2,
            "rules":rules
        })
        .to_string();
        db.publish_object_policy(
            &manager(),
            "evidence-policy",
            &ObjectPolicyPublishRequest {
                document,
                expected_generation: Some(1),
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    });
    (fixture, pairs)
}

#[test]
fn governed_evidence_query_requires_real_labeled_wal_edge() {
    let (fixture, ids) = evidence_fixture(true, true, "evidenced_by");
    let mut query_context = context(&fixture, grant(), options()).unwrap();
    let result = fixture
        .db
        .query_with_security_context(
            &mut query_context,
            &request(
                "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN c.id, e.id LIMIT 10",
                10,
            ),
        )
        .unwrap();
    assert_eq!(
        result.value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"c.id":ids.0,"e.id":ids.1})]
    );
}

#[test]
fn governed_evidence_query_uses_durable_filter_and_projection_after_mirror_poison() {
    let (fixture, ids) = evidence_fixture(true, true, "evidenced_by");
    fixture
        .db
        .state
        .write()
        .unwrap()
        .knowledge
        .evidence
        .get_mut(&ids.1)
        .unwrap()
        .trust = 0.01;
    let head = fixture.db.state.read().unwrap().commit_seq;
    let wal = crate::engine::claim_lifecycle_tests::wal_bytes(&fixture.db.config.data_dir);
    let mut ctx = context(&fixture, grant(), options()).unwrap();
    let mut query = request(
        "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) WHERE e.trust > $minimum_trust RETURN c.id, e.id, e.artifact_uri, e.locator LIMIT 10",
        10,
    );
    query
        .parameters
        .insert("minimum_trust".into(), serde_json::json!(0.5));
    let actual = fixture
        .db
        .query_with_security_context(&mut ctx, &query)
        .unwrap();
    let value = actual.value(&fixture.db).unwrap();
    eprintln!(
        "evidence_query_case=governed head={head} snapshot={} rows={}",
        value.snapshot_seq,
        value.rows.len()
    );
    assert_eq!(fixture.db.state.read().unwrap().commit_seq, head);
    assert_eq!(
        crate::engine::claim_lifecycle_tests::wal_bytes(&fixture.db.config.data_dir),
        wal
    );
    assert_eq!(
        value.rows,
        vec![serde_json::json!({
            "c.id":ids.0, "e.id":ids.1, "e.artifact_uri":"urn:evidence", "e.locator":"line:1",
        })],
        "governed Evidence QL must filter/project the durable payload"
    );
}

#[test]
fn governed_evidence_query_survives_backup_reopen_with_new_context() {
    let (fixture, ids) = evidence_fixture(true, true, "evidenced_by");
    let query = request(
        "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN c.id, e.id LIMIT 10",
        10,
    );
    let mut original_context = context(&fixture, grant(), options()).unwrap();
    let original = fixture
        .db
        .query_with_security_context(&mut original_context, &query)
        .unwrap();
    assert_eq!(
        original.value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"c.id":ids.0,"e.id":ids.1})]
    );
    fixture.db.checkpoint().unwrap();
    let backup = fixture._root.path().join("evidence-restore");
    fixture.db.backup(&backup).unwrap();
    let mut config = test_config::bounded_database_fixture(&backup);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let restored = Database::open(config).unwrap();
    assert!(original.value(&restored).is_err());
    let source = restored
        .open_object_security_anchor_source(
            &fixture._root.path().join("source"),
            &authority(),
            Duration::from_secs(30),
            &mut ResourceBudget::new(
                65_536,
                256 * 1024 * 1024,
                Deadline::after(Duration::from_secs(30)),
            ),
        )
        .unwrap();
    source
        .refresh_tenant(
            "tenant-a",
            &mut ResourceBudget::new(
                65_536,
                256 * 1024 * 1024,
                Deadline::after(Duration::from_secs(30)),
            ),
        )
        .unwrap();
    let principal = fixture
        .issuer
        .issue("tenant-a", "reader", 7, [0x61; 32], grant())
        .unwrap();
    let mut restored_context = restored
        .security_query_context(principal, authority(), source, options())
        .unwrap();
    let result = restored
        .query_with_security_context(&mut restored_context, &query)
        .unwrap();
    assert_eq!(
        result.value(&restored).unwrap().rows,
        vec![serde_json::json!({"c.id":ids.0,"e.id":ids.1})]
    );
    assert!(result.value(&fixture.db).is_err());
}

#[test]
fn governed_evidence_query_denies_missing_labels_and_wrong_relation_type() {
    for (claim_label, evidence_label, relation_type) in [
        (false, true, "evidenced_by"),
        (true, false, "evidenced_by"),
        (true, true, "subject"),
    ] {
        let (fixture, _) = evidence_fixture(claim_label, evidence_label, relation_type);
        let mut query_context = context(&fixture, grant(), options()).unwrap();
        let result = fixture
            .db
            .query_with_security_context(
                &mut query_context,
                &request(
                    "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN COUNT(*) LIMIT 1",
                    1,
                ),
            )
            .unwrap();
        assert_eq!(
            result.value(&fixture.db).unwrap().rows,
            vec![serde_json::json!({"count":0})]
        );
    }
}

#[test]
fn governed_evidence_query_uses_wal_commit_at_historical_snapshot() {
    let (fixture, ids) = evidence_fixture(true, true, "evidenced_by");
    let claim_from = fixture.db.state.read().unwrap().knowledge.claims[&ids.0].system_from;
    for (snapshot, expected) in [(claim_from - 1, 0), (claim_from, 1)] {
        let mut historical = options();
        historical.snapshot_seq = Some(snapshot);
        let mut query_context = context(&fixture, grant(), historical).unwrap();
        let result = fixture
            .db
            .query_with_security_context(
                &mut query_context,
                &request(
                    format!(
                        "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) AS OF SYSTEM TIME {snapshot} RETURN COUNT(*) LIMIT 1"
                    ),
                    1,
                ),
            )
            .unwrap();
        assert_eq!(
            result.value(&fixture.db).unwrap().rows,
            vec![serde_json::json!({"count":expected})]
        );
    }
}

#[test]
fn governed_evidence_query_charges_both_authorized_endpoints_to_scan_budget() {
    let (fixture, _) = evidence_fixture(true, true, "evidenced_by");
    let mut bounded = request(
        "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN c.id LIMIT 1",
        1,
    );
    bounded.max_scan_rows = 1;
    let mut query_context = context(&fixture, grant(), options()).unwrap();
    assert!(matches!(
        fixture
            .db
            .query_with_security_context(&mut query_context, &bounded),
        Err(Error::InvalidInput(ref message)) if message == "query execution budget exceeded"
    ));
}

#[test]
fn governed_evidence_query_requires_derived_edge_in_exact_target_grant() {
    let (fixture, ids) = evidence_fixture(true, true, "evidenced_by");
    let mut scoped_grant = grant();
    scoped_grant.targets = Some(vec![
        ObjectLabelTarget {
            kind: ObjectKind::Claim,
            id: ids.0,
        },
        ObjectLabelTarget {
            kind: ObjectKind::Evidence,
            id: ids.1,
        },
    ]);
    let mut query_context = context(&fixture, scoped_grant, options()).unwrap();
    let result = fixture
        .db
        .query_with_security_context(
            &mut query_context,
            &request(
                "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN COUNT(*) LIMIT 1",
                1,
            ),
        )
        .unwrap();
    assert_eq!(
        result.value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"count":0})]
    );
}

#[test]
fn governed_evidence_query_authorizes_projected_field_separately_from_edge() {
    let (fixture, ids) = evidence_fixture_custom(true, true, "evidenced_by", true);
    let mut id_context = context(&fixture, grant(), options()).unwrap();
    let ids_only = fixture
        .db
        .query_with_security_context(
            &mut id_context,
            &request(
                "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN e.id LIMIT 10",
                10,
            ),
        )
        .unwrap();
    assert_eq!(
        ids_only.value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"e.id":ids.1})]
    );
    let mut locator_context = context(&fixture, grant(), options()).unwrap();
    let denied = fixture
        .db
        .query_with_security_context(
            &mut locator_context,
            &request(
                "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN e.locator LIMIT 10",
                10,
            ),
        )
        .unwrap();
    assert!(denied.value(&fixture.db).unwrap().rows.is_empty());
}

#[test]
fn governed_derived_relationship_rechecks_current_labels_for_old_result() {
    let (fixture, claim_id) = linked_subject_fixture();
    let mut query_context = context(&fixture, grant(), options()).unwrap();
    let result = fixture
        .db
        .query_with_security_context(
            &mut query_context,
            &request(
                "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN c.id LIMIT 10",
                10,
            ),
        )
        .unwrap();
    assert_eq!(result.value(&fixture.db).unwrap().rows.len(), 1);
    let claim_from = fixture.db.state.read().unwrap().knowledge.claims[&claim_id].system_from;
    let principal = ObjectLabelPrincipal::authenticated(
        "tenant-a",
        "admin",
        7,
        [0x51; 32],
        ObjectLabelCapabilities {
            read: false,
            manage: true,
        },
        ObjectLabelRequestScope {
            context: ObjectPolicyRequestScope {
                agent: None,
                purpose: None,
                workspace: None,
            },
            constraints: ObjectLabelConstraints::default(),
            expires_at: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    fixture
        .db
        .update_object_labels(
            &principal,
            "revoke-derived-source",
            &ObjectLabelUpdateRequest {
                target: ObjectLabelTarget {
                    kind: ObjectKind::Claim,
                    id: claim_id,
                },
                expected_object_version: claim_from,
                expected_object_commit: claim_from,
                expected_revision: Some(1),
                metadata: ObjectLabelMetadata {
                    workspace: Some("space-a".into()),
                    owner: Some("owner-a".into()),
                    classification: Some("private".into()),
                    source: Some("ingest".into()),
                    labels: BTreeMap::new(),
                    denied: true,
                },
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    let revoked = result.value(&fixture.db);
    assert!(
        matches!(&revoked, Err(Error::CodedConflict { code, .. }) if code == "OBJECT_SECURITY_GENERATION_CHANGED"),
        "{revoked:?}"
    );
    assert!(matches!(
        context(&fixture, grant(), options()),
        Err(Error::CodedConflict { ref code, .. }) if code == "OBJECT_SECURITY_ANCHOR_STAGED"
    ));
}

#[test]
fn derived_relationship_batch_preserves_order_denial_and_bound() {
    let (fixture, claim_id) = linked_subject_fixture();
    let source = ObjectLabelTarget {
        kind: ObjectKind::Claim,
        id: claim_id,
    };
    let allowed = ObjectLabelTarget {
        kind: ObjectKind::Entity,
        id: "linked-entity".into(),
    };
    let absent = ObjectLabelTarget {
        kind: ObjectKind::Entity,
        id: "missing-label".into(),
    };
    let candidate = DerivedRelationshipCandidate {
        kind: RelationshipKind::Subject,
        source: &source,
        source_from: 1,
        target: &allowed,
        target_from: 1,
    };
    let excessive = vec![candidate; MAXIMUM_DERIVED_RELATIONSHIP_BATCH + 1];
    let mut query_context = context(&fixture, grant(), options()).unwrap();
    assert!(matches!(
        query_context.decide_derived_relationships(&fixture.db, &excessive),
        Err(Error::InvalidInput(_))
    ));
    let decisions = query_context
        .decide_derived_relationships(
            &fixture.db,
            &[
                candidate,
                DerivedRelationshipCandidate {
                    target: &absent,
                    ..candidate
                },
                candidate,
            ],
        )
        .unwrap();
    assert_eq!(decisions, vec![true, false, true]);
}

#[test]
fn derived_relationship_batch_rejects_identity_change_before_publication() {
    let (fixture, claim_id) = linked_subject_fixture();
    let source = ObjectLabelTarget {
        kind: ObjectKind::Claim,
        id: claim_id,
    };
    let target = ObjectLabelTarget {
        kind: ObjectKind::Entity,
        id: "linked-entity".into(),
    };
    let issuer = Arc::clone(&fixture.issuer);
    object::set_decision_hook(Box::new(move |_| {
        assert!(issuer.invalidate());
    }));
    let mut query_context = context(&fixture, grant(), options()).unwrap();
    let outcome = query_context.decide_derived_relationships(
        &fixture.db,
        &[DerivedRelationshipCandidate {
            kind: RelationshipKind::Subject,
            source: &source,
            source_from: 1,
            target: &target,
            target_from: 1,
        }],
    );
    assert!(matches!(outcome, Err(Error::Forbidden)), "{outcome:?}");
}

#[test]
fn governed_derived_relationship_enforces_join_and_scan_budgets() {
    let (fixture, _) = linked_subject_fixture();
    for budget in ["join", "scan"] {
        let mut bounded = request(
            "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN c.id LIMIT 10",
            10,
        );
        if budget == "join" {
            bounded.max_join_build_rows = 1;
        } else {
            bounded.max_scan_rows = 1;
        }
        let mut query_context = context(&fixture, grant(), options()).unwrap();
        let outcome = fixture
            .db
            .query_with_security_context(&mut query_context, &bounded);
        assert!(
            matches!(
                &outcome,
                Err(Error::InvalidInput(message)) if message == "query execution budget exceeded"
            ),
            "{budget}: {outcome:?}"
        );
    }
}

#[test]
fn governed_entity_query_filters_unlabeled_candidates_before_fields_and_count() {
    let (fixture, targets) = super::object_authorization::all_kinds_fixture();
    let mut expected = targets
        .iter()
        .filter(|(target, _, _)| {
            matches!(
                target.kind,
                ObjectKind::Resource
                    | ObjectKind::Entity
                    | ObjectKind::Artifact
                    | ObjectKind::Chunk
            )
        })
        .map(|(target, _, _)| target.id.clone())
        .chain(["labeled".to_owned()])
        .collect::<Vec<_>>();
    expected.sort();

    let mut query_context = context(&fixture, grant(), options()).unwrap();
    let result = fixture
        .db
        .query_with_security_context(
            &mut query_context,
            &request("MATCH (r:Resource) RETURN r.id ORDER BY r.id LIMIT 32", 32),
        )
        .unwrap();
    let response = result.value(&fixture.db).unwrap();
    assert_eq!(ids(response), expected);
    assert_eq!(response.plan.scanned_rows, Some(expected.len()));
    assert_eq!(response.plan.filtered_rows, Some(0));
    assert_eq!(response.plan.candidate_rows, None);
    assert!(response.plan.candidate_rows_by_path.is_empty());
    assert_eq!(response.plan.storage_typed_scan, None);
    assert_eq!(response.plan.elapsed_micros, None);
    assert_eq!(response.plan.claim_index_generation, 0);
    assert_eq!(response.plan.claim_vector_index_generation, 0);
    assert_eq!(response.plan.resource_index_generation, 0);
    assert!(response.plan.index_watermarks.is_empty());

    let mut count_context = context(&fixture, grant(), options()).unwrap();
    let count = fixture
        .db
        .query_with_security_context(
            &mut count_context,
            &request("MATCH (r:Resource) RETURN COUNT(*) LIMIT 1", 1),
        )
        .unwrap();
    assert_eq!(
        count.value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"count": expected.len()})]
    );
}

#[test]
fn governed_ordered_entity_admits_only_rows_reachable_by_scan_and_candidates() {
    const QUERY_POOL: usize = 64 * 1024 * 1024;
    const EXECUTION_WINDOW: usize = 5 * 1024 * 1024;

    let fixture = fixture_with_config_and_pre_anchor(
        |config| config.resources.query_result_memory_hard_bytes = QUERY_POOL,
        |_| {},
    );
    let baseline = fixture.db.metrics().unwrap().query_result_memory.used;
    let mut query_context = context(&fixture, grant(), options()).unwrap();
    let context_used = fixture.db.metrics().unwrap().query_result_memory.used;
    let competitor_bytes = QUERY_POOL
        .checked_sub(context_used)
        .and_then(|remaining| remaining.checked_sub(EXECUTION_WINDOW))
        .expect("security context leaves the fixed execution window");
    let competitor = fixture
        .db
        .retain_query_security_metadata(competitor_bytes)
        .unwrap();
    let mut ordered = request("MATCH (r:Resource) RETURN r.id ORDER BY r.id LIMIT 32", 32);
    ordered.max_sort_rows = 100_000;
    ordered.max_scan_rows = 4_096;

    let result = fixture
        .db
        .query_with_security_context(&mut query_context, &ordered)
        .unwrap();
    assert_eq!(ids(result.value(&fixture.db).unwrap()), ["labeled"]);

    drop(result);
    drop(query_context);
    drop(competitor);
    assert_eq!(
        fixture.db.metrics().unwrap().query_result_memory.used,
        baseline
    );
}

#[test]
fn governed_entity_query_uses_manifest_fields_and_whole_object_access() {
    let (fixture, targets) = super::object_authorization::all_kinds_fixture();
    let expected_claims = targets
        .iter()
        .filter(|(target, _, _)| target.kind == ObjectKind::Claim)
        .count();

    let mut field_context = context(&fixture, grant(), options()).unwrap();
    let fields = fixture
        .db
        .query_with_security_context(
            &mut field_context,
            &request("MATCH (c:Claim) RETURN c.id ORDER BY c.id LIMIT 32", 32),
        )
        .unwrap();
    assert_eq!(
        fields.value(&fixture.db).unwrap().rows.len(),
        expected_claims
    );

    // The fixture policy denies one Claim field. A whole-object projection
    // must therefore filter both claims rather than reuse the allowed id ticket.
    let mut whole_context = context(&fixture, grant(), options()).unwrap();
    let whole = fixture
        .db
        .query_with_security_context(
            &mut whole_context,
            &request("MATCH (c:Claim) RETURN c LIMIT 32", 32),
        )
        .unwrap();
    assert!(whole.value(&fixture.db).unwrap().rows.is_empty());

    // The predicate reads subject even though the projection only returns id.
    // The manifest must request subject before the predicate can inspect it.
    let mut predicate_context = context(&fixture, grant(), options()).unwrap();
    let denied_predicate = fixture
        .db
        .query_with_security_context(
            &mut predicate_context,
            &request(
                "MATCH (c:Claim) WHERE c.subject = 'entity:shared' RETURN c.id LIMIT 32",
                32,
            ),
        )
        .unwrap();
    assert!(denied_predicate.value(&fixture.db).unwrap().rows.is_empty());

    let mut count_context = context(&fixture, grant(), options()).unwrap();
    let row_only_count = fixture
        .db
        .query_with_security_context(
            &mut count_context,
            &request("MATCH (c:Claim) RETURN COUNT(*) LIMIT 1", 1),
        )
        .unwrap();
    assert_eq!(
        row_only_count.value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"count": expected_claims})]
    );
}

#[test]
fn governed_entity_query_rejects_unwired_shapes_and_context_drift() {
    let fixture = fixture();
    for cypher in [
        "EXPLAIN MATCH (r:Resource) RETURN r.id LIMIT 1",
        "MATCH (c:Claim)-[:RELATED*1..9]->(r:Claim) RETURN c.id, r.id LIMIT 1",
    ] {
        let mut query_context = context(&fixture, grant(), options()).unwrap();
        assert!(matches!(
            fixture
                .db
                .query_with_security_context(&mut query_context, &request(cypher, 1),),
            Err(Error::InvalidInput(_))
        ));
    }

    let mut query_context = context(&fixture, grant(), options()).unwrap();
    let different_snapshot = query_context.snapshot.saturating_sub(1);
    assert!(matches!(
        fixture.db.query_with_security_context(
            &mut query_context,
            &request(
                format!(
                    "MATCH (r:Resource) AS OF SYSTEM TIME {different_snapshot} RETURN r.id LIMIT 1"
                ),
                1,
            ),
        ),
        Err(Error::InvalidInput(_))
    ));

    let mut bounded = options();
    bounded.maximum_rows = 1;
    let mut query_context = context(&fixture, grant(), bounded).unwrap();
    assert!(matches!(
        fixture.db.query_with_security_context(
            &mut query_context,
            &request("MATCH (r:Resource) RETURN r.id LIMIT 2", 2),
        ),
        Err(Error::Backpressure { ref code, .. }) if code == "SECURITY_QUERY_ROWS"
    ));
}

#[test]
fn governed_query_result_keeps_live_witness_and_public_opaque_type() {
    fn accepts_public_type(_: crate::AuthorizedQueryResponse) {}

    let fixture = fixture();
    let mut query_context = context(&fixture, grant(), options()).unwrap();
    let result = fixture
        .db
        .query_with_security_context(
            &mut query_context,
            &request("MATCH (r:Resource) RETURN r.id LIMIT 1", 1),
        )
        .unwrap();
    assert_eq!(result.value(&fixture.db).unwrap().rows.len(), 1);
    assert!(!format!("{result:?}").contains("labeled"));
    assert!(fixture.issuer.invalidate());
    assert!(matches!(result.value(&fixture.db), Err(Error::Forbidden)));
    accepts_public_type(result);
}

#[test]
fn governed_candidate_batch_uses_original_query_memory_and_refunds_on_rejection() {
    let fixture = fixture();
    let mut query_context = context(&fixture, grant(), options()).unwrap();
    let memory = query_context.memory.clone();
    let usage = memory.usage();
    let withheld = memory.reserve(usage.limit - usage.used - 1_024).unwrap();
    let request = request("MATCH (r:Resource) RETURN r.id LIMIT 1", 1);
    assert!(matches!(
        fixture
            .db
            .query_with_security_context(&mut query_context, &request),
        Err(Error::Backpressure { ref code, .. }) if code == "SECURITY_QUERY_BUDGET"
    ));
    assert_eq!(memory.usage().used, usage.limit - 1_024);
    drop(withheld);
    assert_eq!(memory.usage().used, usage.used);
    let result = fixture
        .db
        .query_with_security_context(&mut query_context, &request)
        .unwrap();
    assert_eq!(result.value(&fixture.db).unwrap().rows.len(), 1);
}

#[test]
fn governed_candidate_batch_rejects_identity_change_before_decision_publication() {
    let fixture = fixture();
    let issuer = Arc::clone(&fixture.issuer);
    object::set_decision_hook(Box::new(move |_| {
        assert!(issuer.invalidate());
    }));
    let mut query_context = context(&fixture, grant(), options()).unwrap();
    let outcome = fixture.db.query_with_security_context(
        &mut query_context,
        &request("MATCH (r:Resource) RETURN r.id LIMIT 2", 2),
    );
    assert!(matches!(outcome, Err(Error::Forbidden)), "{outcome:?}");
}

#[test]
fn governed_entity_query_fails_closed_for_business_id_outside_label_format() {
    let long_id = "x".repeat(257);
    let fixture = fixture_with_pre_anchor(|db| {
        let request: ResourceWriteRequest = serde_json::from_value(serde_json::json!({
            "id": long_id,
            "payload": {"kind":"resource", "iri":"urn:long-id", "scope":"test"},
            "attributes": {"owner":"reader", "classification":"private"}
        }))
        .unwrap();
        db.upsert_resource("tenant-a", "long-id", &request).unwrap();
    });
    let mut query_context = context(&fixture, grant(), options()).unwrap();
    assert!(matches!(
        fixture.db.query_with_security_context(
            &mut query_context,
            &request("MATCH (r:Resource) RETURN r.id LIMIT 32", 32),
        ),
        Err(Error::Forbidden)
    ));
}
