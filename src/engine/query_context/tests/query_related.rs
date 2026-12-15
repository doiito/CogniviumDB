use super::*;

fn related_fixture() -> (Fixture, Vec<String>) {
    related_fixture_custom(true, "related", "outgoing", false)
}

fn related_fixture_custom(
    label_middle: bool,
    relationship_type: &str,
    relationship_direction: &str,
    deny_middle_status: bool,
) -> (Fixture, Vec<String>) {
    related_fixture_len(
        3,
        label_middle,
        relationship_type,
        relationship_direction,
        deny_middle_status,
    )
}

fn related_fixture_len(
    count: usize,
    label_middle: bool,
    relationship_type: &str,
    relationship_direction: &str,
    deny_middle_status: bool,
) -> (Fixture, Vec<String>) {
    related_fixture_len_with_foreign(
        count,
        label_middle,
        relationship_type,
        relationship_direction,
        deny_middle_status,
        false,
    )
}

fn related_fixture_len_with_foreign(
    count: usize,
    label_middle: bool,
    relationship_type: &str,
    relationship_direction: &str,
    deny_middle_status: bool,
    foreign_claim: bool,
) -> (Fixture, Vec<String>) {
    let links = (0..count).map(|i| (i, i + 1)).collect::<Vec<_>>();
    related_fixture_links(
        &links,
        label_middle,
        relationship_type,
        relationship_direction,
        deny_middle_status,
        foreign_claim,
    )
}

fn related_fixture_links(
    links: &[(usize, usize)],
    label_middle: bool,
    relationship_type: &str,
    relationship_direction: &str,
    deny_middle_status: bool,
    foreign_claim: bool,
) -> (Fixture, Vec<String>) {
    let mut ids = vec![String::new(); links.len()];
    let fixture = fixture_with_pre_anchor(|db| {
        for (index, id) in ids.iter_mut().enumerate() {
            let subject = format!("entity:{}", links[index].0);
            let object = format!("entity:{}", links[index].1);
            let observation: ObservationInput = serde_json::from_value(serde_json::json!({
                "subject":subject,"predicate":"links",
                "object":{"type":"resource","value":object},
                "valid_from":0,"valid_to":1000,"confidence":0.99,
                "text":format!("related {index}"),"embedding":[1.0,0.0],
                "evidence":{"artifact_uri":format!("urn:related:{index}"),"content_hash":format!("sha256:related:{index}"),"locator":"line:1","trust":0.99}
            }))
            .unwrap();
            let ingested = db
                .ingest("tenant-a", &format!("related-claim-{index}"), observation)
                .unwrap();
            *id = ingested.claim_ids[0].clone();
            if index == 1 && !label_middle {
                continue;
            }
            db.update_object_labels(
                &super::object_authorization::label_principal(),
                &format!("related-label-{index}"),
                &ObjectLabelUpdateRequest {
                    target: ObjectLabelTarget {
                        kind: ObjectKind::Claim,
                        id: id.clone(),
                    },
                    expected_object_version: ingested.commit_seq,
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
        if foreign_claim {
            let observation: ObservationInput = serde_json::from_value(serde_json::json!({
                "subject":"entity:0","predicate":"foreign-link",
                "object":{"type":"resource","value":"entity:2"},
                "valid_from":0,"valid_to":1000,"confidence":0.99,
                "text":"foreign related bridge","embedding":[1.0,0.0],
                "evidence":{"artifact_uri":"urn:related:foreign","content_hash":"sha256:related:foreign","locator":"line:1","trust":0.99}
            }))
            .unwrap();
            let foreign = db
                .ingest("tenant-b", "related-foreign-claim", observation)
                .unwrap();
            let foreign_admin = ObjectPolicyPrincipal::bootstrap(
                "tenant-b",
                "admin",
                7,
                [0x52; 32],
                ObjectPolicyRequestScope {
                    agent: None,
                    purpose: None,
                    workspace: None,
                },
            )
            .unwrap();
            db.publish_object_policy(
                &foreign_admin,
                "related-foreign-policy",
                &ObjectPolicyPublishRequest {
                    document: serde_json::json!({
                        "format":"cognivium.object-policy.v1","tenant":"tenant-b","generation":1,
                        "rules":[
                            {"id":"manage","effect":"allow","actions":["security.policy.manage","security.labels.manage","security.labels.read"],"selector":{"subjects":["admin"]},"fields":{"all":true,"names":[]}},
                            {"id":"claims","effect":"allow","actions":["resource.read"],"selector":{"subjects":["reader"],"purposes":["research"],"workspaces":["space-a"],"classifications":["private"],"owners":["owner-a"],"kinds":["claim"]},"fields":{"all":true,"names":[]}},
                            {"id":"related-edge","effect":"allow","actions":["resource.read"],"selector":{"subjects":["reader"],"purposes":["research"],"workspaces":["space-a"],"classifications":["private"],"owners":["owner-a"],"kinds":["relationship"],"relationship_types":["related"],"relationship_directions":["outgoing"]},"fields":{"all":true,"names":[]}}
                        ]
                    })
                    .to_string(),
                    expected_generation: None,
                    deadline_ms: 30_000,
                },
            )
            .unwrap();
            let label_admin = ObjectLabelPrincipal::bootstrap(
                "tenant-b",
                "admin",
                7,
                [0x52; 32],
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
            db.update_object_labels(
                &label_admin,
                "related-foreign-label",
                &ObjectLabelUpdateRequest {
                    target: ObjectLabelTarget {
                        kind: ObjectKind::Claim,
                        id: foreign.claim_ids[0].clone(),
                    },
                    expected_object_version: foreign.commit_seq,
                    expected_object_commit: foreign.commit_seq,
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
        let mut document = serde_json::json!({
            "format":"cognivium.object-policy.v1","tenant":"tenant-a","generation":2,
            "rules":[
                {"id":"manage","effect":"allow","actions":["security.policy.manage","security.labels.manage","security.labels.read"],"selector":{"subjects":["admin"]},"fields":{"all":true,"names":[]}},
                {"id":"claims","effect":"allow","actions":["resource.read"],"selector":{"subjects":["reader"],"purposes":["research"],"workspaces":["space-a"],"classifications":["private"],"owners":["owner-a"],"kinds":["claim"]},"fields":{"all":true,"names":[]}},
                {"id":"related-edge","effect":"allow","actions":["resource.read"],"selector":{"subjects":["reader"],"purposes":["research"],"workspaces":["space-a"],"classifications":["private"],"owners":["owner-a"],"kinds":["relationship"],"relationship_types":[relationship_type],"relationship_directions":[relationship_direction]},"fields":{"all":true,"names":[]}}
            ]
        });
        if deny_middle_status {
            document["rules"]
                .as_array_mut()
                .unwrap()
                .push(serde_json::json!({
                    "id":"deny-middle-status","effect":"deny","actions":["resource.read"],
                    "selector":{"subjects":["reader"],"kinds":["claim"],"ids":[ids[1]]},
                    "fields":{"all":false,"names":["status"]}
                }));
        }
        let document = document.to_string();
        db.publish_object_policy(
            &manager(),
            "related-policy",
            &ObjectPolicyPublishRequest {
                document,
                expected_generation: Some(1),
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    });
    (fixture, ids)
}

fn request(cypher: String) -> QueryRequest {
    QueryRequest {
        cypher,
        parameters: BTreeMap::new(),
        valid_time: Some(1),
        max_rows: 10,
        max_scan_rows: 100,
        max_join_build_rows: 100,
        max_path_frontier: 100,
        max_expanded_edges: 100,
        max_sort_rows: 100,
        deadline_ms: 1_000,
        consistency: "strict".into(),
    }
}

#[test]
fn governed_related_overlapping_anchors_charge_both_and_emit_once() {
    let (fixture, ids) = related_fixture_links(
        &[(0, 1), (0, 2), (1, 3), (2, 3), (1, 0)],
        true,
        "related",
        "outgoing",
        false,
        false,
    );
    let mut bounded = request(format!(
        "MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.id = '{}' RETURN COUNT(*) LIMIT 1",
        ids[0]
    ));
    bounded.max_path_frontier = 4;
    bounded.max_expanded_edges = 22;
    let mut ctx = context(&fixture, grant(), options()).unwrap();
    let result = fixture
        .db
        .query_with_security_context(&mut ctx, &bounded)
        .unwrap();
    assert_eq!(
        result.value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"count":4})]
    );
    bounded.max_expanded_edges -= 1;
    let mut ctx = context(&fixture, grant(), options()).unwrap();
    assert!(matches!(
        fixture.db.query_with_security_context(&mut ctx, &bounded),
        Err(Error::InvalidInput(message)) if message == "query execution budget exceeded"
    ));
}

#[test]
fn governed_related_two_hops_require_real_authorized_intermediate() {
    let (fixture, ids) = related_fixture();
    let mut query_context = context(&fixture, grant(), options()).unwrap();
    let result = fixture
        .db
        .query_with_security_context(
            &mut query_context,
            &request(format!(
                "MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.id = '{}' RETURN n.id ORDER BY n.id LIMIT 10",
                ids[0]
            )),
        )
        .unwrap();
    let mut expected = vec![ids[1].clone(), ids[2].clone()];
    expected.sort();
    assert_eq!(
        result
            .value(&fixture.db)
            .unwrap()
            .rows
            .iter()
            .map(|row| row["n.id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>(),
        expected
    );
}

#[test]
fn governed_related_path_denies_missing_middle_label_or_wrong_edge_policy() {
    for (label_middle, relationship_type, direction) in [
        (false, "related", "outgoing"),
        (true, "subject", "outgoing"),
        (true, "related", "incoming"),
    ] {
        let (fixture, ids) =
            related_fixture_custom(label_middle, relationship_type, direction, false);
        let mut query_context = context(&fixture, grant(), options()).unwrap();
        let result = fixture
            .db
            .query_with_security_context(
                &mut query_context,
                &request(format!(
                    "MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.id = '{}' RETURN COUNT(*) LIMIT 1",
                    ids[0]
                )),
            )
            .unwrap();
        assert_eq!(
            result.value(&fixture.db).unwrap().rows,
            vec![serde_json::json!({"count":0})]
        );
    }
}

#[test]
fn governed_related_path_hop_bound_and_budgets_cover_the_real_frontier() {
    let (fixture, ids) = related_fixture();
    let mut one_hop_context = context(&fixture, grant(), options()).unwrap();
    let one_hop = fixture
        .db
        .query_with_security_context(
            &mut one_hop_context,
            &request(format!(
                "MATCH (c:Claim)-[:RELATED*1..1]->(n:Claim) WHERE c.id = '{}' RETURN COUNT(*) LIMIT 1",
                ids[0]
            )),
        )
        .unwrap();
    assert_eq!(
        one_hop.value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"count":1})]
    );
    for budget in ["build", "frontier", "expanded"] {
        let mut bounded = request(format!(
            "MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.id = '{}' RETURN COUNT(*) LIMIT 1",
            ids[0]
        ));
        match budget {
            "build" => bounded.max_join_build_rows = 2,
            "frontier" => bounded.max_path_frontier = 1,
            "expanded" => bounded.max_expanded_edges = 1,
            _ => unreachable!(),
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
fn governed_related_denied_terminal_field_does_not_block_link_only_intermediate() {
    let (fixture, ids) = related_fixture_custom(true, "related", "outgoing", true);
    let mut query_context = context(&fixture, grant(), options()).unwrap();
    let result = fixture
        .db
        .query_with_security_context(
            &mut query_context,
            &request(format!(
                "MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.id = '{}' RETURN n.id, n.status ORDER BY n.id LIMIT 10",
                ids[0]
            )),
        )
        .unwrap();
    let rows = &result.value(&fixture.db).unwrap().rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["n.id"], ids[2]);
    assert!(rows[0].get("n.status").is_some());
}

#[test]
fn governed_related_historical_path_excludes_future_claim_versions() {
    let (fixture, ids) = related_fixture();
    let (middle_from, final_from) = {
        let state = fixture.db.state.read().unwrap();
        (
            state.knowledge.claims[&ids[1]].system_from,
            state.knowledge.claims[&ids[2]].system_from,
        )
    };
    for (snapshot, expected) in [(middle_from, 1), (final_from, 2)] {
        let mut historical = options();
        historical.snapshot_seq = Some(snapshot);
        let mut query_context = context(&fixture, grant(), historical).unwrap();
        let result = fixture
            .db
            .query_with_security_context(
                &mut query_context,
                &request(format!(
                    "MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) AS OF SYSTEM TIME {snapshot} WHERE c.id = '{}' RETURN COUNT(*) LIMIT 1",
                    ids[0]
                )),
            )
            .unwrap();
        assert_eq!(
            result.value(&fixture.db).unwrap().rows,
            vec![serde_json::json!({"count":expected})]
        );
    }
}

#[test]
fn governed_related_exact_target_grant_cannot_omit_derived_edges() {
    let (fixture, ids) = related_fixture();
    let mut scoped_grant = grant();
    scoped_grant.targets = Some(
        ids.iter()
            .map(|id| ObjectLabelTarget {
                kind: ObjectKind::Claim,
                id: id.clone(),
            })
            .collect(),
    );
    let mut query_context = context(&fixture, scoped_grant, options()).unwrap();
    let result = fixture
        .db
        .query_with_security_context(
            &mut query_context,
            &request(format!(
                "MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.id = '{}' RETURN COUNT(*) LIMIT 1",
                ids[0]
            )),
        )
        .unwrap();
    assert_eq!(
        result.value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"count":0})]
    );
}

#[test]
fn governed_related_result_rejects_intermediate_label_revocation() {
    let (fixture, ids) = related_fixture();
    let mut query_context = context(&fixture, grant(), options()).unwrap();
    let result = fixture
        .db
        .query_with_security_context(
            &mut query_context,
            &request(format!(
                "MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.id = '{}' RETURN n.id LIMIT 10",
                ids[0]
            )),
        )
        .unwrap();
    assert_eq!(result.value(&fixture.db).unwrap().rows.len(), 2);
    let middle_from = fixture.db.state.read().unwrap().knowledge.claims[&ids[1]].system_from;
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
            "revoke-related-middle",
            &ObjectLabelUpdateRequest {
                target: ObjectLabelTarget {
                    kind: ObjectKind::Claim,
                    id: ids[1].clone(),
                },
                expected_object_version: middle_from,
                expected_object_commit: middle_from,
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
    assert!(matches!(
        result.value(&fixture.db),
        Err(Error::CodedConflict { ref code, .. }) if code == "OBJECT_SECURITY_GENERATION_CHANGED"
    ));
}

#[test]
fn governed_related_eight_hops_reaches_exact_bound_without_ninth() {
    let (fixture, ids) = related_fixture_len(9, true, "related", "outgoing", false);
    for (hops, expected) in [(7, 7), (8, 8)] {
        let mut query_context = context(&fixture, grant(), options()).unwrap();
        let result = fixture
            .db
            .query_with_security_context(
                &mut query_context,
                &request(format!(
                    "MATCH (c:Claim)-[:RELATED*1..{hops}]->(n:Claim) WHERE c.id = '{}' RETURN COUNT(*) LIMIT 1",
                    ids[0]
                )),
            )
            .unwrap();
        assert_eq!(
            result.value(&fixture.db).unwrap().rows,
            vec![serde_json::json!({"count":expected})]
        );
    }
    let mut query_context = context(&fixture, grant(), options()).unwrap();
    assert!(matches!(
        fixture.db.query_with_security_context(
            &mut query_context,
            &request(format!(
                "MATCH (c:Claim)-[:RELATED*1..9]->(n:Claim) WHERE c.id = '{}' RETURN COUNT(*) LIMIT 1",
                ids[0]
            )),
        ),
        Err(Error::InvalidInput(_))
    ));
}

#[test]
fn governed_related_backup_reopen_requires_fresh_instance_context() {
    let (fixture, ids) = related_fixture();
    let query = request(format!(
        "MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.id = '{}' RETURN COUNT(*) LIMIT 1",
        ids[0]
    ));
    let mut original_context = context(&fixture, grant(), options()).unwrap();
    let original = fixture
        .db
        .query_with_security_context(&mut original_context, &query)
        .unwrap();
    assert_eq!(original.value(&fixture.db).unwrap().rows[0]["count"], 2);
    fixture.db.checkpoint().unwrap();
    let backup = fixture._root.path().join("related-restore");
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
    assert_eq!(result.value(&restored).unwrap().rows[0]["count"], 2);
    assert!(result.value(&fixture.db).is_err());
}

#[test]
fn governed_related_shared_identity_cannot_cross_tenant() {
    let (fixture, ids) =
        related_fixture_len_with_foreign(3, true, "related", "outgoing", false, true);
    let mut query_context = context(&fixture, grant(), options()).unwrap();
    let result = fixture
        .db
        .query_with_security_context(
            &mut query_context,
            &request(format!(
                "MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.id = '{}' RETURN COUNT(*) LIMIT 1",
                ids[0]
            )),
        )
        .unwrap();
    assert_eq!(
        result.value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"count":2})]
    );
}
