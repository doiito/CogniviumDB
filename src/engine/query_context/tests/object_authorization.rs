use super::*;

pub(super) fn label_principal() -> ObjectLabelPrincipal {
    ObjectLabelPrincipal::bootstrap(
        "tenant-a",
        "admin",
        7,
        [0x51; 32],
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
    .unwrap()
}

pub(super) fn all_kinds_fixture() -> (Fixture, Vec<(ObjectLabelTarget, u64, u64)>) {
    all_kinds_fixture_custom(false, None, false)
}

pub(super) fn all_kinds_fixture_with_unlabeled_claim()
-> (Fixture, Vec<(ObjectLabelTarget, u64, u64)>) {
    all_kinds_fixture_custom(true, None, false)
}

fn all_kinds_fixture_custom(
    omit_second_claim_label: bool,
    relationship_scope: Option<(&str, &str)>,
    resolve_after_labels: bool,
) -> (Fixture, Vec<(ObjectLabelTarget, u64, u64)>) {
    let mut targets = Vec::new();
    let fixture = fixture_with_pre_anchor(|db| {
        let mut claim_index = 0;
        for (index, (kind, id, version, commit)) in
            authority::populate_business_identity_fixture(db)
                .into_iter()
                .enumerate()
        {
            let target = ObjectLabelTarget { kind, id };
            let omit =
                target.kind == ObjectKind::Claim && omit_second_claim_label && claim_index == 1;
            if target.kind == ObjectKind::Claim {
                claim_index += 1;
            }
            if !omit {
                db.update_object_labels(
                    &label_principal(),
                    &format!("query-object-label-{index}"),
                    &ObjectLabelUpdateRequest {
                        target: target.clone(),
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
            targets.push((target, version, commit));
        }
        if let Some((relationship_type, direction)) = relationship_scope {
            let document = serde_json::json!({
                "format":"cognivium.object-policy.v1","tenant":"tenant-a","generation":2,"rules":[
                    {"id":"manage","effect":"allow","actions":["security.policy.manage","security.labels.manage","security.labels.read"],"selector":{"subjects":["admin"]},"fields":{"all":true,"names":[]}},
                    {"id":"read-claim","effect":"allow","actions":["resource.read"],"selector":{"subjects":["reader"],"purposes":["research"],"workspaces":["space-a"],"classifications":["private"],"owners":["owner-a"],"kinds":["claim"]},"fields":{"all":true,"names":[]}},
                    {"id":"read-relationship","effect":"allow","actions":["resource.read"],"selector":{"subjects":["reader"],"purposes":["research"],"workspaces":["space-a"],"classifications":["private"],"owners":["owner-a"],"kinds":["relationship"],"relationship_types":[relationship_type],"relationship_directions":[direction]},"fields":{"all":true,"names":[]}}
                ]
            }).to_string();
            db.publish_object_policy(
                &manager(),
                "relationship-scope-policy",
                &ObjectPolicyPublishRequest {
                    document,
                    expected_generation: Some(1),
                    deadline_ms: 30_000,
                },
            )
            .unwrap();
        }
        if resolve_after_labels {
            let (relation, claims) = {
                let state = db.state.read().unwrap();
                let relation = state
                    .knowledge
                    .contradictions
                    .values()
                    .next()
                    .unwrap()
                    .clone();
                let claims = [&relation.left_claim_id, &relation.right_claim_id].map(|id| {
                    ContradictionClaimRef {
                        claim_id: id.clone(),
                        expected_system_from: state.knowledge.claims[id].system_from,
                    }
                });
                (relation, claims)
            };
            db.resolve_contradiction(
                "tenant-a",
                &relation.id,
                "resolve-for-history",
                &ResolveContradictionRequest {
                    expected_relation_system_from: relation.system_from,
                    claims,
                    resolution: ContradictionResolution {
                        kind: ContradictionResolutionKind::DominantClaim,
                        dominant_claim_id: Some(relation.left_claim_id.clone()),
                        resolver: ContradictionResolver {
                            kind: ContradictionResolverKind::Reviewer,
                            id: "reviewer-a".into(),
                            version: None,
                        },
                        reason_code: "SOURCE_AUTHORITY".into(),
                        reason: "preferred authoritative source".into(),
                    },
                },
            )
            .unwrap();
        }
    });
    (fixture, targets)
}

#[test]
fn persistent_relationship_denies_missing_endpoint_labels_and_wrong_scope() {
    let (fixture, targets) = all_kinds_fixture_custom(true, None, false);
    let relation = targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Relationship)
        .unwrap()
        .0
        .clone();
    let mut ctx = context(&fixture, grant(), options()).unwrap();
    assert!(matches!(
        fixture
            .db
            .decide_contradiction_relation_with_security_context(&mut ctx, &relation.id),
        Ok(QueryRelationshipDecision::Denied)
    ));

    for (kind, direction) in [("other", "outgoing"), ("contradiction", "incoming")] {
        let (fixture, targets) = all_kinds_fixture_custom(false, Some((kind, direction)), false);
        let relation = targets
            .iter()
            .find(|(target, _, _)| target.kind == ObjectKind::Relationship)
            .unwrap()
            .0
            .clone();
        let mut ctx = context(&fixture, grant(), options()).unwrap();
        assert!(matches!(
            fixture
                .db
                .decide_contradiction_relation_with_security_context(&mut ctx, &relation.id),
            Ok(QueryRelationshipDecision::Denied)
        ));
    }
    let (fixture, targets) =
        all_kinds_fixture_custom(false, Some(("contradiction", "outgoing")), false);
    let relation = targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Relationship)
        .unwrap()
        .0
        .clone();
    let mut ctx = context(&fixture, grant(), options()).unwrap();
    let result = fixture
        .db
        .contradiction_relation_with_security_context(&mut ctx, &relation.id)
        .unwrap();
    assert_eq!(result.value(&fixture.db).unwrap().id, relation.id);
}

#[test]
fn plain_relationship_target_cannot_bypass_endpoint_authorization() {
    let (fixture, targets) = all_kinds_fixture();
    let relation = targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Relationship)
        .unwrap()
        .0
        .clone();
    let mut ctx = context(&fixture, grant(), options()).unwrap();
    assert!(matches!(
        fixture
            .db
            .decide_query_object_fields(&mut ctx, &relation, &["id"]),
        Ok(QueryObjectAuthorizationDecision::Denied)
    ));
    assert!(matches!(
        fixture
            .db
            .authorize_query_object_fields(&mut ctx, &relation, &["id"]),
        Err(Error::Forbidden)
    ));
    let remaining = ctx.work.remaining_candidates();
    ctx.work.consume_candidates(remaining).unwrap();
    assert!(matches!(
        fixture
            .db
            .decide_query_object_fields(&mut ctx, &relation, &["id"]),
        Err(Error::Backpressure { ref code, .. }) if code == "SECURITY_QUERY_BUDGET"
    ));
}

#[test]
fn persistent_contradiction_requires_one_governed_three_party_read() {
    let (fixture, targets) = all_kinds_fixture();
    let relation = targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Relationship)
        .unwrap()
        .0
        .clone();
    let mut ctx = context(&fixture, grant(), options()).unwrap();
    let result = fixture
        .db
        .contradiction_relation_with_security_context(&mut ctx, &relation.id)
        .unwrap();
    assert_eq!(result.value(&fixture.db).unwrap().id, relation.id);
    assert!(matches!(
        fixture
            .db
            .contradiction_relation("tenant-a", &relation.id, None),
        Err(Error::Forbidden)
    ));
    let relation_value = result.value(&fixture.db).unwrap();
    let page = ContradictionPageRequest {
        claim_id: relation_value.left_claim_id.clone(),
        snapshot_seq: None,
        include_resolved: true,
        after: None,
        max_rows: 10,
        max_materialized_bytes: 1024 * 1024,
        deadline_ms: 30_000,
    };
    assert!(matches!(
        fixture.db.contradictions_for_claim("tenant-a", &page),
        Err(Error::Forbidden)
    ));
}

#[test]
fn persistent_contradiction_requires_relation_and_both_actual_endpoints() {
    let (fixture, targets) = all_kinds_fixture();
    let relation = targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Relationship)
        .unwrap()
        .0
        .clone();
    let relation_value =
        fixture.db.state.read().unwrap().knowledge.contradictions[&relation.id].clone();
    let three = [
        relation.clone(),
        ObjectLabelTarget {
            kind: ObjectKind::Claim,
            id: relation_value.left_claim_id.clone(),
        },
        ObjectLabelTarget {
            kind: ObjectKind::Claim,
            id: relation_value.right_claim_id.clone(),
        },
    ];
    for omitted in 0..3 {
        let mut restricted = grant();
        let mut allowed = three
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != omitted)
            .map(|(_, target)| target.clone())
            .collect::<Vec<_>>();
        allowed.sort();
        restricted.targets = Some(allowed);
        let mut ctx = context(&fixture, restricted, options()).unwrap();
        let before = ctx.work.remaining_candidates();
        assert!(matches!(
            fixture
                .db
                .decide_contradiction_relation_with_security_context(&mut ctx, &relation.id),
            Ok(QueryRelationshipDecision::Denied)
        ));
        assert!(ctx.work.remaining_candidates() < before);
    }
    let mut allowed = three.to_vec();
    allowed.sort();
    let mut restricted = grant();
    restricted.targets = Some(allowed);
    let mut ctx = context(&fixture, restricted, options()).unwrap();
    assert_eq!(
        fixture
            .db
            .contradiction_relation_with_security_context(&mut ctx, &relation.id)
            .unwrap()
            .value(&fixture.db)
            .unwrap()
            .id,
        relation.id
    );
}

#[test]
fn persistent_contradiction_respects_history_budget_and_live_witness() {
    let (fixture, targets) = all_kinds_fixture();
    let (relation, _, relation_commit) = targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Relationship)
        .cloned()
        .unwrap();
    let mut historical = options();
    historical.snapshot_seq = Some(relation_commit);
    let mut ctx = context(&fixture, grant(), historical).unwrap();
    let result = fixture
        .db
        .contradiction_relation_with_security_context(&mut ctx, &relation.id)
        .unwrap();
    assert_eq!(
        result.value(&fixture.db).unwrap().system_from,
        relation_commit
    );

    let backup = fixture._root.path().join("relationship-foreign");
    fixture.db.backup(&backup).unwrap();
    let foreign = Database::open(test_config::bounded_database_fixture(&backup)).unwrap();
    assert!(result.value(&foreign).is_err());

    let mut exhausted = context(&fixture, grant(), options()).unwrap();
    let remaining = exhausted.work.remaining_candidates();
    exhausted.work.consume_candidates(remaining).unwrap();
    assert!(matches!(
        fixture
            .db
            .contradiction_relation_with_security_context(&mut exhausted, &relation.id),
        Err(Error::Backpressure { .. })
    ));

    assert!(fixture.issuer.invalidate());
    assert!(result.value(&fixture.db).is_err());
}

#[test]
fn resolved_persistent_relationship_returns_open_version_at_old_snapshot() {
    let (fixture, targets) = all_kinds_fixture_custom(false, None, true);
    let (relation, _, opened_commit) = targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Relationship)
        .cloned()
        .unwrap();
    let current = fixture.db.state.read().unwrap().knowledge.contradictions[&relation.id].clone();
    assert_eq!(current.status, ContradictionStatus::Resolved);
    let mut historical = options();
    historical.snapshot_seq = Some(opened_commit);
    let mut ctx = context(&fixture, grant(), historical).unwrap();
    let old = fixture
        .db
        .contradiction_relation_with_security_context(&mut ctx, &relation.id)
        .unwrap();
    assert_eq!(
        old.value(&fixture.db).unwrap().status,
        ContradictionStatus::Open
    );
    assert_eq!(
        old.value(&fixture.db).unwrap().system_to,
        Some(current.system_from)
    );
    let mut current_ctx = context(&fixture, grant(), options()).unwrap();
    let latest = fixture
        .db
        .contradiction_relation_with_security_context(&mut current_ctx, &relation.id)
        .unwrap();
    assert_eq!(
        latest.value(&fixture.db).unwrap().status,
        ContradictionStatus::Resolved
    );
}

#[test]
fn persistent_relationship_detects_authority_endpoint_identity_drift() {
    let (fixture, targets) = all_kinds_fixture();
    let (relation, _, opened_commit) = targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Relationship)
        .unwrap()
        .clone();
    {
        let mut state = fixture.db.state.write().unwrap();
        let version = state
            .knowledge
            .contradiction_versions
            .iter_mut()
            .find(|version| version.id == relation.id)
            .unwrap();
        version.right_claim_id = "claim:drift".into();
        state
            .knowledge
            .contradictions
            .get_mut(&relation.id)
            .unwrap()
            .right_claim_id = "claim:drift".into();
    }
    let mut ctx = context(&fixture, grant(), options()).unwrap();
    assert!(matches!(
        fixture
            .db
            .decide_contradiction_relation_with_security_context(&mut ctx, &relation.id),
        Err(Error::Corruption { .. })
    ));
    let mut historical = options();
    historical.snapshot_seq = Some(opened_commit);
    let mut ctx = context(&fixture, grant(), historical).unwrap();
    assert!(matches!(
        fixture
            .db
            .decide_contradiction_relation_with_security_context(&mut ctx, &relation.id),
        Err(Error::Corruption { .. })
    ));
}

#[test]
fn current_head_relationship_candidate_cost_ignores_unrelated_history() {
    let (fixture, targets) = all_kinds_fixture();
    let (relation, _, opened_commit) = targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Relationship)
        .cloned()
        .unwrap();
    let mut current = context(&fixture, grant(), options()).unwrap();
    let mut historical_options = options();
    historical_options.snapshot_seq = Some(opened_commit);
    let mut historical = context(&fixture, grant(), historical_options).unwrap();
    for ctx in [&mut current, &mut historical] {
        let remaining = ctx.work.remaining_candidates();
        assert!(remaining > 256);
        ctx.work.consume_candidates(remaining - 256).unwrap();
    }
    // Synthetic unrelated replay history exercises both WAL-derived directories.
    {
        let mut state = fixture.db.state.write().unwrap();
        let unrelated_relation = state.knowledge.contradiction_versions[0].clone();
        let unrelated_claim = state.knowledge.claim_versions[0].clone();
        let admission = state
            .knowledge
            .reserve_history_admission(2 * 1024)
            .unwrap()
            .unwrap();
        state
            .knowledge
            .install_history_admission(admission)
            .unwrap();
        for index in 0..1024 {
            let mut relation = unrelated_relation.clone();
            relation.tenant_id = format!("unrelated-{index}");
            state
                .knowledge
                .append_contradiction_version(relation)
                .unwrap();
            let mut claim = unrelated_claim.clone();
            claim.tenant_id = format!("unrelated-{index}");
            state.knowledge.append_claim_version(claim).unwrap();
        }
    }
    let result = fixture
        .db
        .contradiction_relation_with_security_context(&mut current, &relation.id)
        .unwrap();
    assert_eq!(result.value(&fixture.db).unwrap().id, relation.id);
    let result = fixture
        .db
        .contradiction_relation_with_security_context(&mut historical, &relation.id)
        .unwrap();
    assert_eq!(result.value(&fixture.db).unwrap().id, relation.id);
}

#[test]
fn history_directory_rejects_duplicate_and_overlapping_versions() {
    let (fixture, targets) = all_kinds_fixture();
    let relation_id = &targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Relationship)
        .unwrap()
        .0
        .id;
    let mut state = fixture.db.state.write().unwrap();
    let relation = state.knowledge.contradictions[relation_id].clone();
    let claim = state.knowledge.claims[&relation.left_claim_id].clone();
    let relation_count = state.knowledge.contradiction_versions.len();
    let claim_count = state.knowledge.claim_versions.len();
    assert!(matches!(
        state
            .knowledge
            .append_contradiction_version(relation.clone()),
        Err(Error::Corruption { .. })
    ));
    assert!(matches!(
        state.knowledge.append_claim_version(claim.clone()),
        Err(Error::Corruption { .. })
    ));
    let mut overlapping_relation = relation;
    overlapping_relation.system_from += 1;
    let mut overlapping_claim = claim;
    overlapping_claim.system_from += 1;
    assert!(matches!(
        state
            .knowledge
            .append_contradiction_version(overlapping_relation),
        Err(Error::Corruption { .. })
    ));
    assert!(matches!(
        state.knowledge.append_claim_version(overlapping_claim),
        Err(Error::Corruption { .. })
    ));
    assert_eq!(state.knowledge.contradiction_versions.len(), relation_count);
    assert_eq!(state.knowledge.claim_versions.len(), claim_count);
}

#[test]
fn current_head_relationship_rejects_head_change_between_policy_and_publication() {
    for fields_only in [false, true] {
        let (fixture, targets) = all_kinds_fixture();
        let relation = targets
            .iter()
            .find(|(target, _, _)| target.kind == ObjectKind::Relationship)
            .unwrap()
            .0
            .clone();
        let mut ctx = context(&fixture, grant(), options()).unwrap();
        super::super::relationship::set_after_policy_hook(Box::new(|db| {
            db.state.write().unwrap().commit_seq += 1;
        }));
        if fields_only {
            assert!(matches!(
                fixture
                    .db
                    .authorize_contradiction_relation_fields(&mut ctx, &relation.id, &["id"]),
                Err(Error::Conflict(_))
            ));
        } else {
            assert!(matches!(
                fixture
                    .db
                    .contradiction_relation_with_security_context(&mut ctx, &relation.id),
                Err(Error::Conflict(_))
            ));
        }
    }
}

#[test]
#[ignore = "manual comparative latency report; synthetic unrelated replay history"]
fn current_head_relationship_latency_report() {
    use std::time::Instant;
    let (fixture, targets) = all_kinds_fixture();
    let (relation, _, opened_commit) = targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Relationship)
        .cloned()
        .unwrap();
    let mut current = context(&fixture, grant(), options()).unwrap();
    let mut historical_options = options();
    historical_options.snapshot_seq = Some(opened_commit);
    let mut historical = context(&fixture, grant(), historical_options).unwrap();
    {
        let mut state = fixture.db.state.write().unwrap();
        let unrelated_relation = state.knowledge.contradiction_versions[0].clone();
        let unrelated_claim = state.knowledge.claim_versions[0].clone();
        let admission = state
            .knowledge
            .reserve_history_admission(2 * 2048)
            .unwrap()
            .unwrap();
        state
            .knowledge
            .install_history_admission(admission)
            .unwrap();
        for index in 0..2048 {
            let mut row = unrelated_relation.clone();
            row.tenant_id = format!("unrelated-{index}");
            state.knowledge.append_contradiction_version(row).unwrap();
            let mut row = unrelated_claim.clone();
            row.tenant_id = format!("unrelated-{index}");
            state.knowledge.append_claim_version(row).unwrap();
        }
    }
    let mut current_ns = Vec::new();
    let mut historical_ns = Vec::new();
    for sample in 0..10 {
        let measure = |ctx: &mut SecurityQueryContext, output: &mut Vec<u128>| {
            let start = Instant::now();
            let result = fixture
                .db
                .contradiction_relation_with_security_context(ctx, &relation.id)
                .unwrap();
            std::hint::black_box(result.value(&fixture.db).unwrap().id.as_str());
            output.push(start.elapsed().as_nanos());
        };
        if sample % 2 == 0 {
            measure(&mut current, &mut current_ns);
            measure(&mut historical, &mut historical_ns);
        } else {
            measure(&mut historical, &mut historical_ns);
            measure(&mut current, &mut current_ns);
        }
    }
    current_ns.sort_unstable();
    historical_ns.sort_unstable();
    println!(
        "relationship_current_head_p50_ns={} relationship_historical_directory_p50_ns={} samples=10 unrelated_versions=2048",
        current_ns[5], historical_ns[5]
    );
}

#[test]
fn persistent_relationship_field_receipt_is_exact_and_payload_free() {
    let (fixture, targets) = all_kinds_fixture();
    let relation = targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Relationship)
        .unwrap()
        .0
        .clone();
    let mut ctx = context(&fixture, grant(), options()).unwrap();
    let receipt = fixture
        .db
        .authorize_contradiction_relation_fields(&mut ctx, &relation.id, &["id", "status"])
        .unwrap();
    receipt
        .permits(&fixture.db, &relation.id, &["id", "status"])
        .unwrap();
    assert!(matches!(
        receipt.permits(&fixture.db, &relation.id, &["id"]),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        receipt.permits(&fixture.db, "contradiction:other", &["id", "status"]),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        fixture.db.authorize_contradiction_relation_fields(
            &mut ctx,
            &relation.id,
            &["status", "id"]
        ),
        Err(Error::InvalidInput(_))
    ));
    assert!(!format!("{receipt:?}").contains(&relation.id));
}

#[test]
fn persistent_relationship_result_rechecks_endpoint_revocation() {
    let (fixture, targets) = all_kinds_fixture();
    let relation = targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Relationship)
        .unwrap()
        .0
        .clone();
    let (claim, version, commit) = targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Claim)
        .cloned()
        .unwrap();
    let mut ctx = context(&fixture, grant(), options()).unwrap();
    let result = fixture
        .db
        .contradiction_relation_with_security_context(&mut ctx, &relation.id)
        .unwrap();
    fixture
        .db
        .update_object_labels(
            &ObjectLabelPrincipal::authenticated(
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
            .unwrap(),
            "revoke-relationship-endpoint",
            &ObjectLabelUpdateRequest {
                target: claim,
                expected_object_version: version,
                expected_object_commit: commit,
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
    assert!(result.value(&fixture.db).is_err());
}

#[test]
fn persistent_relationship_survives_checkpoint_backup_and_readonly_restore() {
    let (fixture, targets) = all_kinds_fixture();
    let relation = targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Relationship)
        .unwrap()
        .0
        .clone();
    fixture.db.checkpoint().unwrap();
    let backup = fixture._root.path().join("relationship-restore");
    fixture.db.backup(&backup).unwrap();
    let mut config = test_config::bounded_database_fixture(&backup);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let restored = Database::open(config).unwrap();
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
    let mut ctx = restored
        .security_query_context(principal, authority(), source, options())
        .unwrap();
    let result = restored
        .contradiction_relation_with_security_context(&mut ctx, &relation.id)
        .unwrap();
    assert_eq!(result.value(&restored).unwrap().id, relation.id);
    assert!(result.value(&fixture.db).is_err());
}

#[test]
fn nonrelationship_business_kinds_share_bounded_row_and_field_authorization() {
    let (fixture, targets) = all_kinds_fixture();
    assert_eq!(
        targets
            .iter()
            .map(|(target, _, _)| target.kind)
            .collect::<BTreeSet<_>>()
            .len(),
        11
    );
    let mut context = context(&fixture, grant(), options()).unwrap();
    for (target, _, _) in &targets {
        if target.kind == ObjectKind::Relationship {
            continue;
        }
        let authorization = fixture
            .db
            .authorize_query_object_fields(&mut context, target, &["id"])
            .unwrap();
        authorization.permits(&fixture.db, target, &["id"]).unwrap();
        let debug = format!("{authorization:?}");
        assert!(!debug.contains(&target.id));
        assert!(!debug.contains("reader"));
    }
}

#[test]
fn row_and_allowed_fields_do_not_expand_to_denied_or_different_bindings() {
    let (fixture, targets) = all_kinds_fixture();
    let claim = targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Claim)
        .unwrap()
        .0
        .clone();
    let other = targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Evidence)
        .unwrap()
        .0
        .clone();
    let mut context = context(&fixture, grant(), options()).unwrap();
    let _row = fixture
        .db
        .authorize_query_object_fields(&mut context, &claim, &[])
        .unwrap();
    let authorization = fixture
        .db
        .authorize_query_object_fields(&mut context, &claim, &["id", "text"])
        .unwrap();
    assert!(matches!(
        fixture
            .db
            .authorize_query_object_fields(&mut context, &claim, &["confidence"]),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        authorization.permits(&fixture.db, &claim, &["text"]),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        authorization.permits(&fixture.db, &other, &["id", "text"]),
        Err(Error::Forbidden)
    ));
    authorization
        .permits(&fixture.db, &claim, &["id", "text"])
        .unwrap();
}

#[test]
fn fields_are_canonical_and_every_candidate_uses_the_original_budget() {
    let fixture = fixture();
    let mut ctx = context(&fixture, grant(), options()).unwrap();
    let initial = ctx.work.remaining_candidates();
    assert!(matches!(
        fixture
            .db
            .authorize_query_object_fields(&mut ctx, &target("labeled"), &["text", "id"]),
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(ctx.work.remaining_candidates(), initial);
    assert!(matches!(
        fixture
            .db
            .authorize_query_object_fields(&mut ctx, &target("labeled"), &["id", "id"]),
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(ctx.work.remaining_candidates(), initial);
    let owned = (0..65).map(|i| format!("field-{i:02}")).collect::<Vec<_>>();
    let excessive = owned.iter().map(String::as_str).collect::<Vec<_>>();
    assert!(matches!(
        fixture
            .db
            .authorize_query_object_fields(&mut ctx, &target("labeled"), &excessive),
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(ctx.work.remaining_candidates(), initial);

    let mut restricted = grant();
    restricted.targets = Some(vec![target("unlabeled")]);
    let mut restricted_ctx = context(&fixture, restricted, options()).unwrap();
    let before = restricted_ctx.work.remaining_candidates();
    assert!(matches!(
        fixture
            .db
            .authorize_query_object_fields(&mut restricted_ctx, &target("labeled"), &["id"]),
        Err(Error::Forbidden)
    ));
    assert_eq!(restricted_ctx.work.remaining_candidates(), before - 1);
}

#[test]
fn security_change_and_foreign_database_invalidate_existing_authorization() {
    let (fixture, targets) = all_kinds_fixture();
    let (claim, version, commit) = targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Claim)
        .cloned()
        .unwrap();
    let mut context = context(&fixture, grant(), options()).unwrap();
    let authorization = fixture
        .db
        .authorize_query_object_fields(&mut context, &claim, &["id"])
        .unwrap();

    let backup = fixture._root.path().join("query-object-other");
    fixture.db.backup(&backup).unwrap();
    let other = Database::open(test_config::bounded_database_fixture(&backup)).unwrap();
    assert!(authorization.permits(&other, &claim, &["id"]).is_err());

    fixture
        .db
        .update_object_labels(
            &ObjectLabelPrincipal::authenticated(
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
            .unwrap(),
            "query-object-revoke",
            &ObjectLabelUpdateRequest {
                target: claim.clone(),
                expected_object_version: version,
                expected_object_commit: commit,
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
    assert!(authorization.permits(&fixture.db, &claim, &["id"]).is_err());
}

#[test]
fn candidate_denial_is_distinct_from_context_failure() {
    let (fixture, targets) = all_kinds_fixture();
    let claim = targets
        .iter()
        .find(|(target, _, _)| target.kind == ObjectKind::Claim)
        .unwrap()
        .0
        .clone();
    let mut context = context(&fixture, grant(), options()).unwrap();
    let before = context.work.remaining_candidates();

    assert!(matches!(
        fixture
            .db
            .decide_query_object_fields(&mut context, &target("unlabeled"), &["id"])
            .unwrap(),
        QueryObjectAuthorizationDecision::Denied
    ));
    assert!(matches!(
        fixture
            .db
            .decide_query_object_fields(&mut context, &claim, &["confidence"])
            .unwrap(),
        QueryObjectAuthorizationDecision::Denied
    ));
    assert!(matches!(
        fixture
            .db
            .decide_query_entire_object(&mut context, &claim)
            .unwrap(),
        QueryObjectAuthorizationDecision::Denied
    ));
    let QueryObjectAuthorizationDecision::Authorized(authorization) = fixture
        .db
        .decide_query_object_fields(&mut context, &claim, &["id"])
        .unwrap()
    else {
        panic!("allowed candidate was denied")
    };
    authorization.permits(&fixture.db, &claim, &["id"]).unwrap();
    let after_decisions = context.work.remaining_candidates();
    assert!(after_decisions <= before - 4);

    let issuer = fixture.issuer.clone();
    object::set_decision_hook(Box::new(move |_| {
        assert!(issuer.invalidate());
    }));
    assert!(matches!(
        fixture
            .db
            .decide_query_object_fields(&mut context, &target("unlabeled"), &["id"]),
        Err(Error::Forbidden)
    ));
    let after_raced_denial = context.work.remaining_candidates();
    assert!(after_raced_denial < after_decisions);
    assert!(matches!(
        fixture
            .db
            .decide_query_object_fields(&mut context, &claim, &["id"]),
        Err(Error::Forbidden)
    ));
    assert_eq!(context.work.remaining_candidates(), after_raced_denial);
}

#[test]
fn entire_object_and_field_receipts_are_not_interchangeable() {
    let fixture = fixture();
    let object = target("labeled");
    let mut context = context(&fixture, grant(), options()).unwrap();
    let whole = fixture
        .db
        .authorize_query_entire_object(&mut context, &object)
        .unwrap();
    whole.permits_entire_object(&fixture.db, &object).unwrap();
    assert!(matches!(
        whole.permits(&fixture.db, &object, &[]),
        Err(Error::Forbidden)
    ));

    let fields = fixture
        .db
        .authorize_query_object_fields(&mut context, &object, &["id"])
        .unwrap();
    fields.permits(&fixture.db, &object, &["id"]).unwrap();
    assert!(matches!(
        fields.permits_entire_object(&fixture.db, &object),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        fixture
            .db
            .decide_query_entire_object(&mut context, &target("unlabeled"))
            .unwrap(),
        QueryObjectAuthorizationDecision::Denied
    ));
}

#[test]
fn query_candidate_decision_and_receipt_are_public_api_types() {
    fn accepts_decision(_: crate::QueryObjectAuthorizationDecision) {}
    fn accepts_receipt(_: crate::AuthorizedQueryObject) {}

    let fixture = fixture();
    let mut context = context(&fixture, grant(), options()).unwrap();
    let decision = fixture
        .db
        .decide_query_object_fields(&mut context, &target("labeled"), &["id"])
        .unwrap();
    match decision {
        crate::QueryObjectAuthorizationDecision::Authorized(receipt) => accepts_receipt(receipt),
        crate::QueryObjectAuthorizationDecision::Denied => panic!("allowed candidate was denied"),
    }
    let decision = fixture
        .db
        .decide_query_object_fields(&mut context, &target("unlabeled"), &["id"])
        .unwrap();
    accepts_decision(decision);
}
