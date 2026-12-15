use super::*;

fn input(value: &str) -> ObservationInput {
    ObservationInput {
        subject: "entity:shared".into(),
        predicate: "state".into(),
        object: TypedValue::String(value.into()),
        valid_from: 0,
        valid_to: Some(1_000),
        confidence: 0.99,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: format!("urn:contradiction:{value}"),
            content_hash: format!("sha256:{value}"),
            locator: "line:1".into(),
            trust: 0.99,
        },
        text: value.into(),
        embedding: vec![1.0, 0.0],
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

pub(in crate::engine) fn create_claim(
    db: &Database,
    ordinal: usize,
    value: &str,
) -> ContradictionClaimRef {
    let response = db
        .ingest("tenant-a", &format!("claim-{ordinal}"), input(value))
        .unwrap();
    ContradictionClaimRef {
        claim_id: response.claim_ids[0].clone(),
        expected_system_from: response.commit_seq,
    }
}

pub(in crate::engine) fn open_request(
    db: &Database,
    first: ContradictionClaimRef,
    second: ContradictionClaimRef,
) -> OpenContradictionRequest {
    let evidence = |claim_id: &str| {
        db.state
            .read()
            .unwrap()
            .knowledge
            .claims
            .get(claim_id)
            .unwrap()
            .evidence_ids[0]
            .clone()
    };
    let first_evidence = evidence(&first.claim_id);
    let second_evidence = evidence(&second.claim_id);
    OpenContradictionRequest {
        claims: [second.clone(), first.clone()],
        evidence_links: vec![
            ContradictionEvidenceLink {
                claim_id: first.claim_id.clone(),
                evidence_id: second_evidence.clone(),
                polarity: ContradictionEvidencePolarity::Refute,
            },
            ContradictionEvidenceLink {
                claim_id: second.claim_id.clone(),
                evidence_id: first_evidence.clone(),
                polarity: ContradictionEvidencePolarity::Refute,
            },
            ContradictionEvidenceLink {
                claim_id: first.claim_id,
                evidence_id: first_evidence,
                polarity: ContradictionEvidencePolarity::Support,
            },
            ContradictionEvidenceLink {
                claim_id: second.claim_id,
                evidence_id: second_evidence,
                polarity: ContradictionEvidencePolarity::Support,
            },
        ],
        expected_relation_system_from: None,
        actor: "reviewer-a".into(),
        reason_code: "VALUE_CONFLICT".into(),
        reason: "independent sources disagree".into(),
    }
}

fn resolution(
    relation: &ContradictionRelation,
    dominant: &str,
    claims: [ContradictionClaimRef; 2],
) -> ResolveContradictionRequest {
    ResolveContradictionRequest {
        expected_relation_system_from: relation.system_from,
        claims,
        resolution: ContradictionResolution {
            kind: ContradictionResolutionKind::DominantClaim,
            dominant_claim_id: Some(dominant.into()),
            resolver: ContradictionResolver {
                kind: ContradictionResolverKind::Reviewer,
                id: "reviewer-a".into(),
                version: None,
            },
            reason_code: "SOURCE_AUTHORITY".into(),
            reason: "preferred authoritative source".into(),
        },
    }
}

fn current_refs(db: &Database, relation: &ContradictionRelation) -> [ContradictionClaimRef; 2] {
    let state = db.state.read().unwrap();
    [&relation.left_claim_id, &relation.right_claim_id].map(|id| {
        let claim = state.knowledge.claims.get(id).unwrap();
        ContradictionClaimRef {
            claim_id: id.clone(),
            expected_system_from: claim.system_from,
        }
    })
}

fn page(db: &Database, claim_id: &str, snapshot: Option<u64>, resolved: bool) -> ContradictionPage {
    db.contradictions_for_claim(
        "tenant-a",
        &ContradictionPageRequest {
            claim_id: claim_id.into(),
            snapshot_seq: snapshot,
            include_resolved: resolved,
            after: None,
            max_rows: 32,
            max_materialized_bytes: 1024 * 1024,
            deadline_ms: 5_000,
        },
    )
    .unwrap()
}

#[test]
fn open_resolve_history_idempotency_and_reopen_are_durable() {
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let db = Database::open(config.clone()).unwrap();
    let first = create_claim(&db, 1, "online");
    let second = create_claim(&db, 2, "offline");
    let request = open_request(&db, first.clone(), second.clone());
    let opened = db
        .open_contradiction("tenant-a", "open-1", &request)
        .unwrap();
    assert_eq!(opened.commit_seq, 3);
    let legacy_open = db.test_management_record(opened.commit_seq).unwrap();
    assert_eq!(legacy_open.format_version, 1);
    assert_eq!(legacy_open.outbox.event_type, "contradiction.opened");
    assert!(legacy_open.outbox.hook.is_none());
    let replay = db
        .open_contradiction("tenant-a", "open-1", &request)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.resource_id, opened.resource_id);
    let relation = db
        .contradiction_relation("tenant-a", &opened.resource_id, None)
        .unwrap();
    assert_eq!(relation.status, ContradictionStatus::Open);
    assert_eq!(page(&db, &first.claim_id, None, false).relations.len(), 1);
    let bundle = db
        .retrieve(
            "tenant-a",
            &RetrievalRequest {
                max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
                query: "online".into(),
                query_vector: vec![1.0, 0.0],
                max_hops: 1,
                max_candidates: 10,
                max_evidence: 10,
                valid_time: Some(1),
                snapshot_seq: None,
                mode: RetrievalMode::Strict,
                ..RetrievalRequest::default()
            },
        )
        .unwrap();
    assert_eq!(bundle.conflict_relations.len(), 1);
    assert_eq!(bundle.conflict_relations[0].id, relation.id);
    assert!(
        db.state
            .read()
            .unwrap()
            .knowledge
            .claims
            .values()
            .all(|claim| claim.status == ClaimStatus::Contested)
    );

    let before = db.metrics().unwrap().commit_seq;
    let blocked = db.transition_claim(
        "tenant-a",
        &first.claim_id,
        "illegal-direct-resolution",
        &ClaimTransitionRequest {
            expected_system_from: 3,
            new_status: ClaimStatus::Verified,
            superseded_by: None,
            actor: "reviewer-a".into(),
            reason: "must resolve relation".into(),
        },
    );
    assert!(matches!(blocked, Err(Error::Conflict(_))));
    assert_eq!(db.metrics().unwrap().commit_seq, before);

    let resolved = db
        .resolve_contradiction(
            "tenant-a",
            &relation.id,
            "resolve-1",
            &resolution(&relation, &first.claim_id, current_refs(&db, &relation)),
        )
        .unwrap();
    assert_eq!(resolved.commit_seq, 4);
    let legacy_resolve = db.test_management_record(resolved.commit_seq).unwrap();
    assert_eq!(legacy_resolve.format_version, 1);
    assert_eq!(legacy_resolve.outbox.event_type, "contradiction.resolved");
    assert!(legacy_resolve.outbox.hook.is_none());
    let current = db
        .contradiction_relation("tenant-a", &relation.id, None)
        .unwrap();
    assert_eq!(current.status, ContradictionStatus::Resolved);
    assert!(page(&db, &first.claim_id, None, false).relations.is_empty());
    assert_eq!(page(&db, &first.claim_id, None, true).relations.len(), 1);
    assert_eq!(
        db.contradiction_relation("tenant-a", &relation.id, Some(3))
            .unwrap()
            .status,
        ContradictionStatus::Open
    );
    let state = db.state.read().unwrap();
    assert_eq!(
        state.knowledge.claims[&first.claim_id].status,
        ClaimStatus::Verified
    );
    assert_eq!(
        state.knowledge.claims[&second.claim_id].status,
        ClaimStatus::Rejected
    );
    drop(state);
    let verified = db
        .verify_answer(
            "tenant-a",
            &VerifyAnswerRequest {
                claims: vec![VerifyClaimInput {
                    subject: "entity:shared".into(),
                    predicate: "state".into(),
                    object: TypedValue::String("offline".into()),
                }],
                valid_time: Some(1),
            },
        )
        .unwrap();
    assert_eq!(verified[0].verdict, "contradicted");
    assert_eq!(
        verified[0].contradiction_relation_ids,
        vec![relation.id.clone()]
    );
    assert_eq!(verified[0].refuting_claim_ids, vec![first.claim_id.clone()]);
    drop(db);

    let reopened = Database::open(config).unwrap();
    assert_eq!(reopened.verify().unwrap().commit_seq, 4);
    assert_eq!(
        reopened
            .contradiction_relation("tenant-a", &relation.id, None)
            .unwrap()
            .status,
        ContradictionStatus::Resolved
    );
}

#[test]
fn contradiction_history_admits_all_three_versions_before_wal() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.history_directory_memory_hard_bytes = Some(2 * 1024);
    let db = Database::open(config.clone()).unwrap();
    let first = create_claim(&db, 1, "online");
    let second = create_claim(&db, 2, "offline");
    let request = open_request(&db, first, second);
    let before = db.metrics().unwrap().commit_seq;
    assert!(matches!(
        db.open_contradiction("tenant-a", "open-after-budget", &request),
        Err(Error::Backpressure { ref code, .. }) if code == "HISTORY_DIRECTORY_MEMORY"
    ));
    assert_eq!(db.metrics().unwrap().commit_seq, before);
    assert!(
        db.state
            .read()
            .unwrap()
            .knowledge
            .contradiction_versions
            .is_empty()
    );
    drop(db);

    config.history_directory_memory_hard_bytes = Some(5 * 1024);
    let db = Database::open(config).unwrap();
    let opened = db
        .open_contradiction("tenant-a", "open-after-budget", &request)
        .unwrap();
    assert!(!opened.idempotent_replay);
    assert_eq!(opened.commit_seq, before + 1);
    assert_eq!(
        db.state
            .read()
            .unwrap()
            .knowledge
            .contradiction_versions
            .len(),
        1
    );
}

#[test]
fn indexed_relation_predecessor_rejects_old_start_and_unindexed_vector() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let first = create_claim(&db, 1, "online");
    let second = create_claim(&db, 2, "offline");
    let request = open_request(&db, first, second);
    db.open_contradiction("tenant-a", "open-indexed", &request)
        .unwrap();
    let mut state = db.state.write().unwrap();
    let current = state
        .knowledge
        .contradictions
        .values()
        .next()
        .unwrap()
        .clone();
    let ordinal = state
        .knowledge
        .open_contradiction_ordinal("tenant-a", &current.id, Some(current.system_from))
        .unwrap()
        .unwrap();
    assert_eq!(
        state.knowledge.contradiction_versions[ordinal].id,
        current.id
    );
    assert!(
        state
            .knowledge
            .open_contradiction_ordinal("tenant-a", &current.id, None)
            .is_err()
    );
    assert!(
        state
            .knowledge
            .open_contradiction_ordinal("tenant-a", &current.id, Some(current.system_from + 1))
            .is_err()
    );
    let current_id = current.id.clone();
    let current_from = current.system_from;
    let mut forged = current;
    forged.id = "unindexed".into();
    forged.system_to = Some(10);
    state.knowledge.contradiction_versions.push(forged);
    assert!(matches!(
        state
            .knowledge
            .open_contradiction_ordinal("tenant-a", &current_id, Some(current_from)),
        Err(Error::Corruption { .. })
    ));
}

#[test]
fn resolving_one_of_multiple_open_relations_keeps_shared_claim_contested() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let first = create_claim(&db, 1, "one");
    let second = create_claim(&db, 2, "two");
    let third = create_claim(&db, 3, "three");
    let first_relation = db
        .open_contradiction(
            "tenant-a",
            "open-first",
            &open_request(&db, first.clone(), second.clone()),
        )
        .unwrap();
    let shared = db.state.read().unwrap().knowledge.claims[&first.claim_id].clone();
    let first_current = ContradictionClaimRef {
        claim_id: first.claim_id.clone(),
        expected_system_from: shared.system_from,
    };
    let second_relation = db
        .open_contradiction(
            "tenant-a",
            "open-second",
            &open_request(&db, first_current, third.clone()),
        )
        .unwrap();
    let first_relation = db
        .contradiction_relation("tenant-a", &first_relation.resource_id, None)
        .unwrap();
    db.resolve_contradiction(
        "tenant-a",
        &first_relation.id,
        "resolve-first",
        &resolution(
            &first_relation,
            &first.claim_id,
            current_refs(&db, &first_relation),
        ),
    )
    .unwrap();
    let state = db.state.read().unwrap();
    assert_eq!(
        state.knowledge.claims[&first.claim_id].status,
        ClaimStatus::Contested
    );
    assert_eq!(
        state.knowledge.claims[&second.claim_id].status,
        ClaimStatus::Rejected
    );
    drop(state);

    let second_relation = db
        .contradiction_relation("tenant-a", &second_relation.resource_id, None)
        .unwrap();
    db.resolve_contradiction(
        "tenant-a",
        &second_relation.id,
        "resolve-second",
        &resolution(
            &second_relation,
            &first.claim_id,
            current_refs(&db, &second_relation),
        ),
    )
    .unwrap();
    let state = db.state.read().unwrap();
    assert_eq!(
        state.knowledge.claims[&first.claim_id].status,
        ClaimStatus::Verified
    );
    assert_eq!(
        state.knowledge.claims[&third.claim_id].status,
        ClaimStatus::Rejected
    );
}

#[test]
fn page_continuation_is_endpoint_bounded_and_does_not_repeat_relations() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let first = create_claim(&db, 1, "one");
    let second = create_claim(&db, 2, "two");
    let third = create_claim(&db, 3, "three");
    db.open_contradiction(
        "tenant-a",
        "page-first",
        &open_request(&db, first.clone(), second),
    )
    .unwrap();
    let shared = db.state.read().unwrap().knowledge.claims[&first.claim_id].clone();
    db.open_contradiction(
        "tenant-a",
        "page-second",
        &open_request(
            &db,
            ContradictionClaimRef {
                claim_id: first.claim_id.clone(),
                expected_system_from: shared.system_from,
            },
            third,
        ),
    )
    .unwrap();

    let request = |after| ContradictionPageRequest {
        claim_id: first.claim_id.clone(),
        snapshot_seq: None,
        include_resolved: false,
        after,
        max_rows: 1,
        max_materialized_bytes: 1024 * 1024,
        deadline_ms: 5_000,
    };
    let retained_before = db.resource_governor.retained_memory().usage().used;
    let first_page = db
        .contradictions_for_claim("tenant-a", &request(None))
        .unwrap();
    assert_eq!(first_page.relations.len(), 1);
    assert!(
        db.resource_governor.retained_memory().usage().used > retained_before,
        "the response must retain its complete page reservation"
    );
    assert!(first_page.read.operation.resident_calls + first_page.read.operation.source_calls <= 3);
    let second_page = db
        .contradictions_for_claim("tenant-a", &request(first_page.next_after.clone()))
        .unwrap();
    assert_eq!(second_page.relations.len(), 1);
    assert_ne!(first_page.relations[0].id, second_page.relations[0].id);
    assert!(
        second_page.read.operation.resident_calls + second_page.read.operation.source_calls <= 3
    );

    let outside = db.contradictions_for_claim(
        "tenant-a",
        &ContradictionPageRequest {
            after: Some("resource:outside-range".into()),
            ..request(None)
        },
    );
    assert!(matches!(outside, Err(Error::InvalidInput(_))));
    drop(first_page);
    drop(second_page);
    assert_eq!(
        db.resource_governor.retained_memory().usage().used,
        retained_before
    );
}

#[test]
fn invalid_links_cas_reopen_policy_resolution_and_backup_are_fail_closed() {
    let source = tempfile::tempdir().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("contradiction-backup");
    let db = Database::open(DatabaseConfig::new(source.path())).unwrap();
    let first = create_claim(&db, 1, "one");
    let second = create_claim(&db, 2, "two");
    let mut invalid = open_request(&db, first.clone(), second.clone());
    let peer_evidence = invalid
        .evidence_links
        .iter()
        .find(|link| {
            link.claim_id == second.claim_id
                && link.polarity == ContradictionEvidencePolarity::Support
        })
        .unwrap()
        .evidence_id
        .clone();
    invalid
        .evidence_links
        .iter_mut()
        .find(|link| {
            link.claim_id == first.claim_id
                && link.polarity == ContradictionEvidencePolarity::Support
        })
        .unwrap()
        .evidence_id = peer_evidence;
    assert!(matches!(
        db.open_contradiction("tenant-a", "invalid-links", &invalid),
        Err(Error::Conflict(_))
    ));
    assert_eq!(db.metrics().unwrap().commit_seq, 2);

    let valid = open_request(&db, first.clone(), second.clone());
    let mut forged = {
        let state = db.state.read().unwrap();
        contradiction::prepare_open_contradiction(
            &state,
            "tenant-a",
            "forged-envelope",
            &valid,
            hook_rules::ManagementEventAdmission {
                committed_at: now_millis(),
                event: None,
            },
        )
        .unwrap()
    };
    forged.audit.outcome = "forged".into();
    assert!(matches!(
        contradiction::validate_durable_envelope(&forged),
        Err(Error::Corruption { .. })
    ));
    assert_eq!(db.metrics().unwrap().commit_seq, 2);

    let opened = db
        .open_contradiction("tenant-a", "context-open", &valid)
        .unwrap();
    let relation = db
        .contradiction_relation("tenant-a", &opened.resource_id, None)
        .unwrap();
    let context = ContradictionResolution {
        kind: ContradictionResolutionKind::ContextDependent,
        dominant_claim_id: None,
        resolver: ContradictionResolver {
            kind: ContradictionResolverKind::Reviewer,
            id: "reviewer-a".into(),
            version: None,
        },
        reason_code: "CONTEXT_SPLIT".into(),
        reason: "both values apply in distinct contexts".into(),
    };
    let stale = db.resolve_contradiction(
        "tenant-a",
        &relation.id,
        "stale-resolution",
        &ResolveContradictionRequest {
            expected_relation_system_from: relation.system_from - 1,
            claims: current_refs(&db, &relation),
            resolution: context.clone(),
        },
    );
    assert!(matches!(stale, Err(Error::Conflict(_))));
    assert_eq!(db.metrics().unwrap().commit_seq, 3);
    db.resolve_contradiction(
        "tenant-a",
        &relation.id,
        "context-resolution",
        &ResolveContradictionRequest {
            expected_relation_system_from: relation.system_from,
            claims: current_refs(&db, &relation),
            resolution: context,
        },
    )
    .unwrap();
    assert!(
        db.state
            .read()
            .unwrap()
            .knowledge
            .claims
            .values()
            .all(|claim| claim.status == ClaimStatus::Verified)
    );

    let resolved = db
        .contradiction_relation("tenant-a", &relation.id, None)
        .unwrap();
    let mut reopen = open_request(
        &db,
        current_refs(&db, &resolved)[0].clone(),
        current_refs(&db, &resolved)[1].clone(),
    );
    reopen.expected_relation_system_from = Some(resolved.system_from);
    db.open_contradiction("tenant-a", "reopen", &reopen)
        .unwrap();
    let reopened = db
        .contradiction_relation("tenant-a", &relation.id, None)
        .unwrap();
    assert_eq!(reopened.status, ContradictionStatus::Open);
    assert_eq!(reopened.created_commit_seq, relation.created_commit_seq);
    assert!(reopened.opened_commit_seq > relation.opened_commit_seq);

    db.resolve_contradiction(
        "tenant-a",
        &relation.id,
        "false-positive-resolution",
        &ResolveContradictionRequest {
            expected_relation_system_from: reopened.system_from,
            claims: current_refs(&db, &reopened),
            resolution: ContradictionResolution {
                kind: ContradictionResolutionKind::FalsePositive,
                dominant_claim_id: None,
                resolver: ContradictionResolver {
                    kind: ContradictionResolverKind::Policy,
                    id: "context-policy".into(),
                    version: Some("v1".into()),
                },
                reason_code: "NORMALIZATION_FALSE_POSITIVE".into(),
                reason: "policy established semantic equivalence".into(),
            },
        },
    )
    .unwrap();
    let manifest = db.backup(&backup).unwrap();
    assert_eq!(manifest.commit_seq, 6);
    drop(db);

    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    assert_eq!(restored.verify().unwrap().commit_seq, 6);
    assert_eq!(
        restored
            .contradiction_relation("tenant-a", &relation.id, None)
            .unwrap()
            .resolution
            .unwrap()
            .kind,
        ContradictionResolutionKind::FalsePositive
    );
    assert_eq!(
        page(&restored, &first.claim_id, None, true).relations.len(),
        1
    );
}
