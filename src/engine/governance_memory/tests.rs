use super::*;

fn refs() -> [ContradictionClaimRef; 2] {
    ["a", "b"].map(|id| ContradictionClaimRef {
        claim_id: id.into(),
        expected_system_from: 1,
    })
}
fn resolution() -> ContradictionResolution {
    ContradictionResolution {
        kind: ContradictionResolutionKind::ContextDependent,
        dominant_claim_id: None,
        resolver: ContradictionResolver {
            kind: ContradictionResolverKind::Policy,
            id: "reviewer".into(),
            version: Some("1".into()),
        },
        reason_code: "CONTEXT_SPLIT".into(),
        reason: "small new resolution".into(),
    }
}
fn old_relation() -> ContradictionRelation {
    let mut relation = ContradictionRelation {
        id: contradiction::format::relation_id("tenant-a", "a", "b"),
        tenant_id: "tenant-a".into(),
        left_claim_id: "a".into(),
        right_claim_id: "b".into(),
        status: ContradictionStatus::Open,
        evidence_links: (0..64)
            .map(|i| ContradictionEvidenceLink {
                claim_id: if i % 2 == 0 { "a".into() } else { "b".into() },
                evidence_id: format!("e{i:03}{}", "e".repeat(4000)),
                polarity: if i == 63 {
                    ContradictionEvidencePolarity::Refute
                } else {
                    ContradictionEvidencePolarity::Support
                },
            })
            .collect(),
        reason_code: "VALUE_CONFLICT".into(),
        reason: "r".repeat(4096),
        created_commit_seq: 1,
        opened_commit_seq: 1,
        system_from: 1,
        system_to: None,
        resolution: None,
        resolved_commit_seq: None,
    };
    relation.evidence_links.sort();
    contradiction::validation::validate_relation(&relation, false).unwrap();
    relation
}

fn check_limits<'a>(state: &State, input: impl Fn() -> Input<'a>, key_bytes: usize) -> usize {
    let probe = SharedMemoryBudget::new(64 * 1024 * 1024);
    let owner = reserve(&probe, state, "tenant-a", key_bytes, input()).unwrap();
    let bytes = owner.bytes();
    drop(owner);
    assert_eq!(probe.usage().used, 0);
    let parent = SharedMemoryBudget::new(bytes);
    assert!(
        matches!(reserve(&parent.child(bytes - 1), state, "tenant-a", key_bytes, input()), Err(Error::Backpressure { ref code, .. }) if code == "GOVERNANCE_PLANNING_MEMORY")
    );
    assert_eq!(parent.usage().used, 0);
    let exact = parent.child(bytes);
    let held = parent.reserve(1).unwrap();
    assert!(matches!(
        reserve(&exact, state, "tenant-a", key_bytes, input()),
        Err(Error::Backpressure { .. })
    ));
    drop(held);
    let owner = reserve(&exact, state, "tenant-a", key_bytes, input()).unwrap();
    assert_eq!(exact.usage().used, bytes);
    assert_eq!(parent.usage().used, bytes);
    assert!(parent.reserve(1).is_err());
    drop(owner);
    assert_eq!(parent.usage().used, 0);
    bytes
}

#[test]
fn governance_actual_shapes_admit_exact_short_and_parent_pressure_in_the_same_lineage() {
    let state = State::default();
    let claim = ClaimTransitionRequest {
        expected_system_from: 1,
        new_status: ClaimStatus::Contested,
        superseded_by: None,
        actor: "a".repeat(8192),
        reason: "İ".repeat(8192),
    };
    assert!(check_limits(&state, || Input::Claim("a", &claim), 512) > 64 * 1024);
    let batch = ClaimBatchTransitionRequest {
        items: (0..64)
            .map(|i| ClaimBatchTransitionItem {
                claim_id: format!("c{i:03}{}", "\t".repeat(4000)),
                expected_system_from: 1,
            })
            .collect(),
        new_status: ClaimStatus::Rejected,
        actor: "reviewer".into(),
        reason: "İ".repeat(1024),
    };
    assert!(check_limits(&state, || Input::Batch(&batch), 512) > 1024 * 1024);
    let old = old_relation();
    let open = OpenContradictionRequest {
        claims: refs(),
        evidence_links: old.evidence_links.clone(),
        expected_relation_system_from: None,
        actor: "reviewer".into(),
        reason_code: "VALUE_CONFLICT".into(),
        reason: "r".repeat(4096),
    };
    assert!(check_limits(&state, || Input::Open(&open), 512) > 512 * 1024);
    let expiry: Vec<_> = (0..256)
        .map(|i| ObservationExpiryTransition {
            observation_id: format!("o{i:03}{}", "\t".repeat(4000)),
            expected_commit_seq: 1,
            expected_status: ObservationStatus::ReviewRequired,
            expected_expires_at: 1,
            expected_policy_version: 1,
        })
        .collect();
    assert!(
        check_limits(&state, || Input::Expiry(1, &expiry), expiry_key_bytes()) > 4 * 1024 * 1024
    );
}

#[test]
fn governance_resolve_and_reopen_price_the_actual_large_predecessor_without_foreign_tenant_leaks() {
    let mut state = State::default();
    let old = old_relation();
    let id = old.id.clone();
    let resolve = ResolveContradictionRequest {
        expected_relation_system_from: 1,
        claims: refs(),
        resolution: resolution(),
    };
    let open = OpenContradictionRequest {
        claims: refs(),
        evidence_links: vec![
            ContradictionEvidenceLink {
                claim_id: "a".into(),
                evidence_id: "e-a".into(),
                polarity: ContradictionEvidencePolarity::Support,
            },
            ContradictionEvidenceLink {
                claim_id: "b".into(),
                evidence_id: "e-b".into(),
                polarity: ContradictionEvidencePolarity::Support,
            },
            ContradictionEvidenceLink {
                claim_id: "a".into(),
                evidence_id: "e-b".into(),
                polarity: ContradictionEvidencePolarity::Refute,
            },
        ],
        expected_relation_system_from: Some(1),
        actor: "reviewer".into(),
        reason_code: "VALUE_CONFLICT".into(),
        reason: "small new reason".into(),
    };
    let absent = check_limits(&state, || Input::Resolve(&id, &resolve), 8);
    let absent_open = check_limits(&state, || Input::Open(&open), 8);
    state.knowledge.contradictions.insert(id.clone(), old);
    let present = check_limits(&state, || Input::Resolve(&id, &resolve), 8);
    assert!(present > absent + 512 * 1024);
    let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let foreign = reserve(
        &memory,
        &state,
        "tenant-b",
        8,
        Input::Resolve(&id, &resolve),
    )
    .unwrap();
    assert_eq!(foreign.bytes(), absent);
    assert!(matches!(
        contradiction::prepare_resolve_contradiction(
            &state,
            "tenant-b",
            &id,
            "key",
            &resolve,
            hook_rules::ManagementEventAdmission {
                committed_at: now_millis(),
                event: None
            }
        ),
        Err(Error::NotFound)
    ));
    drop(foreign);
    assert_eq!(memory.usage().used, 0);
    let previous = state.knowledge.contradictions.get_mut(&id).unwrap();
    previous.status = ContradictionStatus::Resolved;
    previous.resolution = Some(resolution());
    previous.resolved_commit_seq = Some(1);
    let present_open = check_limits(&state, || Input::Open(&open), 8);
    assert!(present_open > absent_open + 256 * 1024);
}

#[test]
fn governance_original_builder_unicode_copies_errors_and_unwind_are_funded_and_refunded() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let created = db
        .ingest("tenant-a", "source", crate::engine::tests::input())
        .unwrap();
    let state = db.state.read().unwrap();
    let request = ClaimTransitionRequest {
        expected_system_from: created.commit_seq,
        new_status: ClaimStatus::Contested,
        superseded_by: None,
        actor: "reviewer".into(),
        reason: "İ".repeat(8192),
    };
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let owner = reserve(
        &memory,
        &state,
        "tenant-a",
        8,
        Input::Claim(&created.claim_ids[0], &request),
    )
    .unwrap();
    let bytes = owner.bytes();
    let record = knowledge::prepare_claim_transition(
        &state,
        "tenant-a",
        &created.claim_ids[0],
        "unicode",
        &request,
        hook_rules::ManagementEventAdmission {
            committed_at: now_millis(),
            event: None,
        },
    )
    .unwrap();
    assert_eq!(
        record.audit.outcome,
        format!("contested:{}", request.reason.to_lowercase())
    );
    let ManagementOperation::ClaimTransition { reason, .. } = &record.operation else {
        unreachable!()
    };
    assert!(bytes >= reason.capacity() + record.audit.outcome.capacity());
    let owned = OwnedGovernanceRecord::new(record, Deadline::after(Duration::from_secs(30)), owner);
    assert_eq!(memory.usage().used, bytes);
    drop(owned);
    assert_eq!(memory.usage().used, 0);
    let mut stale = request.clone();
    stale.expected_system_from = 0;
    {
        let _owner = reserve(
            &memory,
            &state,
            "tenant-a",
            8,
            Input::Claim(&created.claim_ids[0], &stale),
        )
        .unwrap();
        assert!(matches!(
            knowledge::prepare_claim_transition(
                &state,
                "tenant-a",
                &created.claim_ids[0],
                "stale",
                &stale,
                hook_rules::ManagementEventAdmission {
                    committed_at: now_millis(),
                    event: None
                }
            ),
            Err(Error::Conflict(_))
        ));
    }
    assert_eq!(memory.usage().used, 0);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _owner = reserve(
                &memory,
                &state,
                "tenant-a",
                8,
                Input::Claim(&created.claim_ids[0], &request),
            )
            .unwrap();
            panic!("governance builder unwind");
        }))
        .is_err()
    );
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn governance_initial_replay_admits_actual_cached_metadata_and_keeps_original_identity_rules() {
    let mut state = State::default();
    state.delivery.audits.push(AuditEvent {
        id: "t".repeat(32768),
        tenant_id: "tenant-a".into(),
        action: "claim.batch_transition".into(),
        subject: "operator".into(),
        object_ids: Vec::new(),
        outcome: "committed".into(),
        timestamp: 1,
        commit_seq: 9,
        hook: None,
    });
    state.knowledge.management_idempotency.insert(
        ("tenant-a".into(), "shared-key".into()),
        ManagementResponse {
            commit_seq: 9,
            resource_id: "r".repeat(65536),
            trace_id: "t".repeat(32768),
            idempotent_replay: false,
        },
    );
    let short = SharedMemoryBudget::new(1024);
    assert!(matches!(
        replay(&short, &state, "tenant-a", "shared-key"),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(short.usage().used, 0);
    assert!(
        !state
            .knowledge
            .management_idempotency
            .values()
            .next()
            .unwrap()
            .idempotent_replay
    );
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let response = replay(&memory, &state, "tenant-a", "shared-key")
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            response.commit_seq,
            response.resource_id.len(),
            response.trace_id.len()
        ),
        (9, 65536, 32768)
    );
    assert!(response.idempotent_replay);
    assert!(matches!(
        replay(
            &memory,
            &state,
            "tenant-a",
            observation_quarantine::internal_idempotency_prefix()
        ),
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(memory.usage().used, 0);
}
