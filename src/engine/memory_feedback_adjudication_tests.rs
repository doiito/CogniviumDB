use super::*;

fn memory(id: &str) -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some(id.into()),
        kind: MemoryKind::Episodic,
        agent_id: "agent-a".into(),
        content: serde_json::json!({"source": id}),
        text: format!("source {id}"),
        source_digest: Some("sha256:12345678".into()),
        provenance_ids: Vec::new(),
        event_time: Some(100),
        expires_at: None,
        expected_version: None,
    }
}

fn target(id: &str) -> MemoryFeedbackTarget {
    MemoryFeedbackTarget::Memory {
        memory_id: id.into(),
        version: 1,
    }
}

fn feedback(id: &str, signal: MemoryFeedbackSignal) -> MemoryFeedbackWriteRequest {
    MemoryFeedbackWriteRequest {
        target: target(id),
        actor_kind: MemoryFeedbackActorKind::User,
        signal,
        reason: "explicit task feedback".into(),
        evidence_ids: Vec::new(),
        execution_receipt_id: None,
    }
}

fn adjudication(
    disposition: MemoryFeedbackDisposition,
    revision: u64,
    commit_seq: u64,
) -> MemoryFeedbackAdjudicationRequest {
    MemoryFeedbackAdjudicationRequest {
        disposition,
        expected_revision: revision,
        expected_revision_commit_seq: commit_seq,
        reason: "independent governance review".into(),
        evidence_ids: Vec::new(),
        deadline_ms: 5_000,
    }
}

fn evidence(db: &Database, tenant: &str, key: &str) -> String {
    let response = db
        .ingest(
            tenant,
            key,
            ObservationInput {
                subject: format!("urn:{tenant}:adjudication"),
                predicate: "reviewedBy".into(),
                object: TypedValue::String("independent-reviewer".into()),
                valid_from: 0,
                valid_to: None,
                confidence: 0.99,
                evidence: EvidenceInput {
                    artifact_id: None,
                    artifact_uri: format!("urn:{tenant}:adjudication-evidence"),
                    content_hash: "sha256:12345678".into(),
                    locator: "line:1".into(),
                    trust: 0.99,
                },
                text: "independent adjudication evidence".into(),
                embedding: Vec::new(),
                context_hash: None,
                attributes: std::collections::BTreeMap::new(),
            },
        )
        .unwrap();
    let state = db.state.read().unwrap();
    state.knowledge.claims[&response.claim_ids[0]].evidence_ids[0].clone()
}

fn consolidation(id: &str) -> MemoryConsolidationRequest {
    MemoryConsolidationRequest {
        id: Some(id.into()),
        mode: MemoryConsolidationMode::DeriveLesson,
        source_memories: vec![
            MemoryVersionRef {
                memory_id: "episode-a".into(),
                version: 1,
            },
            MemoryVersionRef {
                memory_id: "episode-b".into(),
                version: 1,
            },
        ],
        agent_id: "agent-a".into(),
        content: serde_json::json!({"lesson": id}),
        text: format!("lesson {id}"),
        event_time: Some(200),
        deadline_ms: 5_000,
    }
}

#[test]
fn adjudication_is_append_only_exact_and_recovered() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for (key, id) in [("memory-a", "episode-a"), ("memory-b", "episode-b")] {
        db.upsert_memory("tenant-a", key, &memory(id)).unwrap();
    }
    let actor = MemoryFeedbackPrincipal::authenticated("user-a", 1, [1; 32]).unwrap();
    let created = db
        .record_memory_feedback(
            "tenant-a",
            "feedback-positive",
            &feedback("episode-a", MemoryFeedbackSignal::Helpful),
            &actor,
        )
        .unwrap();
    let initial = db
        .memory_feedback_adjudication("tenant-a", &created.id)
        .unwrap();
    assert_eq!(initial.disposition, MemoryFeedbackDisposition::Active);
    assert_eq!(initial.revision, 0);
    assert_eq!(initial.revision_commit_seq, created.commit_seq);
    assert!(initial.adjudication_id.is_none());
    assert!(matches!(
        db.memory_feedback_adjudication("tenant-b", &created.id),
        Err(Error::NotFound)
    ));
    assert!(matches!(
        db.search_memory_feedback_adjudications(
            "tenant-b",
            &created.id,
            &MemoryFeedbackAdjudicationSearchRequest {
                after: None,
                limit: 1,
                deadline_ms: 1_000,
            },
        ),
        Err(Error::NotFound)
    ));

    let ordinary = MemoryFeedbackPrincipal::authenticated("user-b", 2, [2; 32]).unwrap();
    assert!(matches!(
        db.adjudicate_memory_feedback(
            "tenant-a",
            "ordinary-adjudication",
            &created.id,
            &adjudication(
                MemoryFeedbackDisposition::Invalidated,
                0,
                created.commit_seq
            ),
            &ordinary,
        ),
        Err(Error::Forbidden)
    ));
    let self_reviewer = MemoryFeedbackPrincipal::reviewed("user-a", 3, [3; 32]).unwrap();
    assert!(matches!(
        db.adjudicate_memory_feedback(
            "tenant-a",
            "self-adjudication",
            &created.id,
            &adjudication(
                MemoryFeedbackDisposition::Invalidated,
                0,
                created.commit_seq
            ),
            &self_reviewer,
        ),
        Err(Error::Forbidden)
    ));

    let reviewer = MemoryFeedbackPrincipal::reviewed("reviewer-a", 4, [4; 32]).unwrap();
    let same_tenant_evidence = evidence(&db, "tenant-a", "adjudication-evidence-a");
    let foreign_evidence = evidence(&db, "tenant-b", "adjudication-evidence-b");
    let mut foreign_request = adjudication(
        MemoryFeedbackDisposition::Invalidated,
        0,
        created.commit_seq,
    );
    foreign_request.evidence_ids = vec![foreign_evidence];
    assert!(matches!(
        db.adjudicate_memory_feedback(
            "tenant-a",
            "foreign-adjudication-evidence",
            &created.id,
            &foreign_request,
            &reviewer,
        ),
        Err(Error::InvalidInput(_))
    ));
    let mut invalidate_request = adjudication(
        MemoryFeedbackDisposition::Invalidated,
        0,
        created.commit_seq,
    );
    invalidate_request.evidence_ids = vec![same_tenant_evidence.clone()];
    let invalidated = db
        .adjudicate_memory_feedback(
            "tenant-a",
            "invalidate-positive",
            &created.id,
            &invalidate_request,
            &reviewer,
        )
        .unwrap();
    assert_eq!(invalidated.version, 1);
    assert_eq!(
        db.search_memory_feedback_adjudications(
            "tenant-a",
            &created.id,
            &MemoryFeedbackAdjudicationSearchRequest {
                after: None,
                limit: 1,
                deadline_ms: 1_000,
            },
        )
        .unwrap()
        .records[0]
            .evidence_ids,
        vec![same_tenant_evidence]
    );
    let replay = db
        .adjudicate_memory_feedback(
            "tenant-a",
            "invalidate-positive",
            &created.id,
            &invalidate_request,
            &reviewer,
        )
        .unwrap();
    assert_eq!(replay.id, invalidated.id);
    assert!(replay.idempotent_replay);
    let mut digest_drift = invalidate_request.clone();
    digest_drift.deadline_ms -= 1;
    assert!(matches!(
        db.adjudicate_memory_feedback(
            "tenant-a",
            "invalidate-positive",
            &created.id,
            &digest_drift,
            &reviewer,
        ),
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        db.consolidate_memory(
            "tenant-a",
            "invalidated-cannot-support",
            &consolidation("invalidated-lesson"),
            &reviewer,
        ),
        Err(Error::CodedConflict { ref code, .. }) if code == "MEMORY_CONSOLIDATION_POLICY"
    ));

    let state_one = db
        .memory_feedback_adjudication("tenant-a", &created.id)
        .unwrap();
    assert_eq!(
        state_one.disposition,
        MemoryFeedbackDisposition::Invalidated
    );
    assert_eq!(state_one.revision, 1);
    assert_eq!(
        state_one.adjudication_id.as_deref(),
        Some(invalidated.id.as_str())
    );
    assert!(matches!(
        db.adjudicate_memory_feedback(
            "tenant-a",
            "no-op-invalidated",
            &created.id,
            &adjudication(
                MemoryFeedbackDisposition::Invalidated,
                state_one.revision,
                state_one.revision_commit_seq,
            ),
            &reviewer,
        ),
        Err(Error::Conflict(_))
    ));
    let reactivated = db
        .adjudicate_memory_feedback(
            "tenant-a",
            "reactivate-positive",
            &created.id,
            &adjudication(
                MemoryFeedbackDisposition::Active,
                state_one.revision,
                state_one.revision_commit_seq,
            ),
            &reviewer,
        )
        .unwrap();
    assert_eq!(reactivated.version, 2);
    let page_one = db
        .search_memory_feedback_adjudications(
            "tenant-a",
            &created.id,
            &MemoryFeedbackAdjudicationSearchRequest {
                after: None,
                limit: 1,
                deadline_ms: 1_000,
            },
        )
        .unwrap();
    assert_eq!(page_one.records[0].id, invalidated.id);
    let page_two = db
        .search_memory_feedback_adjudications(
            "tenant-a",
            &created.id,
            &MemoryFeedbackAdjudicationSearchRequest {
                after: page_one.next_after,
                limit: 1,
                deadline_ms: 1_000,
            },
        )
        .unwrap();
    assert_eq!(page_two.records[0].id, reactivated.id);
    assert!(page_two.next_after.is_none());
    {
        let state = db.state.read().unwrap();
        assert!(
            state
                .resource
                .feedback_adjudication_catalog_owner_bytes(&reactivated.id)
                > 0
        );
    }
    assert_eq!(
        db.audit("tenant-a", 0, 20)
            .unwrap()
            .last()
            .unwrap()
            .object_ids,
        vec![created.id.clone(), reactivated.id.clone()]
    );
    assert_eq!(
        db.outbox("tenant-a", 0, 20)
            .unwrap()
            .last()
            .unwrap()
            .aggregate_id,
        created.id
    );

    drop(db);
    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let recovered = reopened
        .memory_feedback_adjudication("tenant-a", &created.id)
        .unwrap();
    assert_eq!(recovered.disposition, MemoryFeedbackDisposition::Active);
    assert_eq!(recovered.revision, 2);
    assert_eq!(
        recovered.adjudication_id.as_deref(),
        Some(reactivated.id.as_str())
    );
    let replay = reopened
        .adjudicate_memory_feedback(
            "tenant-a",
            "reactivate-positive",
            &created.id,
            &adjudication(
                MemoryFeedbackDisposition::Active,
                state_one.revision,
                state_one.revision_commit_seq,
            ),
            &reviewer,
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    reopened.verify().unwrap();
}

#[test]
fn policy_v2_revocation_cannot_hide_negative_feedback() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for (key, id) in [("memory-a", "episode-a"), ("memory-b", "episode-b")] {
        db.upsert_memory("tenant-a", key, &memory(id)).unwrap();
    }
    let positive_actor =
        MemoryFeedbackPrincipal::authenticated("user-positive", 1, [1; 32]).unwrap();
    db.record_memory_feedback(
        "tenant-a",
        "positive-feedback",
        &feedback("episode-a", MemoryFeedbackSignal::Helpful),
        &positive_actor,
    )
    .unwrap();
    let negative_actor =
        MemoryFeedbackPrincipal::authenticated("user-negative", 1, [2; 32]).unwrap();
    let negative = db
        .record_memory_feedback(
            "tenant-a",
            "negative-feedback",
            &feedback("episode-b", MemoryFeedbackSignal::Harmful),
            &negative_actor,
        )
        .unwrap();
    let reviewer = MemoryFeedbackPrincipal::reviewed("reviewer-a", 2, [3; 32]).unwrap();
    let revoked = db
        .adjudicate_memory_feedback(
            "tenant-a",
            "revoke-negative",
            &negative.id,
            &adjudication(MemoryFeedbackDisposition::Revoked, 0, negative.commit_seq),
            &reviewer,
        )
        .unwrap();
    assert!(matches!(
        db.consolidate_memory(
            "tenant-a",
            "revoked-negative-still-blocks",
            &consolidation("revoked-negative-lesson"),
            &reviewer,
        ),
        Err(Error::CodedConflict { ref code, .. }) if code == "MEMORY_CONSOLIDATION_POLICY"
    ));
    let invalidated = db
        .adjudicate_memory_feedback(
            "tenant-a",
            "invalidate-negative",
            &negative.id,
            &adjudication(
                MemoryFeedbackDisposition::Invalidated,
                1,
                revoked.commit_seq,
            ),
            &reviewer,
        )
        .unwrap();
    let consolidation = db
        .consolidate_memory(
            "tenant-a",
            "invalidated-negative-allows",
            &consolidation("invalidated-negative-lesson"),
            &reviewer,
        )
        .unwrap();
    let proof = db
        .memory_consolidation("tenant-a", &consolidation.id)
        .unwrap();
    assert_eq!(proof.policy_version, 2);
    assert_eq!(proof.feedback_ids.len(), 2);
    assert_eq!(proof.feedback_adjudication_ids, vec![invalidated.id]);
}

#[test]
fn adjudication_revision_limit_is_exact_and_does_not_partially_commit() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.upsert_memory("tenant-a", "memory-limit", &memory("episode-a"))
        .unwrap();
    let actor = MemoryFeedbackPrincipal::authenticated("user-a", 1, [1; 32]).unwrap();
    let feedback = db
        .record_memory_feedback(
            "tenant-a",
            "feedback-limit",
            &feedback("episode-a", MemoryFeedbackSignal::Helpful),
            &actor,
        )
        .unwrap();
    let reviewer = MemoryFeedbackPrincipal::reviewed("reviewer-a", 2, [2; 32]).unwrap();
    let mut state = db
        .memory_feedback_adjudication("tenant-a", &feedback.id)
        .unwrap();
    for revision in 1..=MAX_MEMORY_FEEDBACK_ADJUDICATIONS as u64 {
        let disposition = if revision % 2 == 0 {
            MemoryFeedbackDisposition::Active
        } else {
            MemoryFeedbackDisposition::Invalidated
        };
        db.adjudicate_memory_feedback(
            "tenant-a",
            &format!("feedback-limit-{revision}"),
            &feedback.id,
            &adjudication(disposition, state.revision, state.revision_commit_seq),
            &reviewer,
        )
        .unwrap();
        state = db
            .memory_feedback_adjudication("tenant-a", &feedback.id)
            .unwrap();
        assert_eq!(state.revision, revision);
    }
    let head = db.metrics().unwrap().commit_seq;
    assert!(matches!(
        db.adjudicate_memory_feedback(
            "tenant-a",
            "feedback-limit-overflow",
            &feedback.id,
            &adjudication(
                MemoryFeedbackDisposition::Invalidated,
                state.revision,
                state.revision_commit_seq,
            ),
            &reviewer,
        ),
        Err(Error::Backpressure { ref code, .. })
            if code == "MEMORY_FEEDBACK_ADJUDICATION_LIMIT"
    ));
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    let history = db
        .search_memory_feedback_adjudications(
            "tenant-a",
            &feedback.id,
            &MemoryFeedbackAdjudicationSearchRequest {
                after: None,
                limit: MAX_MEMORY_FEEDBACK_ADJUDICATIONS,
                deadline_ms: 5_000,
            },
        )
        .unwrap();
    assert_eq!(history.records.len(), MAX_MEMORY_FEEDBACK_ADJUDICATIONS);
    assert!(history.next_after.is_none());
}

#[test]
fn adjudication_planning_and_governed_reads_have_exact_memory_bounds() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.upsert_memory("tenant-a", "memory-a", &memory("episode-a"))
        .unwrap();
    let actor = MemoryFeedbackPrincipal::authenticated("user-a", 1, [1; 32]).unwrap();
    let feedback = db
        .record_memory_feedback(
            "tenant-a",
            "feedback-a",
            &feedback("episode-a", MemoryFeedbackSignal::Helpful),
            &actor,
        )
        .unwrap();
    let reviewer = MemoryFeedbackPrincipal::reviewed("reviewer-a", 2, [2; 32]).unwrap();
    let request = adjudication(
        MemoryFeedbackDisposition::Invalidated,
        0,
        feedback.commit_seq,
    );

    let generous = cognivium_common::SharedMemoryBudget::new(8 * 1024 * 1024);
    let prepared = memory_feedback_adjudication::prepare_request(
        "tenant-a",
        "planning-boundary",
        &feedback.id,
        &request,
        &reviewer,
        Some(&generous),
    )
    .unwrap();
    let planning_required = generous.usage().used;
    assert!(planning_required > 1);
    drop(prepared);
    assert_eq!(generous.usage().used, 0);
    let short = cognivium_common::SharedMemoryBudget::new(planning_required - 1);
    assert!(matches!(
        memory_feedback_adjudication::prepare_request(
            "tenant-a",
            "planning-boundary",
            &feedback.id,
            &request,
            &reviewer,
            Some(&short),
        ),
        Err(Error::Backpressure { ref code, .. })
            if code == "MEMORY_FEEDBACK_ADJUDICATION_OPERATION_MEMORY"
    ));
    let exact = cognivium_common::SharedMemoryBudget::new(planning_required);
    let prepared = memory_feedback_adjudication::prepare_request(
        "tenant-a",
        "planning-boundary",
        &feedback.id,
        &request,
        &reviewer,
        Some(&exact),
    )
    .unwrap();
    assert_eq!(exact.usage().used, planning_required);
    drop(prepared);
    assert_eq!(exact.usage().used, 0);

    db.adjudicate_memory_feedback(
        "tenant-a",
        "adjudication-boundary",
        &feedback.id,
        &request,
        &reviewer,
    )
    .unwrap();
    let state = db.state.read().unwrap();
    let query = cognivium_common::SharedMemoryBudget::new(8 * 1024 * 1024);
    let current = memory_feedback_adjudication::governed_current_state(
        &state,
        "tenant-a",
        &feedback.id,
        &query,
    )
    .unwrap();
    let current_required = query.usage().used;
    drop(current);
    assert_eq!(query.usage().used, 0);
    let current_short = cognivium_common::SharedMemoryBudget::new(current_required - 1);
    assert!(matches!(
        memory_feedback_adjudication::governed_current_state(
            &state,
            "tenant-a",
            &feedback.id,
            &current_short,
        ),
        Err(Error::Backpressure { ref code, .. })
            if code == "MEMORY_FEEDBACK_ADJUDICATION_RESPONSE_MEMORY"
    ));
    let current_exact = cognivium_common::SharedMemoryBudget::new(current_required);
    let current = memory_feedback_adjudication::governed_current_state(
        &state,
        "tenant-a",
        &feedback.id,
        &current_exact,
    )
    .unwrap();
    assert_eq!(current_exact.usage().used, current_required);
    drop(current);
    assert_eq!(current_exact.usage().used, 0);

    let search_request = MemoryFeedbackAdjudicationSearchRequest {
        after: None,
        limit: 1,
        deadline_ms: 1_000,
    };
    let page = memory_feedback_adjudication::governed_search(
        &state,
        "tenant-a",
        &feedback.id,
        &search_request,
        &query,
    )
    .unwrap();
    let page_required = query.usage().used;
    drop(page);
    assert_eq!(query.usage().used, 0);
    let page_short = cognivium_common::SharedMemoryBudget::new(page_required - 1);
    assert!(matches!(
        memory_feedback_adjudication::governed_search(
            &state,
            "tenant-a",
            &feedback.id,
            &search_request,
            &page_short,
        ),
        Err(Error::Backpressure { ref code, .. })
            if code == "MEMORY_FEEDBACK_ADJUDICATION_RESPONSE_MEMORY"
    ));
    let page_exact = cognivium_common::SharedMemoryBudget::new(page_required);
    let page = memory_feedback_adjudication::governed_search(
        &state,
        "tenant-a",
        &feedback.id,
        &search_request,
        &page_exact,
    )
    .unwrap();
    assert_eq!(page_exact.usage().used, page_required);
    drop(page);
    assert_eq!(page_exact.usage().used, 0);
}
