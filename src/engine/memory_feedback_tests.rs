use super::*;

fn durable_memory(id: &str, agent_id: &str) -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some(id.into()),
        kind: MemoryKind::Episodic,
        agent_id: agent_id.into(),
        content: serde_json::json!({"episode": id}),
        text: format!("episode {id}"),
        source_digest: Some("sha256:12345678".into()),
        provenance_ids: Vec::new(),
        event_time: Some(1_000),
        expires_at: None,
        expected_version: None,
    }
}

fn feedback(
    target: MemoryFeedbackTarget,
    signal: MemoryFeedbackSignal,
) -> MemoryFeedbackWriteRequest {
    MemoryFeedbackWriteRequest {
        target,
        actor_kind: MemoryFeedbackActorKind::User,
        signal,
        reason: "verified by the task owner".into(),
        evidence_ids: Vec::new(),
        execution_receipt_id: None,
    }
}

#[test]
fn feedback_is_immutable_ordered_idempotent_and_recovered() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.upsert_memory(
        "tenant-a",
        "memory-create",
        &durable_memory("memory-a", "agent-a"),
    )
    .unwrap();

    let target = MemoryFeedbackTarget::Memory {
        memory_id: "memory-a".into(),
        version: 1,
    };
    let principal = MemoryFeedbackPrincipal::authenticated("user-a", 7, [0x5a; 32]).unwrap();
    assert!(matches!(
        db.record_memory_feedback(
            "tenant-a",
            "memory-create",
            &feedback(target.clone(), MemoryFeedbackSignal::Helpful),
            &principal,
        ),
        Err(Error::Conflict(_))
    ));
    let first = db
        .record_memory_feedback(
            "tenant-a",
            "feedback-first",
            &feedback(target.clone(), MemoryFeedbackSignal::Helpful),
            &principal,
        )
        .unwrap();
    let replay = db
        .record_memory_feedback(
            "tenant-a",
            "feedback-first",
            &feedback(target.clone(), MemoryFeedbackSignal::Helpful),
            &principal,
        )
        .unwrap();
    assert_eq!(replay.id, first.id);
    assert_eq!(replay.commit_seq, first.commit_seq);
    assert!(replay.idempotent_replay);

    let stored = db.memory_feedback("tenant-a", &first.id).unwrap();
    assert_eq!(stored.actor_subject, "user-a");
    assert_eq!(stored.authority, MemoryFeedbackAuthority::Authenticated);
    assert_eq!(stored.policy_generation, 7);
    assert_eq!(
        stored.security_context_digest,
        Digest::from_blake3_bytes([0x5a; 32])
    );
    assert_eq!(
        db.audit("tenant-a", 0, 10).unwrap().last().unwrap().action,
        "memory.feedback.record"
    );
    assert_eq!(
        db.outbox("tenant-a", 0, 10)
            .unwrap()
            .last()
            .unwrap()
            .event_type,
        "memory.feedback.recorded"
    );

    let duplicate = db.record_memory_feedback(
        "tenant-a",
        "feedback-duplicate-actor",
        &feedback(target.clone(), MemoryFeedbackSignal::Correct),
        &principal,
    );
    assert!(matches!(duplicate, Err(Error::Conflict(_))));

    let reviewer = MemoryFeedbackPrincipal::reviewed("reviewer-a", 8, [0x6b; 32]).unwrap();
    let second = db
        .record_memory_feedback(
            "tenant-a",
            "feedback-second",
            &feedback(target.clone(), MemoryFeedbackSignal::Correct),
            &reviewer,
        )
        .unwrap();
    let first_page = db
        .search_memory_feedback(
            "tenant-a",
            &MemoryFeedbackSearchRequest {
                target: target.clone(),
                after: None,
                limit: 1,
                deadline_ms: 1_000,
            },
        )
        .unwrap();
    assert_eq!(first_page.records[0].id, first.id);
    let second_page = db
        .search_memory_feedback(
            "tenant-a",
            &MemoryFeedbackSearchRequest {
                target: target.clone(),
                after: first_page.next_after,
                limit: 1,
                deadline_ms: 1_000,
            },
        )
        .unwrap();
    assert_eq!(second_page.records[0].id, second.id);
    assert!(second_page.next_after.is_none());
    assert!(matches!(
        db.memory_feedback("tenant-b", &first.id),
        Err(Error::NotFound)
    ));

    drop(db);
    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_eq!(
        reopened.memory_feedback("tenant-a", &first.id).unwrap(),
        stored
    );
    let recovered = reopened
        .search_memory_feedback(
            "tenant-a",
            &MemoryFeedbackSearchRequest {
                target,
                after: None,
                limit: 256,
                deadline_ms: 1_000,
            },
        )
        .unwrap();
    assert_eq!(
        recovered
            .records
            .iter()
            .map(|record| record.id.as_str())
            .collect::<Vec<_>>(),
        [first.id.as_str(), second.id.as_str()]
    );
}

#[test]
fn feedback_target_and_task_receipt_are_tenant_and_status_bound() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.upsert_memory(
        "tenant-a",
        "memory-create",
        &durable_memory("memory-a", "agent-a"),
    )
    .unwrap();
    let target = MemoryFeedbackTarget::Memory {
        memory_id: "memory-a".into(),
        version: 1,
    };
    let principal = MemoryFeedbackPrincipal::authenticated("user-a", 1, [1; 32]).unwrap();

    let cross_tenant = db.record_memory_feedback(
        "tenant-b",
        "cross-tenant",
        &feedback(target.clone(), MemoryFeedbackSignal::Helpful),
        &principal,
    );
    assert!(matches!(cross_tenant, Err(Error::NotFound)));
    let wrong_version = db.record_memory_feedback(
        "tenant-a",
        "wrong-version",
        &feedback(
            MemoryFeedbackTarget::Memory {
                memory_id: "memory-a".into(),
                version: 2,
            },
            MemoryFeedbackSignal::Helpful,
        ),
        &principal,
    );
    assert!(matches!(wrong_version, Err(Error::NotFound)));

    let failed = db
        .record_execution(
            "tenant-a",
            "failed-execution",
            &ExecutionReceiptWriteRequest {
                id: None,
                invocation_id: "invoke-failed".into(),
                producer_system: "test-runner".into(),
                started_at: 10,
                finished_at: 20,
                input_digest: "sha256:11111111".into(),
                output_digest: "sha256:22222222".into(),
                external_provenance_ids: Vec::new(),
                knowledge_snapshot: None,
                status: "failed".into(),
                signature: None,
            },
        )
        .unwrap();
    let mut task = feedback(target.clone(), MemoryFeedbackSignal::TaskSucceeded);
    task.execution_receipt_id = Some(failed.id.clone());
    let mismatch = db.record_memory_feedback("tenant-a", "mismatched-task", &task, &principal);
    assert!(matches!(mismatch, Err(Error::InvalidInput(_))));

    let succeeded = db
        .record_execution(
            "tenant-a",
            "successful-execution",
            &ExecutionReceiptWriteRequest {
                id: None,
                invocation_id: "invoke-success".into(),
                producer_system: "test-runner".into(),
                started_at: 30,
                finished_at: 40,
                input_digest: "sha256:33333333".into(),
                output_digest: "sha256:44444444".into(),
                external_provenance_ids: Vec::new(),
                knowledge_snapshot: None,
                status: "succeeded".into(),
                signature: None,
            },
        )
        .unwrap();
    task.execution_receipt_id = Some(succeeded.id);
    db.record_memory_feedback("tenant-a", "successful-task", &task, &principal)
        .unwrap();
}

#[test]
fn feedback_accepts_all_fixed_target_variants() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.upsert_memory(
        "tenant-a",
        "memory-create",
        &durable_memory("memory-a", "agent-a"),
    )
    .unwrap();
    let observation = db
        .ingest("tenant-a", "observation-create", tests::input())
        .unwrap();
    let claim_id = observation.claim_ids[0].clone();
    let (claim_system_from, evidence_id, evidence_commit_seq, snapshot_seq) = {
        let state = db.state.read().unwrap();
        let claim = state.knowledge.claims.get(&claim_id).unwrap();
        let evidence_id = claim.evidence_ids[0].clone();
        let evidence = state.knowledge.evidence.get(&evidence_id).unwrap();
        (
            claim.system_from,
            evidence_id,
            evidence.commit_seq,
            state.commit_seq,
        )
    };
    let targets = [
        MemoryFeedbackTarget::Memory {
            memory_id: "memory-a".into(),
            version: 1,
        },
        MemoryFeedbackTarget::Claim {
            claim_id,
            system_from: claim_system_from,
        },
        MemoryFeedbackTarget::Evidence {
            evidence_id,
            commit_seq: evidence_commit_seq,
        },
        MemoryFeedbackTarget::QueryAnswer {
            query_digest: "blake3:12345678".into(),
            answer_digest: "sha256:abcdefgh".into(),
            snapshot_seq,
        },
    ];
    let principal = MemoryFeedbackPrincipal::authenticated("owner-a", 7, [0x77; 32]).unwrap();

    for (index, target) in targets.into_iter().enumerate() {
        let created = db
            .record_memory_feedback(
                "tenant-a",
                &format!("feedback-target-{index}"),
                &feedback(target.clone(), MemoryFeedbackSignal::Helpful),
                &principal,
            )
            .unwrap();
        let page = db
            .search_memory_feedback(
                "tenant-a",
                &MemoryFeedbackSearchRequest {
                    target,
                    after: None,
                    limit: 1,
                    deadline_ms: 1_000,
                },
            )
            .unwrap();
        assert_eq!(page.records.len(), 1);
        assert_eq!(page.records[0].id, created.id);
    }
}

#[test]
fn feedback_target_limit_applies_after_idempotent_replay() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.upsert_memory(
        "tenant-a",
        "memory-create",
        &durable_memory("memory-a", "agent-a"),
    )
    .unwrap();
    let target = MemoryFeedbackTarget::Memory {
        memory_id: "memory-a".into(),
        version: 1,
    };

    let mut first_request = None;
    let mut first_principal = None;
    let mut first_response = None;
    for index in 0..MAX_MEMORY_FEEDBACK_PER_TARGET {
        let principal = MemoryFeedbackPrincipal::authenticated(
            &format!("user-{index}"),
            1,
            [(index & 0xff) as u8; 32],
        )
        .unwrap();
        let request = feedback(target.clone(), MemoryFeedbackSignal::Helpful);
        let response = db
            .record_memory_feedback(
                "tenant-a",
                &format!("feedback-{index}"),
                &request,
                &principal,
            )
            .unwrap();
        if index == 0 {
            first_request = Some(request);
            first_principal = Some(principal);
            first_response = Some(response);
        }
    }

    let replay = db
        .record_memory_feedback(
            "tenant-a",
            "feedback-0",
            first_request.as_ref().unwrap(),
            first_principal.as_ref().unwrap(),
        )
        .unwrap();
    let first_response = first_response.unwrap();
    assert_eq!(replay.id, first_response.id);
    assert_eq!(replay.commit_seq, first_response.commit_seq);
    assert!(replay.idempotent_replay);

    let overflow_principal =
        MemoryFeedbackPrincipal::authenticated("overflow-user", 1, [0xff; 32]).unwrap();
    let overflow = db
        .record_memory_feedback(
            "tenant-a",
            "feedback-overflow",
            &feedback(target, MemoryFeedbackSignal::Helpful),
            &overflow_principal,
        )
        .unwrap_err();
    assert!(matches!(
        overflow,
        Error::Backpressure { ref code, .. } if code == "MEMORY_FEEDBACK_TARGET_LIMIT"
    ));
}

#[test]
fn feedback_planning_and_read_owners_have_exact_boundaries() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.upsert_memory(
        "tenant-a",
        "memory-create",
        &durable_memory("memory-a", "agent-a"),
    )
    .unwrap();
    let target = MemoryFeedbackTarget::Memory {
        memory_id: "memory-a".into(),
        version: 1,
    };
    let request = feedback(target.clone(), MemoryFeedbackSignal::Helpful);
    let principal = MemoryFeedbackPrincipal::authenticated("owner-a", 7, [0x77; 32]).unwrap();

    let state = db.state.read().unwrap();
    let planning = cognivium_common::SharedMemoryBudget::new(16 * 1024 * 1024);
    let plan = memory_feedback::plan_memory_feedback(
        &state,
        "tenant-a",
        &request,
        &principal,
        2,
        Some(&planning),
    )
    .unwrap();
    let planning_bytes = planning.usage().peak;
    assert!(planning_bytes > 0);
    drop(plan);
    assert_eq!(planning.usage().used, 0);

    let short = cognivium_common::SharedMemoryBudget::new(planning_bytes - 1);
    let error = memory_feedback::plan_memory_feedback(
        &state,
        "tenant-a",
        &request,
        &principal,
        2,
        Some(&short),
    )
    .err()
    .unwrap();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "MEMORY_FEEDBACK_MEMORY"
    ));
    assert_eq!(short.usage().used, 0);
    let exact = cognivium_common::SharedMemoryBudget::new(planning_bytes);
    let plan = memory_feedback::plan_memory_feedback(
        &state,
        "tenant-a",
        &request,
        &principal,
        2,
        Some(&exact),
    )
    .unwrap();
    drop(plan);
    assert_eq!(exact.usage().used, 0);
    drop(state);

    let created = db
        .record_memory_feedback("tenant-a", "feedback-create", &request, &principal)
        .unwrap();
    let state = db.state.read().unwrap();
    let point_memory = cognivium_common::SharedMemoryBudget::new(16 * 1024 * 1024);
    let point =
        memory_feedback::governed_memory_feedback(&state, "tenant-a", &created.id, &point_memory)
            .unwrap();
    assert_eq!(point.actor_subject, "owner-a");
    let point_bytes = point_memory.usage().peak;
    drop(point);
    assert_eq!(point_memory.usage().used, 0);
    let point_short = cognivium_common::SharedMemoryBudget::new(point_bytes - 1);
    assert!(matches!(
        memory_feedback::governed_memory_feedback(
            &state,
            "tenant-a",
            &created.id,
            &point_short
        ),
        Err(Error::Backpressure { ref code, .. })
            if code == "MEMORY_FEEDBACK_RESPONSE_MEMORY"
    ));
    assert_eq!(point_short.usage().used, 0);
    let point_exact = cognivium_common::SharedMemoryBudget::new(point_bytes);
    let point =
        memory_feedback::governed_memory_feedback(&state, "tenant-a", &created.id, &point_exact)
            .unwrap();
    drop(point);
    assert_eq!(point_exact.usage().used, 0);

    let search_request = MemoryFeedbackSearchRequest {
        target,
        after: None,
        limit: 1,
        deadline_ms: 1_000,
    };
    let page_memory = cognivium_common::SharedMemoryBudget::new(16 * 1024 * 1024);
    let page = memory_feedback::governed_search_memory_feedback(
        &state,
        "tenant-a",
        &search_request,
        &page_memory,
    )
    .unwrap();
    assert_eq!(page.records.len(), 1);
    let page_bytes = page_memory.usage().peak;
    drop(page);
    assert_eq!(page_memory.usage().used, 0);
    let page_short = cognivium_common::SharedMemoryBudget::new(page_bytes - 1);
    assert!(matches!(
        memory_feedback::governed_search_memory_feedback(
            &state,
            "tenant-a",
            &search_request,
            &page_short
        ),
        Err(Error::Backpressure { ref code, .. })
            if code == "MEMORY_FEEDBACK_RESPONSE_MEMORY"
    ));
    assert_eq!(page_short.usage().used, 0);
    let page_exact = cognivium_common::SharedMemoryBudget::new(page_bytes);
    let page = memory_feedback::governed_search_memory_feedback(
        &state,
        "tenant-a",
        &search_request,
        &page_exact,
    )
    .unwrap();
    drop(page);
    assert_eq!(page_exact.usage().used, 0);
}
