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
