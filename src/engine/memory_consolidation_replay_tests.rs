use super::*;

const TENANT: &str = "tenant-replay";
const AGENT: &str = "agent-replay";
const TARGET: &str = "lesson-replay";
const CONSOLIDATION: &str = "consolidation-replay";
const EVALUATED_AT: TimestampMillis = 10_000;

#[test]
fn direct_replay_accepts_canonical_artifacts() {
    let (state, consolidation, memory) = fixture();
    memory_consolidation_replay::validate(
        &state,
        TENANT,
        state.commit_seq + 1,
        &consolidation,
        &memory,
    )
    .unwrap();
}

#[test]
fn legacy_v1_proof_digest_and_replay_remain_frozen() {
    let (state, request) = fixture_state_and_request();
    let (consolidation, memory) = memory_consolidation::build_test_legacy_v1_artifacts(
        &state,
        TENANT,
        &request,
        TARGET,
        CONSOLIDATION,
        EVALUATED_AT,
        state.commit_seq + 1,
    )
    .unwrap();
    assert_eq!(consolidation.policy_version, 1);
    assert!(consolidation.feedback_adjudication_ids.is_empty());
    assert_eq!(
        consolidation.proof_digest.value,
        "1ff78eaa4cf39707f84039cb1eef1565e040ddeb40d3fcce59b615481668e5cb"
    );
    memory_consolidation_replay::validate(
        &state,
        TENANT,
        state.commit_seq + 1,
        &consolidation,
        &memory,
    )
    .unwrap();
}

#[test]
fn direct_replay_rejects_every_consolidation_proof_field_drift() {
    let (state, consolidation, memory) = fixture();

    reject_consolidation(&state, &consolidation, &memory, "tenant", |record| {
        record.tenant_id = "another-tenant".into();
    });
    reject_consolidation(&state, &consolidation, &memory, "identity", |record| {
        record.id = "changed-consolidation".into();
    });
    reject_consolidation(&state, &consolidation, &memory, "mode", |record| {
        record.mode = MemoryConsolidationMode::ReinforceProcedure;
    });
    reject_consolidation(&state, &consolidation, &memory, "source order", |record| {
        record.source_memories.swap(0, 1)
    });
    reject_consolidation(&state, &consolidation, &memory, "source set", |record| {
        record.source_memories[0].version = 2
    });
    reject_consolidation(&state, &consolidation, &memory, "feedback", |record| {
        record.feedback_ids.push("forged-feedback".into());
    });
    reject_consolidation(&state, &consolidation, &memory, "receipt", |record| {
        record.execution_receipt_ids.push("forged-receipt".into());
    });
    reject_consolidation(&state, &consolidation, &memory, "evidence", |record| {
        record.evidence_ids.push("forged-evidence".into());
    });
    reject_consolidation(&state, &consolidation, &memory, "target", |record| {
        record.target_memory_id = "changed-target".into();
    });
    reject_consolidation(
        &state,
        &consolidation,
        &memory,
        "target version",
        |record| record.target_memory_version = 2,
    );
    reject_consolidation(
        &state,
        &consolidation,
        &memory,
        "authority snapshot",
        |record| record.authority_snapshot += 1,
    );
    reject_consolidation(
        &state,
        &consolidation,
        &memory,
        "evaluation time",
        |record| record.evaluated_at += 1,
    );
    reject_consolidation(&state, &consolidation, &memory, "policy ID", |record| {
        record.policy_id = "forged-policy".into();
    });
    reject_consolidation(
        &state,
        &consolidation,
        &memory,
        "policy version",
        |record| record.policy_version += 1,
    );
    reject_consolidation(&state, &consolidation, &memory, "proof", |record| {
        record.proof_digest = Digest::from_blake3_bytes([0xa5; 32]);
    });
    reject_consolidation(
        &state,
        &consolidation,
        &memory,
        "commit sequence",
        |record| record.commit_seq += 1,
    );
}

#[test]
fn direct_replay_rejects_every_derived_memory_field_drift() {
    let (state, consolidation, memory) = fixture();

    reject_memory(&state, &consolidation, &memory, "tenant", |record| {
        record.tenant_id = "another-tenant".into();
    });
    reject_memory(&state, &consolidation, &memory, "identity", |record| {
        record.id = "changed-memory".into();
    });
    reject_memory(&state, &consolidation, &memory, "kind", |record| {
        record.kind = MemoryKind::Episodic;
    });
    reject_memory(&state, &consolidation, &memory, "agent", |record| {
        record.agent_id = "another-agent".into();
    });
    reject_memory(&state, &consolidation, &memory, "content", |record| {
        record.content = serde_json::json!({"tampered":true});
    });
    reject_memory(&state, &consolidation, &memory, "text", |record| {
        record.text.push_str(" tampered");
    });
    reject_memory(&state, &consolidation, &memory, "source digest", |record| {
        record.source_digest = Some("blake3:forged".into())
    });
    reject_memory(&state, &consolidation, &memory, "provenance", |record| {
        record.provenance_ids.push("forged-provenance".into());
    });
    reject_memory(&state, &consolidation, &memory, "event time", |record| {
        record.event_time = Some(EVALUATED_AT + 1);
    });
    reject_memory(&state, &consolidation, &memory, "expiry", |record| {
        record.expires_at = Some(EVALUATED_AT + 1);
    });
    reject_memory(&state, &consolidation, &memory, "version", |record| {
        record.version += 1;
    });
    reject_memory(&state, &consolidation, &memory, "system_from", |record| {
        record.system_from += 1
    });
    reject_memory(&state, &consolidation, &memory, "system_to", |record| {
        record.system_to = Some(record.system_from + 1);
    });
    reject_memory(&state, &consolidation, &memory, "deleted", |record| {
        record.deleted = true;
    });
    reject_memory(
        &state,
        &consolidation,
        &memory,
        "derivation missing",
        |record| {
            record.derivation = None;
        },
    );
    reject_memory(
        &state,
        &consolidation,
        &memory,
        "derivation consolidation",
        |record| {
            record.derivation.as_mut().unwrap().consolidation_id = "forged".into();
        },
    );
    reject_memory(
        &state,
        &consolidation,
        &memory,
        "derivation policy",
        |record| record.derivation.as_mut().unwrap().policy_id = "forged".into(),
    );
    reject_memory(
        &state,
        &consolidation,
        &memory,
        "derivation policy version",
        |record| record.derivation.as_mut().unwrap().policy_version += 1,
    );
    reject_memory(
        &state,
        &consolidation,
        &memory,
        "derivation sources",
        |record| {
            record.derivation.as_mut().unwrap().source_memories.pop();
        },
    );
    reject_memory(
        &state,
        &consolidation,
        &memory,
        "derivation proof",
        |record| {
            record.derivation.as_mut().unwrap().proof_digest =
                Digest::from_blake3_bytes([0x5a; 32]);
        },
    );
}

#[test]
fn direct_replay_enforces_persisted_input_shape_limits() {
    let (state, consolidation, memory) = fixture();

    reject_memory(&state, &consolidation, &memory, "null content", |record| {
        record.content = serde_json::Value::Null;
    });
    reject_memory(
        &state,
        &consolidation,
        &memory,
        "oversized content",
        |record| record.content = serde_json::Value::String("x".repeat(1024 * 1024)),
    );
    reject_memory(
        &state,
        &consolidation,
        &memory,
        "oversized text",
        |record| {
            record.text = "x".repeat(1024 * 1024 + 1);
        },
    );
}

#[test]
fn replay_memory_exact_boundary_is_retryable_and_releases_parent() {
    let (state, consolidation, memory) = fixture();
    let measurement = memory_consolidation_memory::MemoryConsolidationMemory::new_replay(
        cognivium_common::SharedMemoryBudget::new(64 * 1024 * 1024),
    );
    memory_consolidation_replay::validate_with_memory(
        &state,
        TENANT,
        state.commit_seq + 1,
        &consolidation,
        &memory,
        Some(&measurement),
    )
    .unwrap();
    let required = usize::try_from(measurement.snapshot().maximum_required_bytes).unwrap();
    assert!(required > 1);
    assert_eq!(measurement.snapshot().memory.used, 0);

    let parent = cognivium_common::SharedMemoryBudget::new(required - 1);
    let insufficient = memory_consolidation_memory::MemoryConsolidationMemory::new_replay(
        parent.child(required - 1),
    );
    let error = memory_consolidation_replay::validate_with_memory(
        &state,
        TENANT,
        state.commit_seq + 1,
        &consolidation,
        &memory,
        Some(&insufficient),
    )
    .unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. }
            if code == "MEMORY_CONSOLIDATION_REPLAY_MEMORY"
    ));
    assert_eq!(insufficient.snapshot().memory.used, 0);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(insufficient.snapshot().admissions, 0);
    assert_eq!(insufficient.snapshot().rejections, 1);

    let parent = cognivium_common::SharedMemoryBudget::new(required);
    let exact =
        memory_consolidation_memory::MemoryConsolidationMemory::new_replay(parent.child(required));
    memory_consolidation_replay::validate_with_memory(
        &state,
        TENANT,
        state.commit_seq + 1,
        &consolidation,
        &memory,
        Some(&exact),
    )
    .unwrap();
    assert_eq!(exact.snapshot().admissions, 1);
    assert_eq!(exact.snapshot().rejections, 0);
    assert_eq!(exact.snapshot().memory.used, 0);
    assert_eq!(parent.usage().used, 0);
}

fn fixture() -> (State, MemoryConsolidationRecord, MemoryRecord) {
    let (state, request) = fixture_state_and_request();
    let (consolidation, memory) = memory_consolidation::build_test_artifacts(
        &state,
        TENANT,
        &request,
        TARGET,
        CONSOLIDATION,
        EVALUATED_AT,
        state.commit_seq + 1,
    )
    .unwrap();
    (state, consolidation, memory)
}

fn fixture_state_and_request() -> (State, MemoryConsolidationRequest) {
    let mut state = State::default();
    for (sequence, id) in [(1, "episode-a"), (2, "episode-b")] {
        let record = MemoryRecord {
            id: id.into(),
            tenant_id: TENANT.into(),
            kind: MemoryKind::Episodic,
            agent_id: AGENT.into(),
            content: serde_json::json!({"source":id}),
            text: format!("source {id}"),
            source_digest: Some("sha256:12345678".into()),
            provenance_ids: Vec::new(),
            event_time: Some(100),
            expires_at: None,
            version: 1,
            system_from: sequence,
            system_to: None,
            deleted: false,
            derivation: None,
        };
        state
            .resource
            .memories
            .insert(record.id.clone(), record.clone());
        state.resource.memory_versions.push(record);
    }
    let target = MemoryFeedbackTarget::Memory {
        memory_id: "episode-a".into(),
        version: 1,
    };
    let feedback = MemoryFeedbackRecord {
        id: "feedback-a".into(),
        tenant_id: TENANT.into(),
        target: target.clone(),
        actor_kind: MemoryFeedbackActorKind::User,
        actor_subject: "reviewer-a".into(),
        authority: MemoryFeedbackAuthority::Authenticated,
        policy_generation: 1,
        security_context_digest: Digest::from_blake3_bytes([0x11; 32]),
        signal: MemoryFeedbackSignal::Helpful,
        reason: "reviewed".into(),
        evidence_ids: Vec::new(),
        execution_receipt_id: None,
        commit_seq: 3,
    };
    state.resource.memory_feedback_by_target.insert(
        (
            TENANT.into(),
            target,
            feedback.commit_seq,
            feedback.id.clone(),
        ),
        feedback.id.clone(),
    );
    state
        .resource
        .memory_feedback
        .insert(feedback.id.clone(), feedback);
    state.commit_seq = 3;

    let request = MemoryConsolidationRequest {
        id: Some(TARGET.into()),
        mode: MemoryConsolidationMode::DeriveLesson,
        source_memories: vec![
            MemoryVersionRef {
                memory_id: "episode-b".into(),
                version: 1,
            },
            MemoryVersionRef {
                memory_id: "episode-a".into(),
                version: 1,
            },
        ],
        agent_id: AGENT.into(),
        content: serde_json::json!({"z":2,"a":{"lesson":true}}),
        text: "derived lesson".into(),
        event_time: Some(200),
        deadline_ms: 5_000,
    };
    (state, request)
}

fn reject_consolidation(
    state: &State,
    base: &MemoryConsolidationRecord,
    memory: &MemoryRecord,
    field: &str,
    mutate: impl FnOnce(&mut MemoryConsolidationRecord),
) {
    let mut candidate = base.clone();
    mutate(&mut candidate);
    assert_corruption(
        memory_consolidation_replay::validate(
            state,
            TENANT,
            state.commit_seq + 1,
            &candidate,
            memory,
        ),
        field,
    );
}

fn reject_memory(
    state: &State,
    consolidation: &MemoryConsolidationRecord,
    base: &MemoryRecord,
    field: &str,
    mutate: impl FnOnce(&mut MemoryRecord),
) {
    let mut candidate = base.clone();
    mutate(&mut candidate);
    assert_corruption(
        memory_consolidation_replay::validate(
            state,
            TENANT,
            state.commit_seq + 1,
            consolidation,
            &candidate,
        ),
        field,
    );
}

fn assert_corruption(result: Result<()>, field: &str) {
    let error = result.expect_err(field);
    assert!(
        matches!(error, Error::Corruption { .. }),
        "{field} returned a non-corruption error: {error:?}"
    );
}
