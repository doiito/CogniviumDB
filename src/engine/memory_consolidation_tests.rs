use super::*;

fn memory(id: &str, kind: MemoryKind) -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some(id.into()),
        kind,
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

fn feedback(
    target: MemoryFeedbackTarget,
    signal: MemoryFeedbackSignal,
    evidence_ids: Vec<String>,
    receipt: Option<String>,
) -> MemoryFeedbackWriteRequest {
    MemoryFeedbackWriteRequest {
        target,
        actor_kind: MemoryFeedbackActorKind::User,
        signal,
        reason: "independent validation".into(),
        evidence_ids,
        execution_receipt_id: receipt,
    }
}

fn consolidation(
    id: &str,
    mode: MemoryConsolidationMode,
    sources: &[&str],
) -> MemoryConsolidationRequest {
    MemoryConsolidationRequest {
        id: Some(id.into()),
        mode,
        source_memories: sources
            .iter()
            .map(|id| MemoryVersionRef {
                memory_id: (*id).into(),
                version: 1,
            })
            .collect(),
        agent_id: "agent-a".into(),
        content: serde_json::json!({"derived": id}),
        text: format!("derived {id}"),
        event_time: Some(200),
        deadline_ms: 5_000,
    }
}

fn evidence_id(db: &Database) -> String {
    let response = db
        .ingest(
            "tenant-a",
            "evidence-observation",
            ObservationInput {
                subject: "urn:procedure".into(),
                predicate: "validatedBy".into(),
                object: TypedValue::String("reviewer".into()),
                valid_from: 0,
                valid_to: None,
                confidence: 0.99,
                evidence: EvidenceInput {
                    artifact_id: None,
                    artifact_uri: "urn:evidence:procedure-review".into(),
                    content_hash: "sha256:12345678".into(),
                    locator: "line:1".into(),
                    trust: 0.99,
                },
                text: "procedure independently reviewed".into(),
                embedding: vec![1.0, 0.0],
                context_hash: None,
                attributes: BTreeMap::new(),
            },
        )
        .unwrap();
    let claims = db
        .current_claims("tenant-a", 0, Some(response.commit_seq), 10)
        .unwrap();
    claims[0].evidence_ids[0].clone()
}

fn succeeded_receipt(db: &Database) -> String {
    db.record_execution(
        "tenant-a",
        "procedure-execution",
        &ExecutionReceiptWriteRequest {
            id: None,
            invocation_id: "procedure-invocation".into(),
            producer_system: "test-runner".into(),
            started_at: 10,
            finished_at: 20,
            input_digest: "sha256:11111111".into(),
            output_digest: "sha256:22222222".into(),
            external_provenance_ids: Vec::new(),
            knowledge_snapshot: None,
            status: "succeeded".into(),
            signature: None,
        },
    )
    .unwrap()
    .id
}

#[test]
fn lesson_consolidation_is_atomic_provenanced_idempotent_and_recovered() {
    let directory = tempfile::tempdir().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("memory-consolidation-backup");
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for (key, id) in [("source-one", "episode-1"), ("source-two", "episode-2")] {
        db.upsert_memory("tenant-a", key, &memory(id, MemoryKind::Episodic))
            .unwrap();
    }
    let ordinary = MemoryFeedbackPrincipal::authenticated("user-a", 1, [1; 32]).unwrap();
    db.record_memory_feedback(
        "tenant-a",
        "lesson-feedback",
        &feedback(
            target("episode-1"),
            MemoryFeedbackSignal::Helpful,
            Vec::new(),
            None,
        ),
        &ordinary,
    )
    .unwrap();
    let manager = MemoryFeedbackPrincipal::reviewed("manager-a", 2, [2; 32]).unwrap();
    let request = consolidation(
        "lesson-1",
        MemoryConsolidationMode::DeriveLesson,
        &["episode-2", "episode-1"],
    );
    assert!(matches!(
        db.consolidate_memory("tenant-a", "source-one", &request, &manager),
        Err(Error::Conflict(_))
    ));
    let response = db
        .consolidate_memory("tenant-a", "derive-lesson", &request, &manager)
        .unwrap();
    let replay = db
        .consolidate_memory("tenant-a", "derive-lesson", &request, &manager)
        .unwrap();
    assert_eq!(replay.id, response.id);
    assert_eq!(replay.commit_seq, response.commit_seq);
    assert!(replay.idempotent_replay);
    let mut invalid_deadline = request.clone();
    invalid_deadline.deadline_ms = u64::MAX;
    assert!(matches!(
        db.consolidate_memory("tenant-a", "derive-lesson", &invalid_deadline, &manager,),
        Err(Error::InvalidInput(_))
    ));
    let mut drifted = request.clone();
    drifted.text.push_str(" changed");
    assert!(matches!(
        db.consolidate_memory("tenant-a", "derive-lesson", &drifted, &manager),
        Err(Error::Conflict(_))
    ));
    let identity_snapshot = authority::AuthorityRepository::capture_authority(
        &db.storage,
        response.commit_seq,
        response.commit_seq,
    )
    .unwrap();
    let identity = identity_snapshot
        .object_identity(
            "tenant-a",
            cognivium_policy::ObjectKind::Memory,
            "lesson-1",
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    assert_eq!(
        (identity.version, identity.commit_seq, identity.deleted),
        (1, response.commit_seq, false)
    );

    let proof = db.memory_consolidation("tenant-a", &response.id).unwrap();
    assert_eq!(proof.target_memory_id, "lesson-1");
    assert_eq!(proof.source_memories[0].memory_id, "episode-1");
    assert_eq!(proof.source_memories[1].memory_id, "episode-2");
    let lesson = db
        .memories("tenant-a", Some("agent-a"))
        .unwrap()
        .into_iter()
        .find(|memory| memory.id == "lesson-1")
        .unwrap();
    assert_eq!(lesson.kind, MemoryKind::Reflective);
    assert_eq!(
        lesson.source_digest,
        Some(format!("blake3:{}", proof.proof_digest.value))
    );
    {
        let state = db.state.read().unwrap();
        assert!(state.resource.memory_current_owner_bytes("lesson-1") > 0);
        assert!(state.resource.memory_history_owner_bytes().len() >= 3);
    }
    let derivation = lesson.derivation.as_ref().unwrap();
    assert_eq!(derivation.consolidation_id, proof.id);
    assert_eq!(derivation.proof_digest, proof.proof_digest);
    assert_eq!(
        db.audit("tenant-a", 0, 10).unwrap().last().unwrap().action,
        "memory.consolidate"
    );
    assert_eq!(
        db.outbox("tenant-a", 0, 10)
            .unwrap()
            .last()
            .unwrap()
            .event_type,
        "memory.consolidated"
    );
    db.backup(&backup).unwrap();
    let online_metrics = db.metrics().unwrap();
    assert_eq!(
        online_metrics.memory_consolidation_replay_memory_admissions_total,
        0
    );
    assert_eq!(online_metrics.memory_consolidation_replay_memory.used, 0);

    drop(db);
    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let reopened_metrics = reopened.metrics().unwrap();
    assert_eq!(
        reopened_metrics.memory_consolidation_replay_memory_admissions_total,
        1
    );
    assert_eq!(reopened_metrics.memory_consolidation_replay_memory.used, 0);
    assert_eq!(
        reopened
            .memory_consolidation("tenant-a", &response.id)
            .unwrap(),
        proof
    );
    assert!(
        reopened
            .memories("tenant-a", None)
            .unwrap()
            .iter()
            .any(|memory| memory.id == "lesson-1" && memory.derivation.is_some())
    );
    {
        let state = reopened.state.read().unwrap();
        assert!(state.resource.memory_current_owner_bytes("lesson-1") > 0);
        assert!(state.resource.memory_history_owner_bytes().len() >= 3);
    }
    reopened.verify().unwrap();
    let verified_metrics = reopened.metrics().unwrap();
    assert_eq!(
        verified_metrics.memory_consolidation_replay_memory_admissions_total,
        2
    );
    assert_eq!(verified_metrics.memory_consolidation_replay_memory.used, 0);
    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    assert_eq!(
        restored
            .memory_consolidation("tenant-a", &response.id)
            .unwrap(),
        proof
    );
    assert!(
        restored
            .memories("tenant-a", None)
            .unwrap()
            .iter()
            .any(|memory| memory.id == "lesson-1" && memory.derivation.is_some())
    );
}

#[test]
fn consolidation_planning_and_proof_read_have_exact_boundaries() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for (key, id) in [("boundary-one", "episode-1"), ("boundary-two", "episode-2")] {
        db.upsert_memory("tenant-a", key, &memory(id, MemoryKind::Episodic))
            .unwrap();
    }
    let actor = MemoryFeedbackPrincipal::authenticated("boundary-user", 1, [1; 32]).unwrap();
    db.record_memory_feedback(
        "tenant-a",
        "boundary-feedback",
        &feedback(
            target("episode-1"),
            MemoryFeedbackSignal::Helpful,
            Vec::new(),
            None,
        ),
        &actor,
    )
    .unwrap();
    let manager = MemoryFeedbackPrincipal::reviewed("boundary-manager", 2, [2; 32]).unwrap();
    let request = consolidation(
        "boundary-lesson",
        MemoryConsolidationMode::DeriveLesson,
        &["episode-1", "episode-2"],
    );
    let state = db.state.read().unwrap();
    let parent = cognivium_common::SharedMemoryBudget::new(32 * 1024 * 1024);
    let planning = memory_consolidation_memory::MemoryConsolidationMemory::new(parent.clone());
    let admission =
        memory_consolidation::validate_memory_consolidation_request(&request, &manager, &planning)
            .unwrap();
    let plan = memory_consolidation::plan_memory_consolidation(
        &state,
        "tenant-a",
        &request,
        &manager,
        now_millis(),
        state.commit_seq + 1,
        None,
        admission,
    )
    .unwrap();
    let required = planning.snapshot().memory.peak;
    assert!(required > 1);
    drop(plan);
    assert_eq!(parent.usage().used, 0);

    let short_parent = cognivium_common::SharedMemoryBudget::new(required - 1);
    let short = memory_consolidation_memory::MemoryConsolidationMemory::new(short_parent.clone());
    let admission =
        memory_consolidation::validate_memory_consolidation_request(&request, &manager, &short)
            .unwrap();
    let error = memory_consolidation::plan_memory_consolidation(
        &state,
        "tenant-a",
        &request,
        &manager,
        now_millis(),
        state.commit_seq + 1,
        None,
        admission,
    )
    .err()
    .unwrap();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "MEMORY_CONSOLIDATION_MEMORY"
    ));
    assert_eq!(short_parent.usage().used, 0);

    let exact_parent = cognivium_common::SharedMemoryBudget::new(required);
    let exact = memory_consolidation_memory::MemoryConsolidationMemory::new(exact_parent.clone());
    let admission =
        memory_consolidation::validate_memory_consolidation_request(&request, &manager, &exact)
            .unwrap();
    let plan = memory_consolidation::plan_memory_consolidation(
        &state,
        "tenant-a",
        &request,
        &manager,
        now_millis(),
        state.commit_seq + 1,
        None,
        admission,
    )
    .unwrap();
    drop(plan);
    assert_eq!(exact_parent.usage().used, 0);
    drop(state);

    let response = db
        .consolidate_memory("tenant-a", "boundary-consolidate", &request, &manager)
        .unwrap();
    let state = db.state.read().unwrap();
    let query_memory = cognivium_common::SharedMemoryBudget::new(1024 * 1024);
    let proof = memory_consolidation::governed_memory_consolidation(
        &state,
        "tenant-a",
        &response.id,
        &query_memory,
    )
    .unwrap();
    let proof_bytes = query_memory.usage().peak;
    drop(proof);
    assert_eq!(query_memory.usage().used, 0);
    let proof_short = cognivium_common::SharedMemoryBudget::new(proof_bytes - 1);
    assert!(matches!(
        memory_consolidation::governed_memory_consolidation(
            &state,
            "tenant-a",
            &response.id,
            &proof_short,
        ),
        Err(Error::Backpressure { ref code, .. })
            if code == "MEMORY_CONSOLIDATION_RESPONSE_MEMORY"
    ));
    assert_eq!(proof_short.usage().used, 0);
    let proof_exact = cognivium_common::SharedMemoryBudget::new(proof_bytes);
    let proof = memory_consolidation::governed_memory_consolidation(
        &state,
        "tenant-a",
        &response.id,
        &proof_exact,
    )
    .unwrap();
    drop(proof);
    assert_eq!(proof_exact.usage().used, 0);
}

#[test]
fn lesson_cannot_hide_negative_feedback() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for (key, id) in [("negative-one", "episode-1"), ("negative-two", "episode-2")] {
        db.upsert_memory("tenant-a", key, &memory(id, MemoryKind::Episodic))
            .unwrap();
    }
    let positive = MemoryFeedbackPrincipal::authenticated("user-a", 1, [1; 32]).unwrap();
    db.record_memory_feedback(
        "tenant-a",
        "positive-feedback",
        &feedback(
            target("episode-1"),
            MemoryFeedbackSignal::Helpful,
            Vec::new(),
            None,
        ),
        &positive,
    )
    .unwrap();
    let negative = MemoryFeedbackPrincipal::reviewed("reviewer-a", 2, [2; 32]).unwrap();
    db.record_memory_feedback(
        "tenant-a",
        "negative-feedback",
        &feedback(
            target("episode-2"),
            MemoryFeedbackSignal::Incorrect,
            Vec::new(),
            None,
        ),
        &negative,
    )
    .unwrap();
    let manager = MemoryFeedbackPrincipal::reviewed("manager-a", 3, [3; 32]).unwrap();
    let error = db
        .consolidate_memory(
            "tenant-a",
            "negative-lesson",
            &consolidation(
                "lesson-negative",
                MemoryConsolidationMode::DeriveLesson,
                &["episode-1", "episode-2"],
            ),
            &manager,
        )
        .unwrap_err();
    assert!(matches!(
        error,
        Error::CodedConflict { ref code, .. } if code == "MEMORY_CONSOLIDATION_POLICY"
    ));
    assert!(
        !db.memories("tenant-a", None)
            .unwrap()
            .iter()
            .any(|memory| memory.id == "lesson-negative")
    );
}

#[test]
fn procedure_reinforcement_requires_every_independent_proof_class() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.upsert_memory(
        "tenant-a",
        "procedure-source",
        &memory("procedure-1", MemoryKind::Procedural),
    )
    .unwrap();
    let receipt = succeeded_receipt(&db);
    let evidence = evidence_id(&db);
    let manager = MemoryFeedbackPrincipal::reviewed("manager-a", 10, [10; 32]).unwrap();
    let request = consolidation(
        "procedure-reinforced",
        MemoryConsolidationMode::ReinforceProcedure,
        &["procedure-1"],
    );

    let task_actor = MemoryFeedbackPrincipal::authenticated("user-a", 1, [1; 32]).unwrap();
    db.record_memory_feedback(
        "tenant-a",
        "task-success-feedback",
        &feedback(
            target("procedure-1"),
            MemoryFeedbackSignal::TaskSucceeded,
            Vec::new(),
            Some(receipt),
        ),
        &task_actor,
    )
    .unwrap();
    assert!(
        db.consolidate_memory("tenant-a", "missing-second-actor", &request, &manager)
            .is_err()
    );

    let second = MemoryFeedbackPrincipal::authenticated("user-b", 2, [2; 32]).unwrap();
    db.record_memory_feedback(
        "tenant-a",
        "second-actor-feedback",
        &feedback(
            target("procedure-1"),
            MemoryFeedbackSignal::Correct,
            Vec::new(),
            None,
        ),
        &second,
    )
    .unwrap();
    assert!(
        db.consolidate_memory("tenant-a", "missing-reviewed", &request, &manager)
            .is_err()
    );

    let reviewer = MemoryFeedbackPrincipal::reviewed("reviewer-a", 3, [3; 32]).unwrap();
    db.record_memory_feedback(
        "tenant-a",
        "reviewed-without-evidence",
        &feedback(
            target("procedure-1"),
            MemoryFeedbackSignal::Helpful,
            Vec::new(),
            None,
        ),
        &reviewer,
    )
    .unwrap();
    assert!(
        db.consolidate_memory("tenant-a", "missing-evidence", &request, &manager)
            .is_err()
    );

    let evidence_reviewer = MemoryFeedbackPrincipal::reviewed("reviewer-b", 4, [4; 32]).unwrap();
    db.record_memory_feedback(
        "tenant-a",
        "reviewed-evidence",
        &feedback(
            target("procedure-1"),
            MemoryFeedbackSignal::Correct,
            vec![evidence],
            None,
        ),
        &evidence_reviewer,
    )
    .unwrap();
    let response = db
        .consolidate_memory("tenant-a", "reinforce-complete", &request, &manager)
        .unwrap();
    let proof = db.memory_consolidation("tenant-a", &response.id).unwrap();
    assert_eq!(proof.execution_receipt_ids.len(), 1);
    assert_eq!(proof.evidence_ids.len(), 1);
    assert_eq!(proof.feedback_ids.len(), 4);
    let reinforced = db
        .memories("tenant-a", None)
        .unwrap()
        .into_iter()
        .find(|memory| memory.id == "procedure-reinforced")
        .unwrap();
    assert_eq!(reinforced.kind, MemoryKind::Procedural);

    db.upsert_memory(
        "tenant-a",
        "procedure-without-receipt",
        &memory("procedure-2", MemoryKind::Procedural),
    )
    .unwrap();
    let without_receipt = target("procedure-2");
    for (key, subject) in [
        ("receipt-missing-user-a", "receipt-user-a"),
        ("receipt-missing-user-b", "receipt-user-b"),
    ] {
        let principal = MemoryFeedbackPrincipal::authenticated(subject, 5, [5; 32]).unwrap();
        db.record_memory_feedback(
            "tenant-a",
            key,
            &feedback(
                without_receipt.clone(),
                MemoryFeedbackSignal::Correct,
                Vec::new(),
                None,
            ),
            &principal,
        )
        .unwrap();
    }
    let receipt_reviewer =
        MemoryFeedbackPrincipal::reviewed("receipt-reviewer", 6, [6; 32]).unwrap();
    db.record_memory_feedback(
        "tenant-a",
        "receipt-missing-reviewed-evidence",
        &feedback(
            without_receipt,
            MemoryFeedbackSignal::Correct,
            vec![evidence_id(&db)],
            None,
        ),
        &receipt_reviewer,
    )
    .unwrap();
    let error = db
        .consolidate_memory(
            "tenant-a",
            "missing-success-receipt",
            &consolidation(
                "procedure-not-reinforced",
                MemoryConsolidationMode::ReinforceProcedure,
                &["procedure-2"],
            ),
            &manager,
        )
        .unwrap_err();
    assert!(matches!(
        error,
        Error::CodedConflict { ref code, .. } if code == "MEMORY_CONSOLIDATION_POLICY"
    ));
}

#[test]
fn consolidation_memory_rejects_before_commit_and_same_key_retries_after_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.resources.memory_consolidation_memory_hard_bytes = 1;
    let db = Database::open(config).unwrap();
    for (key, id) in [("bounded-one", "episode-1"), ("bounded-two", "episode-2")] {
        db.upsert_memory("tenant-a", key, &memory(id, MemoryKind::Episodic))
            .unwrap();
    }
    let principal = MemoryFeedbackPrincipal::authenticated("user-a", 1, [1; 32]).unwrap();
    db.record_memory_feedback(
        "tenant-a",
        "bounded-feedback",
        &feedback(
            target("episode-1"),
            MemoryFeedbackSignal::Helpful,
            Vec::new(),
            None,
        ),
        &principal,
    )
    .unwrap();
    let manager = MemoryFeedbackPrincipal::reviewed("manager-a", 2, [2; 32]).unwrap();
    let request = consolidation(
        "bounded-lesson",
        MemoryConsolidationMode::DeriveLesson,
        &["episode-1", "episode-2"],
    );
    let before = db.metrics().unwrap();
    let audit_before = db.audit("tenant-a", 0, 100).unwrap().len();
    let outbox_before = db.outbox("tenant-a", 0, 100).unwrap().len();
    let error = db
        .consolidate_memory("tenant-a", "bounded-consolidation", &request, &manager)
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "MEMORY_CONSOLIDATION_MEMORY"
    ));
    let after = db.metrics().unwrap();
    assert_eq!(after.commit_seq, before.commit_seq);
    assert_eq!(after.wal.head, before.wal.head);
    assert_eq!(db.audit("tenant-a", 0, 100).unwrap().len(), audit_before);
    assert_eq!(db.outbox("tenant-a", 0, 100).unwrap().len(), outbox_before);
    assert_eq!(after.memory_consolidation_memory.used, 0);
    assert_eq!(after.memory_consolidation_memory_admissions_total, 0);
    assert_eq!(after.memory_consolidation_memory_rejections_total, 1);
    assert!(after.memory_consolidation_memory_last_required_bytes > 1);
    assert!(
        !db.memories("tenant-a", None)
            .unwrap()
            .iter()
            .any(|memory| memory.id == "bounded-lesson")
    );

    drop(db);
    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let response = reopened
        .consolidate_memory("tenant-a", "bounded-consolidation", &request, &manager)
        .unwrap();
    assert!(!response.idempotent_replay);
    assert_eq!(
        reopened
            .memory_consolidation("tenant-a", &response.id)
            .unwrap()
            .target_memory_id,
        "bounded-lesson"
    );
}

#[test]
fn consolidation_plan_deduplicates_repeated_evidence_before_owned_output() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for (key, id) in [("dedup-one", "episode-1"), ("dedup-two", "episode-2")] {
        db.upsert_memory("tenant-a", key, &memory(id, MemoryKind::Episodic))
            .unwrap();
    }
    let evidence = evidence_id(&db);
    for index in 0..MAX_MEMORY_FEEDBACK_PER_TARGET {
        let principal = MemoryFeedbackPrincipal::authenticated(
            &format!("dedup-user-{index}"),
            1,
            [(index & 0xff) as u8; 32],
        )
        .unwrap();
        db.record_memory_feedback(
            "tenant-a",
            &format!("dedup-feedback-{index}"),
            &feedback(
                target("episode-1"),
                MemoryFeedbackSignal::Helpful,
                vec![evidence.clone()],
                None,
            ),
            &principal,
        )
        .unwrap();
    }
    let manager = MemoryFeedbackPrincipal::reviewed("manager-a", 2, [2; 32]).unwrap();
    let response = db
        .consolidate_memory(
            "tenant-a",
            "dedup-consolidation",
            &consolidation(
                "deduplicated-lesson",
                MemoryConsolidationMode::DeriveLesson,
                &["episode-1", "episode-2"],
            ),
            &manager,
        )
        .unwrap();
    let proof = db.memory_consolidation("tenant-a", &response.id).unwrap();
    assert_eq!(proof.feedback_ids.len(), MAX_MEMORY_FEEDBACK_PER_TARGET);
    assert_eq!(proof.evidence_ids, [evidence]);
    let metrics = db.metrics().unwrap();
    assert_eq!(metrics.memory_consolidation_memory.used, 0);
    assert_eq!(metrics.memory_consolidation_memory_admissions_total, 1);
    assert_eq!(metrics.memory_consolidation_memory_rejections_total, 0);
    assert!(metrics.memory_consolidation_memory_last_required_bytes < 8 * 1024 * 1024);
}

#[cfg(feature = "fault-injection")]
#[test]
fn consolidation_wal_uncertainty_reopens_to_exactly_one_idempotent_result() {
    use cognivium_wal::{FaultAction, FaultController, FaultPoint};

    for point in [
        FaultPoint::HeaderPartial,
        FaultPoint::PayloadWritten,
        FaultPoint::BeforeDataSync,
        FaultPoint::Installed,
    ] {
        let directory = tempfile::tempdir().unwrap();
        let controller = FaultController::default();
        let mut config = DatabaseConfig::new(directory.path());
        config.wal_faults = Some(controller.clone());
        let db = Database::open(config.clone()).unwrap();
        for (key, id) in [("fault-one", "episode-1"), ("fault-two", "episode-2")] {
            db.upsert_memory("tenant-a", key, &memory(id, MemoryKind::Episodic))
                .unwrap();
        }
        let principal = MemoryFeedbackPrincipal::authenticated("fault-user", 1, [1; 32]).unwrap();
        db.record_memory_feedback(
            "tenant-a",
            "fault-feedback",
            &feedback(
                target("episode-1"),
                MemoryFeedbackSignal::Helpful,
                Vec::new(),
                None,
            ),
            &principal,
        )
        .unwrap();
        let manager = MemoryFeedbackPrincipal::reviewed("fault-manager", 2, [2; 32]).unwrap();
        let request = consolidation(
            "fault-lesson",
            MemoryConsolidationMode::DeriveLesson,
            &["episode-1", "episode-2"],
        );
        let old_head = db.metrics().unwrap().commit_seq;
        controller.arm(point, 1, FaultAction::Error).unwrap();
        assert!(matches!(
            db.consolidate_memory("tenant-a", "fault-consolidation", &request, &manager),
            Err(Error::RecoveryRequired { ref code, .. }) if code == "WAL_RECOVERY_REQUIRED"
        ));
        assert!(
            controller.was_triggered(),
            "fault did not trigger: {point:?}"
        );
        assert!(!db.is_ready());
        assert_eq!(db.metrics().unwrap().commit_seq, old_head);
        assert_eq!(db.storage.head().unwrap().0, old_head);
        assert!(
            !db.memories("tenant-a", None)
                .unwrap()
                .iter()
                .any(|memory| memory.id == "fault-lesson")
        );
        drop(db);

        config.wal_faults = None;
        let reopened = Database::open(config).unwrap();
        let durable_frame = matches!(point, FaultPoint::BeforeDataSync | FaultPoint::Installed);
        assert_eq!(
            reopened.metrics().unwrap().commit_seq,
            old_head + u64::from(durable_frame)
        );
        let response = reopened
            .consolidate_memory("tenant-a", "fault-consolidation", &request, &manager)
            .unwrap();
        assert_eq!(response.commit_seq, old_head + 1);
        assert_eq!(response.idempotent_replay, durable_frame);
        let replay = reopened
            .consolidate_memory("tenant-a", "fault-consolidation", &request, &manager)
            .unwrap();
        assert!(replay.idempotent_replay);
        assert_eq!(replay.commit_seq, response.commit_seq);
        assert_eq!(replay.id, response.id);
        assert_eq!(
            reopened
                .memory_consolidation("tenant-a", &response.id)
                .unwrap()
                .target_memory_id,
            "fault-lesson"
        );
        assert_eq!(reopened.storage.head().unwrap().0, old_head + 1);
        assert_eq!(reopened.verify().unwrap().commit_seq, old_head + 1);
    }
}
