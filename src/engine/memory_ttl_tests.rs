use super::*;

const EXPIRY_SETUP_MARGIN_MILLIS: i64 = 5_000;
const BUSINESS_EPOCH_MILLIS: i64 = 1_700_000_000_000;

fn working(id: &str, expires_at: i64, expected_version: Option<u64>) -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some(id.into()),
        kind: MemoryKind::Working,
        agent_id: "agent-a".into(),
        content: serde_json::json!({"id": id}),
        text: format!("working memory {id}"),
        source_digest: None,
        provenance_ids: Vec::new(),
        event_time: None,
        expires_at: Some(expires_at),
        expected_version,
    }
}

#[test]
fn ttl_plan_memory_exact_boundary_is_retryable_and_refunded() {
    let state = State::default();
    let request = MemoryTtlReapRequest {
        cutoff: Some(BUSINESS_EPOCH_MILLIS),
        max_items: 2,
        ..MemoryTtlReapRequest::default()
    };
    let required = memory_ttl::ttl_plan_memory_upper_bytes(request.max_items).unwrap();
    assert!(required > 1);

    let insufficient = cognivium_common::SharedMemoryBudget::new(required - 1);
    let error = memory_ttl::plan_expired_memory_reap(
        &state,
        "tenant-a",
        "ttl-plan-boundary",
        &request,
        BUSINESS_EPOCH_MILLIS,
        cognivium_common::Deadline::after(std::time::Duration::from_secs(1)),
        Some(&insufficient),
    )
    .err()
    .expect("one byte below the planning bound must reject");
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "MEMORY_TTL_PLAN_MEMORY"
    ));
    assert_eq!(insufficient.usage().used, 0);

    let exact = cognivium_common::SharedMemoryBudget::new(required);
    let plan = memory_ttl::plan_expired_memory_reap(
        &state,
        "tenant-a",
        "ttl-plan-boundary",
        &request,
        BUSINESS_EPOCH_MILLIS,
        cognivium_common::Deadline::after(std::time::Duration::from_secs(1)),
        Some(&exact),
    )
    .unwrap();
    assert!(exact.usage().used > 0);
    assert!(exact.usage().used < required);
    assert_eq!(exact.usage().peak, required);
    assert_eq!(state.commit_seq, 0);
    drop(plan);
    assert_eq!(exact.usage().used, 0);
}

#[test]
fn ttl_reaper_pages_in_stable_order_is_tenant_scoped_and_recovers() {
    let clock = test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let directory = tempfile::tempdir().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("ttl-backup");
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let expiry = now_millis() + EXPIRY_SETUP_MARGIN_MILLIS;
    let mut before_delete = 0;
    for (tenant, id) in [
        ("tenant-a", "memory-c"),
        ("tenant-a", "memory-a"),
        ("tenant-a", "memory-b"),
        ("tenant-b", "memory-other"),
    ] {
        before_delete = db
            .upsert_memory(tenant, &format!("create-{id}"), &working(id, expiry, None))
            .unwrap()
            .commit_seq;
    }
    assert_eq!(db.metrics().unwrap().memory_expiration_entries, 4);
    clock.advance_to(expiry);

    let first = db
        .reap_expired_memories(
            "tenant-a",
            "ttl-page-1",
            &MemoryTtlReapRequest {
                cutoff: Some(expiry),
                max_items: 2,
                ..MemoryTtlReapRequest::default()
            },
        )
        .unwrap();
    assert_eq!(
        (first.scanned, first.reaped, first.concurrent_skips),
        (2, 2, 0)
    );
    assert_eq!(first.commit_seq, before_delete + 1);
    assert_eq!(first.last_commit_seq, Some(first.commit_seq));
    assert!(!first.idempotent_replay);
    assert_eq!(
        first
            .next_after
            .as_ref()
            .map(|cursor| cursor.memory_id.as_str()),
        Some("memory-b")
    );
    let second = db
        .reap_expired_memories(
            "tenant-a",
            "ttl-page-2",
            &MemoryTtlReapRequest {
                cutoff: Some(expiry),
                after: first.next_after.clone(),
                max_items: 2,
                ..MemoryTtlReapRequest::default()
            },
        )
        .unwrap();
    assert_eq!((second.scanned, second.reaped), (1, 1));
    assert_eq!(second.commit_seq, first.commit_seq + 1);
    assert!(second.next_after.is_none());
    assert!(db.memories("tenant-a", None).unwrap().is_empty());
    assert_eq!(db.memories("tenant-b", None).unwrap().len(), 0);

    let state = db.state.read().unwrap();
    assert_eq!(state.resource.memory_expirations.len(), 1);
    assert_eq!(
        state.resource.memories["memory-a"].system_from,
        first.commit_seq
    );
    assert_eq!(
        state.resource.memories["memory-b"].system_from,
        first.commit_seq
    );
    assert_eq!(
        state.resource.memories["memory-c"].system_from,
        second.commit_seq
    );
    assert_eq!(
        state
            .delivery
            .outbox
            .iter()
            .filter(|event| event.event_type == "memory.expiry_batch_committed")
            .count(),
        2
    );
    assert_eq!(
        state
            .delivery
            .audits
            .iter()
            .filter(|event| event.action == "memory.ttl_batch_reap")
            .count(),
        2
    );
    drop(state);

    let historical = db
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                snapshot_seq: Some(before_delete),
                effective_at: Some(expiry - 1),
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(historical.records.len(), 3);
    let metrics = db.metrics().unwrap();
    assert_eq!(metrics.memory_expiration_entries, 1);
    assert_eq!(metrics.memory_ttl_reaper_runs_total, 2);
    assert_eq!(metrics.memory_ttl_reaper_candidates_total, 3);
    assert_eq!(metrics.memory_ttl_reaper_reaped_total, 3);
    assert_eq!(metrics.memory_ttl_reaper_last_cutoff, expiry);
    assert_eq!(
        metrics.memory_ttl_reaper_last_commit_seq,
        second.last_commit_seq.unwrap()
    );

    let checkpoint = db.checkpoint().unwrap();
    assert_eq!(checkpoint.commit_seq, second.last_commit_seq.unwrap());
    db.backup(&backup).unwrap();
    drop(db);
    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let replay = reopened
        .reap_expired_memories(
            "tenant-a",
            "ttl-page-2",
            &MemoryTtlReapRequest {
                cutoff: Some(expiry),
                after: first.next_after,
                max_items: 2,
                ..MemoryTtlReapRequest::default()
            },
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, second.commit_seq);
    assert_eq!(replay.batch_id, second.batch_id);
    assert_eq!(replay.candidate_digest, second.candidate_digest);
    assert!(reopened.memories("tenant-a", None).unwrap().is_empty());
    assert_eq!(reopened.metrics().unwrap().memory_expiration_entries, 1);
    assert!(reopened.verify().is_ok());
    drop(reopened);
    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    assert!(restored.memories("tenant-a", None).unwrap().is_empty());
    assert_eq!(restored.metrics().unwrap().memory_expiration_entries, 1);
    assert!(restored.verify().is_ok());
}

#[test]
fn expiry_projection_tracks_renew_kind_change_and_explicit_delete() {
    let _clock = test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let first_expiry = now_millis() + 60_000;
    let second_expiry = first_expiry + 60_000;
    db.upsert_memory(
        "tenant-a",
        "create-working",
        &working("memory-a", first_expiry, None),
    )
    .unwrap();
    db.upsert_memory(
        "tenant-a",
        "renew-working",
        &working("memory-a", second_expiry, Some(1)),
    )
    .unwrap();
    {
        let state = db.state.read().unwrap();
        assert_eq!(state.resource.memory_expirations.len(), 1);
        assert_eq!(
            state.resource.memory_expirations.get(&(
                "tenant-a".into(),
                second_expiry,
                "memory-a".into()
            )),
            Some(&2)
        );
    }
    db.upsert_memory(
        "tenant-a",
        "promote-kind",
        &MemoryWriteRequest {
            id: Some("memory-a".into()),
            kind: MemoryKind::Episodic,
            agent_id: "agent-a".into(),
            content: serde_json::json!({"durable": true}),
            text: "durable episode".into(),
            source_digest: Some("sha256:12345678".into()),
            provenance_ids: Vec::new(),
            event_time: Some(1),
            expires_at: None,
            expected_version: Some(2),
        },
    )
    .unwrap();
    assert!(
        db.state
            .read()
            .unwrap()
            .resource
            .memory_expirations
            .is_empty()
    );

    let future = now_millis() + 60_000;
    db.upsert_memory(
        "tenant-a",
        "create-delete",
        &working("memory-b", future, None),
    )
    .unwrap();
    db.delete_memory(
        "tenant-a",
        "memory-b",
        "explicit-delete",
        &DeleteRequest {
            expected_version: 1,
            reason: "test".into(),
        },
    )
    .unwrap();
    assert!(
        db.state
            .read()
            .unwrap()
            .resource
            .memory_expirations
            .is_empty()
    );
}

#[test]
fn a_batch_reselects_under_the_commit_guard_and_cannot_delete_a_renewed_version() {
    let clock = test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let expiry = now_millis() + EXPIRY_SETUP_MARGIN_MILLIS;
    db.upsert_memory(
        "tenant-a",
        "create-race",
        &working("memory-race", expiry, None),
    )
    .unwrap();
    clock.advance_to(expiry);
    let (candidates, more) = db
        .select_expired_memory_candidates("tenant-a", expiry, None, 1)
        .unwrap();
    assert_eq!(candidates.len(), 1);
    assert!(!more);

    let renewed_expiry = now_millis() + 60_000;
    db.upsert_memory(
        "tenant-a",
        "renew-race",
        &working("memory-race", renewed_expiry, Some(1)),
    )
    .unwrap();
    let response = db
        .reap_expired_memories(
            "tenant-a",
            "ttl-renewed-empty-batch",
            &MemoryTtlReapRequest {
                cutoff: Some(expiry),
                max_items: 1,
                ..MemoryTtlReapRequest::default()
            },
        )
        .unwrap();
    assert_eq!((response.scanned, response.reaped), (0, 0));
    assert_eq!(response.commit_seq, 3);
    let memories = db.memories("tenant-a", None).unwrap();
    assert_eq!(memories.len(), 1);
    assert_eq!(memories[0].version, 2);
    assert_eq!(memories[0].expires_at, Some(renewed_expiry));
}

#[test]
fn ttl_request_bounds_future_cutoff_and_internal_idempotency_namespace() {
    let _clock = test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let now = now_millis();
    for request in [
        MemoryTtlReapRequest {
            cutoff: Some(now + 1),
            ..MemoryTtlReapRequest::default()
        },
        MemoryTtlReapRequest {
            max_items: 0,
            ..MemoryTtlReapRequest::default()
        },
        MemoryTtlReapRequest {
            max_items: 1_001,
            ..MemoryTtlReapRequest::default()
        },
        MemoryTtlReapRequest {
            deadline_ms: 0,
            ..MemoryTtlReapRequest::default()
        },
        MemoryTtlReapRequest {
            deadline_ms: 60_001,
            ..MemoryTtlReapRequest::default()
        },
        MemoryTtlReapRequest {
            after: Some(MemoryExpiryCursor {
                expires_at: now,
                memory_id: String::new(),
            }),
            ..MemoryTtlReapRequest::default()
        },
    ] {
        assert!(request.validate(now).is_err());
    }
    assert!(
        validate_integration_identity("tenant-a", "__cognivium_internal/memory_ttl/v1/not-allowed")
            .is_err()
    );
    assert!(
        MemoryTtlReapRequest {
            after: Some(MemoryExpiryCursor {
                expires_at: i64::MIN,
                memory_id: "x".repeat(MAX_IDENTIFIER_BYTES + 1),
            }),
            ..MemoryTtlReapRequest::default()
        }
        .validate(now)
        .is_err()
    );
    assert!(
        working(
            &"x".repeat(MAX_IDENTIFIER_BYTES + 1),
            now.saturating_add(60_000),
            None
        )
        .validate(now)
        .is_err()
    );
}

#[test]
fn concurrent_ttl_workers_commit_exactly_one_tombstone() {
    let clock = test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
    let expiry = now_millis() + EXPIRY_SETUP_MARGIN_MILLIS;
    db.upsert_memory(
        "tenant-a",
        "ttl-concurrent-create",
        &working("memory-concurrent", expiry, None),
    )
    .unwrap();
    clock.advance_to(expiry);
    let barrier = Arc::new(std::sync::Barrier::new(3));
    let workers = (0..2)
        .map(|_| {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                let _clock = test_clock::ClockGuard::install(expiry);
                barrier.wait();
                db.reap_expired_memories(
                    "tenant-a",
                    "ttl-concurrent-batch",
                    &MemoryTtlReapRequest {
                        cutoff: Some(expiry),
                        max_items: 1,
                        deadline_ms: 60_000,
                        ..MemoryTtlReapRequest::default()
                    },
                )
                .unwrap()
            })
        })
        .collect::<Vec<_>>();
    barrier.wait();
    let responses = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect::<Vec<_>>();
    assert!(responses.iter().all(|response| response.reaped == 1));
    assert_eq!(responses[0].commit_seq, responses[1].commit_seq);
    assert_eq!(responses[0].batch_id, responses[1].batch_id);
    assert_eq!(
        responses
            .iter()
            .filter(|response| response.idempotent_replay)
            .count(),
        1
    );
    let state = db.state.read().unwrap();
    assert_eq!(
        state
            .delivery
            .audits
            .iter()
            .filter(|event| event.action == "memory.ttl_batch_reap")
            .count(),
        1
    );
    assert_eq!(
        state
            .delivery
            .outbox
            .iter()
            .filter(|event| event.event_type == "memory.expiry_batch_committed")
            .count(),
        1
    );
}

#[test]
fn empty_batch_commits_once_replays_exactly_and_rejects_request_drift() {
    let _clock = test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let request = MemoryTtlReapRequest {
        cutoff: Some(i64::MIN),
        max_items: 7,
        ..MemoryTtlReapRequest::default()
    };
    let first = db
        .reap_expired_memories("tenant-a", "ttl-empty", &request)
        .unwrap();
    assert_eq!((first.scanned, first.reaped), (0, 0));
    assert_eq!(first.commit_seq, 1);
    assert_eq!(first.last_commit_seq, Some(1));
    assert!(first.next_after.is_none());
    assert!(!first.idempotent_replay);
    let legacy = db.test_integration_record(first.commit_seq).unwrap();
    assert_eq!(legacy.format_version, 1);
    assert!(legacy.outbox.as_ref().unwrap().hook.is_none());
    assert!(legacy.supported_format_pair());

    let replay = db
        .reap_expired_memories("tenant-a", "ttl-empty", &request)
        .unwrap();
    assert!(replay.idempotent_replay);
    let mut expected = first.clone();
    expected.idempotent_replay = true;
    assert_eq!(replay, expected);
    assert_eq!(db.metrics().unwrap().commit_seq, 1);

    let changed = MemoryTtlReapRequest {
        max_items: 8,
        ..request.clone()
    };
    assert!(matches!(
        db.reap_expired_memories("tenant-a", "ttl-empty", &changed),
        Err(Error::Conflict(message)) if message.contains("different request")
    ));
    assert_eq!(db.metrics().unwrap().commit_seq, 1);

    let state = db.state.read().unwrap();
    assert_eq!(
        state
            .delivery
            .audits
            .iter()
            .filter(|event| event.action == "memory.ttl_batch_reap")
            .count(),
        1
    );
    assert_eq!(
        state
            .delivery
            .outbox
            .iter()
            .filter(|event| event.event_type == "memory.expiry_batch_committed")
            .count(),
        1
    );
    drop(state);
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let replay_after_restart = reopened
        .reap_expired_memories("tenant-a", "ttl-empty", &request)
        .unwrap();
    assert_eq!(replay_after_restart, expected);
    assert_eq!(reopened.metrics().unwrap().commit_seq, 1);
    assert!(reopened.verify().is_ok());
}

#[test]
fn expiry_batch_validation_is_all_or_nothing_when_a_later_target_is_invalid() {
    let _clock = test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let expiry = now_millis() + 60_000;
    for id in ["memory-a", "memory-b"] {
        db.upsert_memory(
            "tenant-a",
            &format!("create-{id}"),
            &working(id, expiry, None),
        )
        .unwrap();
    }

    let batch = MemoryExpiryBatch {
        batch_id: "test-invalid-second-target".into(),
        request_digest: "request".into(),
        candidate_digest: "candidate".into(),
        requested_cutoff: Some(expiry),
        cutoff: expiry,
        after: None,
        max_items: 2,
        deadline_ms: 1_000,
        transitions: vec![
            MemoryExpiryTransition {
                memory_id: "memory-a".into(),
                expected_version: 1,
                expected_expires_at: expiry,
            },
            MemoryExpiryTransition {
                memory_id: "memory-b".into(),
                expected_version: 2,
                expected_expires_at: expiry,
            },
        ],
        next_after: None,
    };
    let mut state = db.state.write().unwrap();
    let before_memories = state.resource.memories.clone();
    let before_versions = state.resource.memory_versions.clone();
    let before_expirations = state.resource.memory_expirations.clone();

    assert!(matches!(
        memory_ttl::apply_expiry_batch(&mut state, "tenant-a", 3, &batch),
        Err(Error::Corruption { reason, .. }) if reason.contains("memory-b")
    ));
    assert_eq!(state.resource.memories, before_memories);
    assert_eq!(state.resource.memory_versions, before_versions);
    assert_eq!(state.resource.memory_expirations, before_expirations);
}

#[test]
fn corrupt_later_target_is_rejected_before_wal_append() {
    let clock = test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let expiry = now_millis() + 500;
    for id in ["memory-a", "memory-b"] {
        db.upsert_memory(
            "tenant-a",
            &format!("create-{id}"),
            &working(id, expiry, None),
        )
        .unwrap();
    }
    clock.advance_to(expiry);
    db.state
        .write()
        .unwrap()
        .resource
        .memories
        .get_mut("memory-b")
        .unwrap()
        .version = 2;

    assert!(matches!(
        db.reap_expired_memories(
            "tenant-a",
            "ttl-corrupt-later-target",
            &MemoryTtlReapRequest {
                cutoff: Some(expiry),
                max_items: 2,
                ..MemoryTtlReapRequest::default()
            },
        ),
        Err(Error::Corruption { reason, .. }) if reason.contains("memory-b")
    ));
    assert_eq!(db.metrics().unwrap().commit_seq, 2);
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_eq!(reopened.metrics().unwrap().commit_seq, 2);
    let state = reopened.state.read().unwrap();
    assert_eq!(state.resource.memories["memory-a"].version, 1);
    assert_eq!(state.resource.memories["memory-b"].version, 1);
    assert!(!state.resource.memories["memory-a"].deleted);
    assert!(!state.resource.memories["memory-b"].deleted);
    assert!(state.resource.memory_ttl_idempotency.is_empty());
    assert!(
        state
            .delivery
            .audits
            .iter()
            .all(|event| event.action != "memory.ttl_batch_reap")
    );
}

#[test]
fn expiry_projection_verifier_rejects_missing_and_wrong_entries() {
    let _clock = test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let record = MemoryRecord {
        id: "memory-a".into(),
        tenant_id: "tenant-a".into(),
        kind: MemoryKind::Working,
        agent_id: "agent-a".into(),
        content: serde_json::json!({"test": true}),
        text: "test".into(),
        source_digest: None,
        provenance_ids: Vec::new(),
        event_time: None,
        expires_at: Some(10),
        version: 1,
        system_from: 1,
        system_to: None,
        deleted: false,
        derivation: None,
    };
    let mut state = State::default();
    state
        .resource
        .memories
        .insert(record.id.clone(), record.clone());
    assert!(memory_ttl::verify_expiration_projection(&state).is_err());
    state
        .resource
        .memory_expirations
        .insert(("tenant-a".into(), 10, "memory-a".into()), 2);
    assert!(memory_ttl::verify_expiration_projection(&state).is_err());
    state
        .resource
        .memory_expirations
        .insert(("tenant-a".into(), 10, "memory-a".into()), 1);
    assert!(memory_ttl::verify_expiration_projection(&state).is_ok());
}

#[cfg(feature = "fault-injection")]
#[test]
fn ttl_reaper_wal_uncertainty_recovers_and_retry_converges() {
    use cognivium_wal::{FaultAction, FaultController, FaultPoint};

    let clock = test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let directory = tempfile::tempdir().unwrap();
    let controller = FaultController::default();
    let mut config = DatabaseConfig::new(directory.path());
    config.wal_faults = Some(controller.clone());
    let db = Database::open(config.clone()).unwrap();
    let expiry = now_millis() + EXPIRY_SETUP_MARGIN_MILLIS;
    db.upsert_memory(
        "tenant-a",
        "ttl-fault-create",
        &working("memory-fault", expiry, None),
    )
    .unwrap();
    clock.advance_to(expiry);
    controller
        .arm(FaultPoint::BeforeDataSync, 1, FaultAction::Error)
        .unwrap();
    assert!(matches!(
        db.reap_expired_memories(
            "tenant-a",
            "ttl-fault-batch",
            &MemoryTtlReapRequest {
                cutoff: Some(expiry),
                max_items: 1,
                ..MemoryTtlReapRequest::default()
            }
        ),
        Err(Error::RecoveryRequired { code, .. }) if code == "WAL_RECOVERY_REQUIRED"
    ));
    assert_eq!(db.metrics().unwrap().memory_ttl_reaper_failures_total, 1);
    drop(db);

    config.wal_faults = None;
    let reopened = Database::open(config).unwrap();
    let retry = reopened
        .reap_expired_memories(
            "tenant-a",
            "ttl-fault-batch",
            &MemoryTtlReapRequest {
                cutoff: Some(expiry),
                max_items: 1,
                ..MemoryTtlReapRequest::default()
            },
        )
        .unwrap();
    assert!(retry.reaped <= 1);
    assert!(reopened.memories("tenant-a", None).unwrap().is_empty());
    assert_eq!(reopened.metrics().unwrap().memory_expiration_entries, 0);
    assert!(reopened.verify().is_ok());
}

#[test]
fn exact_expiry_creation_and_future_cutoff_remain_rejected_without_publication() {
    let clock = test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let directory = tempfile::tempdir().unwrap();
    let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let expiry = now_millis() + 500;
    database
        .upsert_memory(
            "tenant-a",
            "before-expiry",
            &working("before", expiry, None),
        )
        .unwrap();
    clock.advance_to(expiry);
    assert!(matches!(
        database.upsert_memory("tenant-a", "at-expiry", &working("at", expiry, None)),
        Err(Error::InvalidInput(message)) if message.contains("expiry must be in the future")
    ));
    assert!(matches!(
        database.reap_expired_memories(
            "tenant-a",
            "future-cutoff",
            &MemoryTtlReapRequest {
                cutoff: Some(expiry + 1),
                ..Default::default()
            }
        ),
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(database.metrics().unwrap().commit_seq, 1);
    assert_eq!(database.metrics().unwrap().memory_expiration_entries, 1);
    let reaped = database
        .reap_expired_memories(
            "tenant-a",
            "at-cutoff",
            &MemoryTtlReapRequest {
                cutoff: Some(expiry),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(reaped.reaped, 1);
    assert_eq!(reaped.commit_seq, 2);
    assert!(database.verify().unwrap().valid);
}
