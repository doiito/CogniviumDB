use super::*;

const EXPIRY_SETUP_MARGIN_MILLIS: i64 = 5_000;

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

fn wait_until(timestamp: i64) {
    while now_millis() < timestamp {
        std::thread::yield_now();
    }
}

#[test]
fn ttl_reaper_pages_in_stable_order_is_tenant_scoped_and_recovers() {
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
    wait_until(expiry);

    let first = db
        .reap_expired_memories(
            "tenant-a",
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
            &MemoryTtlReapRequest {
                cutoff: Some(expiry),
                after: first.next_after,
                max_items: 2,
                ..MemoryTtlReapRequest::default()
            },
        )
        .unwrap();
    assert_eq!((second.scanned, second.reaped), (1, 1));
    assert!(second.next_after.is_none());
    assert!(db.memories("tenant-a", None).unwrap().is_empty());
    assert_eq!(db.memories("tenant-b", None).unwrap().len(), 0);

    let state = db.state.read().unwrap();
    assert_eq!(state.resource.memory_expirations.len(), 1);
    assert_eq!(
        state
            .delivery
            .outbox
            .iter()
            .filter(|event| event.event_type == "memory.expired")
            .count(),
        3
    );
    assert_eq!(
        state
            .delivery
            .audits
            .iter()
            .filter(|event| event.action == "memory.ttl_reap")
            .count(),
        3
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
fn stale_expiry_candidate_cannot_delete_a_renewed_version() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let expiry = now_millis() + EXPIRY_SETUP_MARGIN_MILLIS;
    db.upsert_memory(
        "tenant-a",
        "create-race",
        &working("memory-race", expiry, None),
    )
    .unwrap();
    wait_until(expiry);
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
    assert!(
        db.reap_expired_memory_candidate("tenant-a", expiry, &candidates[0])
            .unwrap()
            .is_none()
    );
    let memories = db.memories("tenant-a", None).unwrap();
    assert_eq!(memories.len(), 1);
    assert_eq!(memories[0].version, 2);
    assert_eq!(memories[0].expires_at, Some(renewed_expiry));
}

#[test]
fn ttl_request_bounds_future_cutoff_and_internal_idempotency_namespace() {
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
    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
    let expiry = now_millis() + EXPIRY_SETUP_MARGIN_MILLIS;
    db.upsert_memory(
        "tenant-a",
        "ttl-concurrent-create",
        &working("memory-concurrent", expiry, None),
    )
    .unwrap();
    wait_until(expiry);
    let barrier = Arc::new(std::sync::Barrier::new(3));
    let workers = (0..2)
        .map(|_| {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                db.reap_expired_memories(
                    "tenant-a",
                    &MemoryTtlReapRequest {
                        cutoff: Some(expiry),
                        max_items: 1,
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
    assert_eq!(
        responses
            .iter()
            .map(|response| response.reaped)
            .sum::<usize>(),
        1
    );
    let state = db.state.read().unwrap();
    assert_eq!(
        state
            .delivery
            .audits
            .iter()
            .filter(|event| event.action == "memory.ttl_reap")
            .count(),
        1
    );
    assert_eq!(
        state
            .delivery
            .outbox
            .iter()
            .filter(|event| event.event_type == "memory.expired")
            .count(),
        1
    );
}

#[test]
fn expiry_projection_verifier_rejects_missing_and_wrong_entries() {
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
    wait_until(expiry);
    controller
        .arm(FaultPoint::BeforeDataSync, 1, FaultAction::Error)
        .unwrap();
    assert!(matches!(
        db.reap_expired_memories(
            "tenant-a",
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
