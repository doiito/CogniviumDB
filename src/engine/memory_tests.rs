use super::*;

fn memory(
    id: &str,
    kind: MemoryKind,
    agent: &str,
    text: &str,
    event_time: Option<i64>,
    expected_version: Option<u64>,
) -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some(id.into()),
        kind,
        agent_id: agent.into(),
        content: serde_json::json!({"text": text}),
        text: text.into(),
        source_digest: (kind != MemoryKind::Working).then(|| "sha256:12345678".into()),
        provenance_ids: Vec::new(),
        event_time,
        expires_at: (kind == MemoryKind::Working).then(|| now_millis() + 60_000),
        expected_version,
    }
}

#[test]
fn memory_search_is_historical_tenant_ttl_text_time_and_order_exact() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let first = db
        .upsert_memory(
            "tenant-a",
            "memory-first",
            &memory(
                "memory-a",
                MemoryKind::Episodic,
                "agent-a",
                "服务器 inspection started",
                Some(100),
                None,
            ),
        )
        .unwrap();
    let second = db
        .upsert_memory(
            "tenant-a",
            "memory-second",
            &memory(
                "memory-a",
                MemoryKind::Episodic,
                "agent-a",
                "服务器 inspection completed",
                Some(200),
                Some(1),
            ),
        )
        .unwrap();
    db.upsert_memory(
        "tenant-a",
        "memory-reflection",
        &memory(
            "memory-b",
            MemoryKind::Reflective,
            "agent-b",
            "inspection lesson",
            Some(150),
            None,
        ),
    )
    .unwrap();
    db.upsert_memory(
        "tenant-b",
        "memory-other-tenant",
        &memory(
            "memory-c",
            MemoryKind::Episodic,
            "agent-a",
            "服务器 inspection completed",
            Some(250),
            None,
        ),
    )
    .unwrap();

    let historical = db
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                snapshot_seq: Some(first.commit_seq),
                effective_at: Some(now_millis()),
                trace: true,
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(historical.records.len(), 1);
    assert_eq!(historical.records[0].version, 1);
    assert_eq!(historical.records[0].event_time, Some(100));
    assert_eq!(
        historical.trace.unwrap().access_operator,
        "authority_version_scan"
    );

    let current = db
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                agent_id: Some("agent-a".into()),
                kinds: vec![MemoryKind::Episodic],
                text: Some("服务器 completed".into()),
                event_from: Some(200),
                event_to: Some(201),
                snapshot_seq: Some(second.commit_seq + 1),
                effective_at: Some(now_millis()),
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(current.records.len(), 1);
    assert_eq!(current.records[0].id, "memory-a");
    assert_eq!(current.records[0].version, 2);

    let any = db
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                text: Some("missing lesson".into()),
                text_mode: MemoryTextMode::Any,
                effective_at: Some(now_millis()),
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(any.records.len(), 1);
    assert_eq!(any.records[0].id, "memory-b");

    db.delete_memory(
        "tenant-a",
        "memory-a",
        "memory-delete",
        &DeleteRequest {
            expected_version: 2,
            reason: "test deletion".into(),
        },
    )
    .unwrap();
    assert!(
        db.search_memories("tenant-a", &MemorySearchRequest::default())
            .unwrap()
            .records
            .iter()
            .all(|record| record.id != "memory-a")
    );
    assert_eq!(
        db.search_memories(
            "tenant-a",
            &MemorySearchRequest {
                snapshot_seq: Some(second.commit_seq),
                effective_at: Some(now_millis()),
                ..MemorySearchRequest::default()
            },
        )
        .unwrap()
        .records
        .iter()
        .filter(|record| record.id == "memory-a")
        .count(),
        1
    );

    drop(db);
    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let recovered_history = reopened
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                snapshot_seq: Some(second.commit_seq),
                effective_at: Some(now_millis()),
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(recovered_history.records.len(), 1);
    assert_eq!(recovered_history.records[0].id, "memory-a");
    assert_eq!(recovered_history.records[0].event_time, Some(200));
    assert!(
        reopened
            .search_memories("tenant-a", &MemorySearchRequest::default())
            .unwrap()
            .records
            .iter()
            .all(|record| record.id != "memory-a")
    );
}

#[test]
fn memory_search_validation_and_candidate_budget_fail_closed() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.upsert_memory(
        "tenant-a",
        "memory-one",
        &memory(
            "memory-a",
            MemoryKind::Procedural,
            "agent-a",
            "step one",
            Some(1),
            None,
        ),
    )
    .unwrap();
    db.upsert_memory(
        "tenant-a",
        "memory-two",
        &memory(
            "memory-b",
            MemoryKind::Procedural,
            "agent-a",
            "step two",
            Some(2),
            None,
        ),
    )
    .unwrap();

    assert!(matches!(
        db.search_memories(
            "tenant-a",
            &MemorySearchRequest {
                max_candidates: 1,
                ..MemorySearchRequest::default()
            }
        ),
        Err(Error::Backpressure { code, .. }) if code == "MEMORY_CANDIDATE_BUDGET"
    ));
    for request in [
        MemorySearchRequest {
            event_from: Some(2),
            event_to: Some(2),
            ..MemorySearchRequest::default()
        },
        MemorySearchRequest {
            text: Some("   ".into()),
            ..MemorySearchRequest::default()
        },
        MemorySearchRequest {
            snapshot_seq: Some(u64::MAX),
            ..MemorySearchRequest::default()
        },
    ] {
        assert!(db.search_memories("tenant-a", &request).is_err());
    }
}
