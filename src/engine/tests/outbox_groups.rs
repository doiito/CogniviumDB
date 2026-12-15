use super::*;

fn event(id: &str, tenant: &str, seq: u64) -> OutboxEvent {
    OutboxEvent {
        id: id.into(),
        tenant_id: tenant.into(),
        event_type: "resource.changed".into(),
        aggregate_id: id.into(),
        commit_seq: seq,
        created_at: 1_000,
        hook: None,
    }
}

fn resource(id: &str) -> ResourceWriteRequest {
    ResourceWriteRequest {
        id: Some(id.into()),
        payload: ResourcePayload::Entity {
            canonical_id: format!("entity:{id}"),
            entity_type: "outbox-contract".into(),
            state: "ready".into(),
            aliases: Vec::new(),
        },
        attributes: BTreeMap::new(),
        expected_version: None,
    }
}

#[test]
fn sequence_cursor_never_splits_one_commit_group_at_page_boundary() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    {
        let mut state = db.state.write().unwrap();
        for item in [
            event("business", "tenant-a", 1),
            event("foreign", "tenant-b", 1),
            event("security", "tenant-a", 1),
            event("next", "tenant-a", 2),
        ] {
            state.delivery.outbox.push(item);
        }
    }
    let plain = db.outbox("tenant-a", 0, 1).unwrap();
    assert_eq!(
        plain
            .iter()
            .map(|item| item.id.as_str())
            .collect::<Vec<_>>(),
        ["business", "security"]
    );
    let consumer = db
        .outbox_for_consumer("tenant-a", "consumer-a", None, 1)
        .unwrap();
    assert_eq!(
        consumer
            .iter()
            .map(|item| item.id.as_str())
            .collect::<Vec<_>>(),
        ["business", "security"]
    );
    assert_eq!(db.outbox("tenant-a", 1, 1).unwrap()[0].id, "next");
    assert!(db.outbox("tenant-a", 0, 0).unwrap().is_empty());
}

#[test]
fn boundary_group_can_exceed_limit_by_one_but_three_events_are_corrupt() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    {
        let mut state = db.state.write().unwrap();
        for item in [
            event("solo", "tenant-a", 1),
            event("business", "tenant-a", 2),
            event("security", "tenant-a", 2),
            event("next", "tenant-a", 3),
        ] {
            state.delivery.outbox.push(item);
        }
    }
    let page = db.outbox("tenant-a", 0, 2).unwrap();
    assert_eq!(
        page.iter().map(|item| item.id.as_str()).collect::<Vec<_>>(),
        ["solo", "business", "security"]
    );
    assert_eq!(db.outbox("tenant-a", 2, 1).unwrap()[0].id, "next");
    {
        let mut state = db.state.write().unwrap();
        let mut events = state.delivery.outbox.to_vec();
        events.insert(3, event("unexpected-third", "tenant-a", 2));
        state.delivery.outbox = Default::default();
        for item in events {
            state.delivery.outbox.push(item);
        }
    }
    assert!(matches!(
        db.outbox("tenant-a", 1, 1),
        Err(Error::Corruption { .. })
    ));
}

#[test]
fn durable_consumer_cursors_are_independent_tenant_scoped_and_idempotent() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let first = db
        .upsert_resource("tenant-a", "resource-a-1", &resource("resource-a-1"))
        .unwrap();
    let second = db
        .upsert_resource("tenant-a", "resource-a-2", &resource("resource-a-2"))
        .unwrap();
    let foreign = db
        .upsert_resource("tenant-b", "resource-b-1", &resource("resource-b-1"))
        .unwrap();

    let tenant_a = db
        .outbox_for_consumer("tenant-a", "shared", None, 100)
        .unwrap();
    let tenant_b = db
        .outbox_for_consumer("tenant-b", "shared", None, 100)
        .unwrap();
    assert_eq!(
        tenant_a
            .iter()
            .map(|item| item.commit_seq)
            .collect::<Vec<_>>(),
        [first.commit_seq, second.commit_seq]
    );
    assert_eq!(
        tenant_b
            .iter()
            .map(|item| item.commit_seq)
            .collect::<Vec<_>>(),
        [foreign.commit_seq]
    );
    assert!(tenant_a.iter().all(|item| item.tenant_id == "tenant-a"));
    assert!(tenant_b.iter().all(|item| item.tenant_id == "tenant-b"));

    db.ack_outbox(
        "tenant-a",
        "ack-shared-a-1",
        &OutboxAckRequest {
            consumer: "shared".into(),
            acknowledged_seq: first.commit_seq,
        },
    )
    .unwrap();
    assert_eq!(
        db.outbox_for_consumer("tenant-a", "shared", None, 100)
            .unwrap()
            .iter()
            .map(|item| item.commit_seq)
            .collect::<Vec<_>>(),
        [second.commit_seq]
    );
    assert_eq!(
        db.outbox_for_consumer("tenant-b", "shared", None, 100)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        db.outbox_for_consumer("tenant-a", "independent", None, 100)
            .unwrap()
            .len(),
        2
    );

    let acknowledged = db
        .ack_outbox(
            "tenant-a",
            "ack-independent-a-2",
            &OutboxAckRequest {
                consumer: "independent".into(),
                acknowledged_seq: second.commit_seq,
            },
        )
        .unwrap();
    let replay = db
        .ack_outbox(
            "tenant-a",
            "ack-independent-a-2",
            &OutboxAckRequest {
                consumer: "independent".into(),
                acknowledged_seq: second.commit_seq,
            },
        )
        .unwrap();
    assert_eq!(acknowledged.commit_seq, replay.commit_seq);
    assert!(replay.idempotent_replay);
    assert!(matches!(
        db.ack_outbox(
            "tenant-a",
            "ack-independent-backwards",
            &OutboxAckRequest {
                consumer: "independent".into(),
                acknowledged_seq: first.commit_seq,
            },
        ),
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        db.ack_outbox(
            "tenant-a",
            "ack-shared-beyond-head",
            &OutboxAckRequest {
                consumer: "shared".into(),
                acknowledged_seq: u64::MAX,
            },
        ),
        Err(Error::Conflict(_))
    ));
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(root.path())).unwrap();
    assert_eq!(
        reopened
            .outbox_for_consumer("tenant-a", "shared", None, 100)
            .unwrap()
            .iter()
            .map(|item| item.commit_seq)
            .collect::<Vec<_>>(),
        [second.commit_seq]
    );
    assert!(
        reopened
            .outbox_for_consumer("tenant-a", "independent", None, 100)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        reopened
            .outbox_for_consumer("tenant-b", "shared", None, 100)
            .unwrap()
            .iter()
            .map(|item| item.commit_seq)
            .collect::<Vec<_>>(),
        [foreign.commit_seq]
    );
}
