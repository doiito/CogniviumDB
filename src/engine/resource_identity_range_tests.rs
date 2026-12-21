use super::*;

fn database() -> (tempfile::TempDir, Database) {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    (root, db)
}
fn put(db: &Database, tenant: &str, id: &str) {
    db.upsert_resource(
        tenant,
        id,
        &ResourceWriteRequest {
            id: Some(id.into()),
            payload: ResourcePayload::Resource {
                iri: format!("urn:{id}"),
                types: vec![],
                scope: "test".into(),
            },
            attributes: BTreeMap::new(),
            expected_version: None,
        },
    )
    .unwrap();
}
fn request() -> ResourceIdentityRangeRequest {
    ResourceIdentityRangeRequest {
        after: "member-".into(),
        upper_exclusive: "member.".into(),
        limit: 2,
        snapshot_seq: None,
        deadline_ms: 1000,
        max_identity_bytes: 4096,
    }
}
#[test]
fn bounded_range_seeks_scope_and_preserves_order() {
    let (_root, db) = database();
    for id in ["aaa", "member-1", "member-2", "member-3", "member-z", "zzz"] {
        put(&db, "range-a", id);
    }
    put(&db, "range-b", "member-hidden");
    let a = db.resource_identity_range("range-a", &request()).unwrap();
    assert_eq!(a.ids, ["member-1", "member-2"]);
    assert_eq!(a.visited, 2);
    assert!(a.tenant_identity_checked);
    let b = db
        .resource_identity_range(
            "range-a",
            &ResourceIdentityRangeRequest {
                after: a.ids.last().unwrap().clone(),
                ..request()
            },
        )
        .unwrap();
    assert_eq!(b.ids, ["member-3", "member-z"]);
    assert_eq!(b.visited, 2);
    let c = db
        .resource_identity_range(
            "range-a",
            &ResourceIdentityRangeRequest {
                after: "member-z".into(),
                ..request()
            },
        )
        .unwrap();
    assert!(c.ids.is_empty());
    assert!(c.visited <= 1);
    assert!(
        db.resource_identity_range("missing", &request())
            .unwrap()
            .ids
            .is_empty()
    );
}
#[test]
fn historical_candidates_are_not_authority_and_reopen_recovers_directory() {
    let (root, db) = database();
    put(&db, "range-a", "member-1");
    let at = db
        .resource_identity_range("range-a", &request())
        .unwrap()
        .snapshot_seq;
    put(&db, "range-a", "member-2");
    drop(db);
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let page = db
        .resource_identity_range(
            "range-a",
            &ResourceIdentityRangeRequest {
                snapshot_seq: Some(at),
                ..request()
            },
        )
        .unwrap();
    assert_eq!(page.snapshot_seq, at);
    assert!(page.directory_seq > at);
    assert_eq!(page.ids, ["member-1", "member-2"]);
    assert!(db.resource("range-a", "member-2", Some(at)).is_err());
    assert!(
        db.resource_identity_range(
            "range-a",
            &ResourceIdentityRangeRequest {
                snapshot_seq: Some(u64::MAX),
                ..request()
            }
        )
        .is_err()
    );
}
#[test]
fn byte_and_input_rejections_release_memory_and_next_read_succeeds() {
    let (_root, db) = database();
    put(&db, "range-a", "member-1");
    for invalid in [
        ResourceIdentityRangeRequest {
            max_identity_bytes: 1,
            ..request()
        },
        ResourceIdentityRangeRequest {
            limit: 0,
            ..request()
        },
        ResourceIdentityRangeRequest {
            deadline_ms: 0,
            ..request()
        },
        ResourceIdentityRangeRequest {
            after: "z".into(),
            ..request()
        },
    ] {
        assert!(db.resource_identity_range("range-a", &invalid).is_err());
    }
    assert_eq!(
        db.resource_identity_range("range-a", &request())
            .unwrap()
            .ids,
        ["member-1"]
    );
}

#[test]
fn engine_lock_wait_consumes_the_original_deadline() {
    let (_root, db) = database();
    let db = Arc::new(db);
    put(&db, "range-a", "member-1");
    let held = db.state.write().unwrap();
    let reader = Arc::clone(&db);
    let (send, receive) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        let result = reader.resource_identity_range(
            "range-a",
            &ResourceIdentityRangeRequest {
                deadline_ms: 25,
                ..request()
            },
        );
        send.send(result.map(|_| ())).unwrap();
    });
    let result = receive.recv_timeout(Duration::from_secs(2));
    drop(held);
    thread.join().unwrap();
    assert!(matches!(result.unwrap(), Err(Error::DeadlineExceeded)));
    assert_eq!(
        db.resource_identity_range("range-a", &request())
            .unwrap()
            .ids,
        ["member-1"]
    );
}

#[test]
fn bounded_claim_payload_rejects_before_decode_and_keeps_healthy_replay() {
    let (_root, db) = database();
    let receipt = db
        .ingest(
            "range-a",
            "claim-payload",
            ObservationInput {
                subject: "urn:bounded".into(),
                predicate: "value".into(),
                object: TypedValue::String("body".into()),
                valid_from: 0,
                valid_to: None,
                confidence: 1.0,
                evidence: EvidenceInput {
                    artifact_id: None,
                    artifact_uri: "fixture://range".into(),
                    content_hash: "hash".into(),
                    locator: "page=1".into(),
                    trust: 1.0,
                },
                text: "body".into(),
                embedding: vec![],
                context_hash: None,
                attributes: BTreeMap::new(),
            },
        )
        .unwrap();
    let req = ClaimPointReadRequest {
        ids: receipt.claim_ids.clone(),
        snapshot_seq: Some(receipt.commit_seq),
        deadline_ms: 1000,
    };
    assert!(matches!(
        db.claim_points_bounded_at("range-a", &req, 1),
        Err(Error::Backpressure { .. })
    ));
    let original = db.claim_points_bounded_at("range-a", &req, 65536).unwrap();
    assert_eq!(original.snapshot_seq, receipt.commit_seq);
    assert_eq!(
        original.claims[0].as_ref().unwrap().id,
        receipt.claim_ids[0]
    );
    assert!(original.authority_payload_bytes <= 65536);
}
