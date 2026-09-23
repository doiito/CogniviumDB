use super::*;

fn query_request(cypher: &str) -> QueryRequest {
    QueryRequest {
        cypher: cypher.into(),
        parameters: BTreeMap::new(),
        valid_time: Some(1),
        max_rows: 100,
        max_scan_rows: 10_000,
        max_join_build_rows: 1_000,
        max_path_frontier: 1_000,
        max_expanded_edges: 10_000,
        max_sort_rows: 1_000,
        deadline_ms: 10_000,
        consistency: "strict".into(),
    }
}

fn resource_request(number: usize) -> ResourceWriteRequest {
    ResourceWriteRequest {
        id: Some(format!("query-page-{number:03}")),
        payload: ResourcePayload::Resource {
            iri: format!("urn:query-page:{number}"),
            types: vec!["query-page".into()],
            scope: "test".into(),
        },
        attributes: BTreeMap::from([("ordinal".into(), serde_json::json!(number))]),
        expected_version: None,
    }
}

fn relationship_observation(number: usize) -> ObservationInput {
    ObservationInput {
        subject: format!("query-page-{number:03}"),
        predicate: "references".into(),
        object: TypedValue::Resource(format!("query-page-{number:03}")),
        valid_from: 0,
        valid_to: None,
        confidence: 0.99,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: format!("urn:query-page:evidence:{number}"),
            content_hash: format!("sha256:query-page-{number:03}"),
            locator: "record:1".into(),
            trust: 0.99,
        },
        text: format!("query page relationship {number}"),
        embedding: Vec::new(),
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

fn populated_database(count: usize) -> (tempfile::TempDir, Database) {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for number in 0..count {
        db.upsert_resource(
            "tenant-a",
            &format!("query-page-write-{number}"),
            &resource_request(number),
        )
        .unwrap();
    }
    (directory, db)
}

fn collect_pages(
    db: &Database,
    tenant: &str,
    query: QueryRequest,
    page_rows: usize,
) -> (Vec<serde_json::Value>, Vec<QueryPageReceipt>) {
    let mut request = QueryPageRequest {
        query: Some(query),
        continuation: None,
        page_rows: Some(page_rows),
    };
    let mut rows = Vec::new();
    let mut receipts = Vec::new();
    loop {
        let response = db.query_page(tenant, &request).unwrap();
        rows.extend(response.rows.clone());
        receipts.push(response.receipt.clone());
        let Some(continuation) = response.continuation.clone() else {
            assert!(response.complete);
            break;
        };
        assert!(!response.complete);
        request = QueryPageRequest {
            query: None,
            continuation: Some(continuation),
            page_rows: None,
        };
    }
    (rows, receipts)
}

#[test]
fn query_pages_equal_atomic_fixed_snapshot_with_global_skip_and_limit() {
    let (_directory, db) = populated_database(41);
    let request = query_request("MATCH (r:Resource) RETURN r.id SKIP 7 LIMIT 19");
    let expected = db.query("tenant-a", &request).unwrap().rows;
    let (actual, receipts) = collect_pages(&db, "tenant-a", request, 3);

    assert_eq!(actual, expected);
    assert_eq!(actual.len(), 19);
    assert!(receipts.len() >= 7);
    for (ordinal, receipt) in receipts.iter().enumerate() {
        assert_eq!(receipt.ordinal, u64::try_from(ordinal).unwrap());
        assert!(receipt.storage_typed_scan.as_ref().unwrap().pages > 0);
    }
    assert_eq!(receipts.last().unwrap().next_row_offset, 19);
    assert_eq!(db.metrics().unwrap().query_page_active_sessions, 1);
}

#[test]
fn page_capability_replay_is_idempotent_and_tenant_fenced() {
    let (_directory, db) = populated_database(12);
    let first = db
        .query_page(
            "tenant-a",
            &QueryPageRequest {
                query: Some(query_request("MATCH (r:Resource) RETURN r.id LIMIT 12")),
                continuation: None,
                page_rows: Some(4),
            },
        )
        .unwrap();
    let token = first.continuation.unwrap();
    let changed_size = db
        .query_page(
            "tenant-a",
            &QueryPageRequest {
                query: None,
                continuation: Some(token.clone()),
                page_rows: Some(5),
            },
        )
        .unwrap_err();
    assert!(
        matches!(changed_size, Error::CodedConflict { ref code, .. } if code == "QUERY_PAGE_REQUEST")
    );
    let continuation_request = QueryPageRequest {
        query: None,
        continuation: Some(token.clone()),
        page_rows: None,
    };
    let second = db.query_page("tenant-a", &continuation_request).unwrap();
    let replay = db.query_page("tenant-a", &continuation_request).unwrap();
    assert_eq!(replay.rows, second.rows);
    assert_eq!(replay.continuation, second.continuation);
    assert_eq!(replay.receipt, second.receipt);
    assert!(db.metrics().unwrap().query_page_replayed_pages_total > 0);

    let error = db
        .query_page(
            "tenant-b",
            &QueryPageRequest {
                query: None,
                continuation: Some(token),
                page_rows: None,
            },
        )
        .unwrap_err();
    assert!(matches!(error, Error::CodedConflict { ref code, .. } if code == "QUERY_PAGE_EXPIRED"));
}

#[test]
fn materialized_page_capability_survives_checkpoint_without_snapshot_drift() {
    let (_directory, db) = populated_database(24);
    let first = db
        .query_page(
            "tenant-a",
            &QueryPageRequest {
                query: Some(query_request("MATCH (r:Resource) RETURN r.id LIMIT 24")),
                continuation: None,
                page_rows: Some(5),
            },
        )
        .unwrap();
    let token = first.continuation.unwrap();
    db.upsert_resource(
        "tenant-a",
        "query-page-write-after-session",
        &resource_request(99),
    )
    .unwrap();
    db.checkpoint().unwrap();
    let second = db
        .query_page(
            "tenant-a",
            &QueryPageRequest {
                query: None,
                continuation: Some(token),
                page_rows: None,
            },
        )
        .unwrap();
    assert_eq!(second.rows.len(), 5);
    assert_eq!(second.snapshot_seq, first.snapshot_seq);
    assert!(
        !second.rows.iter().any(|row| {
            row.get("id") == Some(&serde_json::Value::String("query-page-099".into()))
        })
    );
}

#[test]
fn ordered_queries_preserve_atomic_order_and_malformed_requests_fail_closed() {
    let (_directory, db) = populated_database(3);
    let ordered = query_request("MATCH (r:Resource) RETURN r.id ORDER BY r.id DESC LIMIT 2");
    let expected = db.query("tenant-a", &ordered).unwrap().rows;
    let (actual, _) = collect_pages(&db, "tenant-a", ordered, 1);
    assert_eq!(actual, expected);

    let malformed = db
        .query_page(
            "tenant-a",
            &QueryPageRequest {
                query: None,
                continuation: None,
                page_rows: None,
            },
        )
        .unwrap_err();
    assert!(
        matches!(malformed, Error::CodedConflict { ref code, .. } if code == "QUERY_PAGE_REQUEST")
    );
    let oversized = db
        .query_page(
            "tenant-a",
            &QueryPageRequest {
                query: None,
                continuation: Some("x".repeat(65)),
                page_rows: None,
            },
        )
        .unwrap_err();
    assert!(
        matches!(oversized, Error::CodedConflict { ref code, .. } if code == "QUERY_PAGE_EXPIRED")
    );
    let invalid_page_rows = db
        .query_page(
            "tenant-a",
            &QueryPageRequest {
                query: Some(query_request("MATCH (r:Resource) RETURN r.id LIMIT 1")),
                continuation: None,
                page_rows: Some(0),
            },
        )
        .unwrap_err();
    assert!(
        matches!(invalid_page_rows, Error::CodedConflict { ref code, .. } if code == "QUERY_PAGE_REQUEST")
    );
    assert!(
        serde_json::from_value::<QueryPageRequest>(serde_json::json!({
            "continuation": "00000000-0000-4000-8000-000000000000",
            "unexpected": true
        }))
        .is_err()
    );
}

#[test]
fn empty_single_aggregate_explain_and_relationship_pages_match_atomic_queries() {
    let (_directory, db) = populated_database(3);

    for cypher in [
        "MATCH (r:Resource) WHERE r.id = 'absent' RETURN r.id LIMIT 3",
        "MATCH (r:Resource) RETURN r.id ORDER BY r.id LIMIT 2",
        "MATCH (r:Resource) RETURN COUNT(*) LIMIT 1",
        "EXPLAIN MATCH (r:Resource) RETURN r.id LIMIT 3",
    ] {
        let request = query_request(cypher);
        let expected = db.query("tenant-a", &request).unwrap();
        let response = db
            .query_page(
                "tenant-a",
                &QueryPageRequest {
                    query: Some(request),
                    continuation: None,
                    page_rows: Some(2),
                },
            )
            .unwrap();
        assert_eq!(response.mode, expected.mode);
        assert_eq!(response.snapshot_seq, expected.snapshot_seq);
        assert_eq!(response.rows, expected.rows);
        assert!(response.complete);
        assert!(response.continuation.is_none());
    }

    for number in 0..3 {
        db.ingest(
            "tenant-a",
            &format!("query-page-relationship-{number}"),
            relationship_observation(number),
        )
        .unwrap();
    }
    let relationship = query_request(
        "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN c.id, r.id ORDER BY r.id LIMIT 3",
    );
    let expected = db.query("tenant-a", &relationship).unwrap().rows;
    let (actual, receipts) = collect_pages(&db, "tenant-a", relationship, 1);
    assert_eq!(actual, expected);
    assert_eq!(actual.len(), 3);
    assert_eq!(receipts.len(), 3);
}

#[test]
fn session_capacity_is_admitted_before_a_second_snapshot() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.query_pages.maximum_sessions = 1;
    let db = Database::open(config).unwrap();
    for number in 0..4 {
        db.upsert_resource(
            "tenant-a",
            &format!("query-page-capacity-{number}"),
            &resource_request(number),
        )
        .unwrap();
    }
    let request = QueryPageRequest {
        query: Some(query_request("MATCH (r:Resource) RETURN r.id LIMIT 4")),
        continuation: None,
        page_rows: Some(1),
    };
    assert!(
        db.query_page("tenant-a", &request)
            .unwrap()
            .continuation
            .is_some()
    );
    let error = db.query_page("tenant-a", &request).unwrap_err();
    assert!(matches!(error, Error::Backpressure { ref code, .. } if code == "QUERY_PAGE_CAPACITY"));
    assert_eq!(
        db.metrics().unwrap().query_page_capacity_rejections_total,
        1
    );
}

#[test]
fn concurrent_replay_cannot_fork_successor_capabilities() {
    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
    for number in 0..10 {
        db.upsert_resource(
            "tenant-a",
            &format!("query-page-concurrent-{number}"),
            &resource_request(number),
        )
        .unwrap();
    }
    let first = db
        .query_page(
            "tenant-a",
            &QueryPageRequest {
                query: Some(query_request("MATCH (r:Resource) RETURN r.id LIMIT 10")),
                continuation: None,
                page_rows: Some(2),
            },
        )
        .unwrap();
    let request = QueryPageRequest {
        query: None,
        continuation: first.continuation,
        page_rows: None,
    };
    let barrier = Arc::new(std::sync::Barrier::new(3));
    let mut workers = Vec::new();
    for _ in 0..2 {
        let db = Arc::clone(&db);
        let request = request.clone();
        let barrier = Arc::clone(&barrier);
        workers.push(std::thread::spawn(move || {
            barrier.wait();
            db.query_page("tenant-a", &request).unwrap()
        }));
    }
    barrier.wait();
    let left = workers.remove(0).join().unwrap();
    let right = workers.remove(0).join().unwrap();
    assert_eq!(left.rows, right.rows);
    assert_eq!(left.continuation, right.continuation);
    assert_eq!(left.receipt, right.receipt);
}

#[test]
fn predecessor_is_reclaimed_only_after_successor_use() {
    let (_directory, db) = populated_database(8);
    let first = db
        .query_page(
            "tenant-a",
            &QueryPageRequest {
                query: Some(query_request("MATCH (r:Resource) RETURN r.id LIMIT 8")),
                continuation: None,
                page_rows: Some(2),
            },
        )
        .unwrap();
    let first_token = first.continuation.unwrap();
    let second = db
        .query_page(
            "tenant-a",
            &QueryPageRequest {
                query: None,
                continuation: Some(first_token.clone()),
                page_rows: None,
            },
        )
        .unwrap();
    let second_token = second.continuation.unwrap();
    let replay_before_ack = db
        .query_page(
            "tenant-a",
            &QueryPageRequest {
                query: None,
                continuation: Some(first_token.clone()),
                page_rows: None,
            },
        )
        .unwrap();
    assert_eq!(replay_before_ack.continuation, Some(second_token.clone()));
    db.query_page(
        "tenant-a",
        &QueryPageRequest {
            query: None,
            continuation: Some(second_token),
            page_rows: None,
        },
    )
    .unwrap();
    let error = db
        .query_page(
            "tenant-a",
            &QueryPageRequest {
                query: None,
                continuation: Some(first_token),
                page_rows: None,
            },
        )
        .unwrap_err();
    assert!(matches!(error, Error::CodedConflict { ref code, .. } if code == "QUERY_PAGE_EXPIRED"));
}

#[test]
fn capability_expires_at_absolute_ttl_and_does_not_survive_restart() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.query_pages.session_ttl_millis = 1_000;
    let db = Database::open(config.clone()).unwrap();
    for number in 0..3 {
        db.upsert_resource(
            "tenant-a",
            &format!("query-page-expiry-{number}"),
            &resource_request(number),
        )
        .unwrap();
    }
    let response = db
        .query_page(
            "tenant-a",
            &QueryPageRequest {
                query: Some(query_request("MATCH (r:Resource) RETURN r.id LIMIT 3")),
                continuation: None,
                page_rows: Some(1),
            },
        )
        .unwrap();
    let token = response.continuation.clone().unwrap();
    drop(response);
    drop(db);
    let reopened = Database::open(config).unwrap();
    let restart_error = reopened
        .query_page(
            "tenant-a",
            &QueryPageRequest {
                query: None,
                continuation: Some(token),
                page_rows: None,
            },
        )
        .unwrap_err();
    assert!(
        matches!(restart_error, Error::CodedConflict { ref code, .. } if code == "QUERY_PAGE_EXPIRED")
    );

    let response = reopened
        .query_page(
            "tenant-a",
            &QueryPageRequest {
                query: Some(query_request("MATCH (r:Resource) RETURN r.id LIMIT 3")),
                continuation: None,
                page_rows: Some(1),
            },
        )
        .unwrap();
    let token = response.continuation.clone().unwrap();
    drop(response);
    std::thread::sleep(Duration::from_millis(1_050));
    let expiry_error = reopened
        .query_page(
            "tenant-a",
            &QueryPageRequest {
                query: None,
                continuation: Some(token),
                page_rows: None,
            },
        )
        .unwrap_err();
    assert!(
        matches!(expiry_error, Error::CodedConflict { ref code, .. } if code == "QUERY_PAGE_EXPIRED")
    );
    assert_eq!(
        reopened
            .metrics()
            .unwrap()
            .query_page_expired_sessions_total,
        1
    );
    assert_eq!(reopened.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn invalid_query_page_config_fails_before_creating_the_database_root() {
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("must-not-exist");
    let mut config = DatabaseConfig::new(&root);
    config.query_pages.maximum_sessions = 0;
    let error = Database::open(config).unwrap_err();
    assert!(matches!(error, Error::InvalidInput(_)));
    assert!(!root.exists());
}
