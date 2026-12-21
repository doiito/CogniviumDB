use super::*;

fn page_request() -> QueryPageRequest {
    serde_json::from_value(serde_json::json!({
        "query":{"cypher":"MATCH (r:Resource) RETURN r.id LIMIT 2"},
        "page_rows":1,
        "execution":"streaming"
    }))
    .unwrap()
}

#[test]
fn governed_materialized_page_supports_projected_order_key_and_attribute() {
    let fixture = fixture_with_pre_anchor(|db| {
        for id in ["labeled-2", "labeled-3"] {
            let request: ResourceWriteRequest = serde_json::from_value(serde_json::json!({
                "id": id,
                "payload": {"kind":"resource", "iri":format!("urn:{id}"), "scope":"test"},
                "attributes": {"owner":"reader", "classification":"private"}
            }))
            .unwrap();
            let receipt = db.upsert_resource("tenant-a", id, &request).unwrap();
            db.update_object_labels(
                &super::object_authorization::label_principal(),
                &format!("label-{id}"),
                &ObjectLabelUpdateRequest {
                    target: ObjectLabelTarget {
                        kind: ObjectKind::Resource,
                        id: id.into(),
                    },
                    expected_object_version: 1,
                    expected_object_commit: receipt.commit_seq,
                    expected_revision: None,
                    metadata: ObjectLabelMetadata {
                        workspace: Some("space-a".into()),
                        owner: Some("owner-a".into()),
                        classification: Some("private".into()),
                        source: Some("ingest".into()),
                        labels: BTreeMap::new(),
                        denied: false,
                    },
                    deadline_ms: 30_000,
                },
            )
            .unwrap();
        }
    });
    let mut request: QueryPageRequest = serde_json::from_value(serde_json::json!({
        "query": {
            "cypher": "MATCH (r:Resource) WHERE r.attr.owner >= '' RETURN r.id, r.attr.owner ORDER BY r.id LIMIT 3",
            "max_rows": 3,
            "max_scan_rows": 8,
            "deadline_ms": 30_000
        },
        "page_rows": 1,
        "execution": "materialized"
    }))
    .unwrap();
    let mut rows = Vec::new();
    for _ in 0..3 {
        let page = fixture
            .db
            .query_page_with_security_context(
                context(&fixture, grant(), options()).unwrap(),
                &request,
            )
            .unwrap();
        let value = page.value(&fixture.db).unwrap();
        rows.extend(value.rows.iter().cloned());
        request = match value.continuation.as_deref() {
            Some(token) => serde_json::from_value(serde_json::json!({
                "continuation": token
            }))
            .unwrap(),
            None => break,
        };
    }
    assert_eq!(
        rows,
        vec![
            serde_json::json!({"id":"labeled", "attr.owner":"reader"}),
            serde_json::json!({"id":"labeled-2", "attr.owner":"reader"}),
            serde_json::json!({"id":"labeled-3", "attr.owner":"reader"}),
        ]
    );
}

#[test]
fn governed_arrow_batch_reuses_fixed_schema_and_live_page_witness() {
    use arrow_array::StringArray;
    let fixture = fixture();
    let baseline_memory = fixture.db.metrics().unwrap().query_result_memory.used;
    let begin = page_request();
    let mut cursor = fixture
        .db
        .governed_query_batch_cursor(
            begin.query.unwrap(),
            begin.page_rows.unwrap(),
            begin.execution.unwrap(),
        )
        .unwrap();
    let schema = cursor.schema();
    let first = cursor
        .next(&fixture.db, context(&fixture, grant(), options()).unwrap())
        .unwrap()
        .unwrap();
    let first_batch = first.value(&fixture.db).unwrap();
    assert_eq!(first_batch.num_rows(), 1);
    assert_eq!(
        first_batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "labeled"
    );
    assert!(first.continuation().is_some());
    drop(first);
    let final_page = cursor
        .next(&fixture.db, context(&fixture, grant(), options()).unwrap())
        .unwrap()
        .unwrap();
    let final_batch = final_page.value(&fixture.db).unwrap();
    assert_eq!(final_batch.num_rows(), 0);
    assert_eq!(final_batch.schema(), schema);
    assert!(
        cursor
            .next(&fixture.db, context(&fixture, grant(), options()).unwrap())
            .unwrap()
            .is_none()
    );
    fixture.issuer.invalidate();
    assert!(matches!(
        final_page.value(&fixture.db),
        Err(Error::Forbidden)
    ));
    drop(final_page);
    drop(cursor);
    assert_eq!(
        fixture.db.metrics().unwrap().query_result_memory.used,
        baseline_memory
    );
}

#[test]
fn governed_arrow_batch_does_not_emit_claim_with_denied_typed_fields() {
    for (field, expected_type) in [
        ("confidence", arrow_schema::DataType::Float64),
        ("embedding", arrow_schema::DataType::LargeBinary),
    ] {
        let (fixture, _) = super::object_authorization::all_kinds_fixture_with_unlabeled_claim();
        let query: QueryRequest = serde_json::from_value(serde_json::json!({
            "cypher":format!("MATCH (c:Claim) RETURN c.{field} LIMIT 8"),
            "valid_time":1,"max_scan_rows":8
        }))
        .unwrap();
        let mut cursor = fixture
            .db
            .governed_query_batch_cursor(query, 2, QueryPageExecution::Streaming)
            .unwrap();
        let batch = cursor
            .next(&fixture.db, context(&fixture, grant(), options()).unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(batch.value(&fixture.db).unwrap().num_rows(), 0);
        assert_eq!(
            batch
                .value(&fixture.db)
                .unwrap()
                .schema()
                .field(0)
                .data_type(),
            &expected_type
        );
    }
}

#[test]
fn governed_arrow_batch_cursor_drop_cancels_streaming_session() {
    let fixture = fixture();
    let baseline = fixture.db.metrics().unwrap().query_result_memory.used;
    let query: QueryRequest = serde_json::from_value(serde_json::json!({
        "cypher":"MATCH (r:Resource) RETURN r.id LIMIT 2"
    }))
    .unwrap();
    let mut cursor = fixture
        .db
        .governed_query_batch_cursor(query, 1, QueryPageExecution::Streaming)
        .unwrap();
    let first = cursor
        .next(&fixture.db, context(&fixture, grant(), options()).unwrap())
        .unwrap()
        .unwrap();
    assert!(first.continuation().is_some());
    assert_eq!(fixture.db.metrics().unwrap().query_page_active_sessions, 1);
    drop(first);
    drop(cursor);
    let metrics = fixture.db.metrics().unwrap();
    assert_eq!(metrics.query_page_active_sessions, 0);
    assert_eq!(metrics.query_result_memory.used, baseline);
}

#[test]
fn governed_arrow_batch_cursor_revoked_continuation_cancels_session() {
    let fixture = fixture();
    let baseline = fixture.db.metrics().unwrap().query_result_memory.used;
    let begin = page_request();
    let mut cursor = fixture
        .db
        .governed_query_batch_cursor(
            begin.query.unwrap(),
            begin.page_rows.unwrap(),
            begin.execution.unwrap(),
        )
        .unwrap();
    let first = cursor
        .next(&fixture.db, context(&fixture, grant(), options()).unwrap())
        .unwrap()
        .unwrap();
    assert!(first.continuation().is_some());
    drop(first);
    let continued_context = context(&fixture, grant(), options()).unwrap();
    fixture.issuer.invalidate();
    let denied = cursor.next(&fixture.db, continued_context);
    assert!(matches!(denied, Err(Error::Forbidden)));
    assert_eq!(fixture.db.metrics().unwrap().query_page_active_sessions, 0);
    assert_eq!(
        fixture.db.metrics().unwrap().query_result_memory.used,
        baseline
    );
}

#[test]
fn streaming_security_candidate_budget_is_shared_across_continuations() {
    let fixture = fixture();
    let mut limited = options();
    limited.maximum_candidates = 3;
    let first = fixture
        .db
        .query_page_with_security_context(
            context(&fixture, grant(), limited).unwrap(),
            &page_request(),
        )
        .unwrap();
    let first_page = first.value(&fixture.db).unwrap();
    assert_eq!(first_page.rows, vec![serde_json::json!({"id":"labeled"})]);
    let token = first_page.continuation.clone().unwrap();
    drop(first);
    let continuation: QueryPageRequest =
        serde_json::from_value(serde_json::json!({"continuation":token})).unwrap();
    let denied = fixture.db.query_page_with_security_context(
        context(&fixture, grant(), options()).unwrap(),
        &continuation,
    );
    assert!(
        matches!(denied, Err(Error::Backpressure {code, ..}) if code == "SECURITY_QUERY_BUDGET")
    );

    let mut exact = options();
    exact.maximum_candidates = 8;
    let first = fixture
        .db
        .query_page_with_security_context(
            context(&fixture, grant(), exact).unwrap(),
            &page_request(),
        )
        .unwrap();
    let token = first
        .value(&fixture.db)
        .unwrap()
        .continuation
        .clone()
        .unwrap();
    let continuation: QueryPageRequest =
        serde_json::from_value(serde_json::json!({"continuation":token})).unwrap();
    let final_page = fixture
        .db
        .query_page_with_security_context(
            context(&fixture, grant(), options()).unwrap(),
            &continuation,
        )
        .unwrap();
    let final_page = final_page.value(&fixture.db).unwrap();
    assert!(final_page.rows.is_empty());
    assert!(final_page.complete);
    assert_eq!(final_page.receipt.authority_point_reads, 1);
    assert_eq!(final_page.receipt.ordered_identity_candidates, 0);
}

#[test]
fn governed_claim_streaming_pages_use_claim_labels_and_fixed_order() {
    let mut claim_ids = Vec::new();
    let fixture = fixture_with_pre_anchor(|db| {
        for value in ["alpha", "beta"] {
            let written = db
                .ingest(
                    "tenant-a",
                    &format!("claim-page-{value}"),
                    ObservationInput {
                        subject: "entity:page".into(),
                        predicate: "state".into(),
                        object: TypedValue::String(value.into()),
                        valid_from: 0,
                        valid_to: None,
                        confidence: 0.99,
                        evidence: EvidenceInput {
                            artifact_id: None,
                            artifact_uri: format!("urn:page:{value}"),
                            content_hash: format!("sha256:{value}"),
                            locator: "line:1".into(),
                            trust: 0.99,
                        },
                        text: value.into(),
                        embedding: vec![1.0, 0.0],
                        context_hash: None,
                        attributes: BTreeMap::new(),
                    },
                )
                .unwrap();
            let id = written.claim_ids[0].clone();
            let principal = ObjectLabelPrincipal::bootstrap(
                "tenant-a",
                "admin",
                7,
                [0x51; 32],
                ObjectLabelRequestScope {
                    context: ObjectPolicyRequestScope {
                        agent: None,
                        purpose: None,
                        workspace: None,
                    },
                    constraints: ObjectLabelConstraints::default(),
                    expires_at: Deadline::after(Duration::from_secs(30)),
                },
            )
            .unwrap();
            db.update_object_labels(
                &principal,
                &format!("claim-page-label-{value}"),
                &ObjectLabelUpdateRequest {
                    target: ObjectLabelTarget {
                        kind: ObjectKind::Claim,
                        id: id.clone(),
                    },
                    expected_object_version: written.commit_seq,
                    expected_object_commit: written.commit_seq,
                    expected_revision: None,
                    metadata: ObjectLabelMetadata {
                        workspace: Some("space-a".into()),
                        owner: Some("owner-a".into()),
                        classification: Some("private".into()),
                        source: Some("ingest".into()),
                        labels: BTreeMap::new(),
                        denied: false,
                    },
                    deadline_ms: 30_000,
                },
            )
            .unwrap();
            claim_ids.push(id);
        }
    });
    let begin: QueryPageRequest = serde_json::from_value(serde_json::json!({
        "query":{"cypher":"MATCH (c:Claim) RETURN c.id LIMIT 2"},
        "page_rows":1,"execution":"streaming"
    }))
    .unwrap();
    let first = fixture
        .db
        .query_page_with_security_context(context(&fixture, grant(), options()).unwrap(), &begin)
        .unwrap();
    let first = first.value(&fixture.db).unwrap();
    assert_eq!(first.receipt.execution, QueryPageExecution::Streaming);
    let token = first.continuation.clone().unwrap();
    let first_id = first.rows[0]["id"].as_str().unwrap().to_owned();
    let continuation: QueryPageRequest =
        serde_json::from_value(serde_json::json!({"continuation":token})).unwrap();
    let second = fixture
        .db
        .query_page_with_security_context(
            context(&fixture, grant(), options()).unwrap(),
            &continuation,
        )
        .unwrap();
    let second = second.value(&fixture.db).unwrap();
    assert!(second.complete);
    let second_id = second.rows[0]["id"].as_str().unwrap().to_owned();
    let mut observed = vec![first_id, second_id];
    observed.sort();
    claim_ids.sort();
    assert_eq!(observed, claim_ids);
}

fn collect_governed_claim_pages(
    fixture: &Fixture,
    cypher: &str,
    execution: &str,
) -> (Vec<serde_json::Value>, usize) {
    let mut request: QueryPageRequest = serde_json::from_value(serde_json::json!({
        "query":{"cypher":cypher,"valid_time":1,"max_scan_rows":1},
        "page_rows":1,"execution":execution
    }))
    .unwrap();
    let mut rows = Vec::new();
    let mut final_reads = 0;
    for _ in 0..8 {
        let page = fixture
            .db
            .query_page_with_security_context(
                context(fixture, grant(), options()).unwrap(),
                &request,
            )
            .unwrap();
        let value = page.value(&fixture.db).unwrap();
        rows.extend(value.rows.iter().cloned());
        if execution == "streaming" {
            assert_eq!(value.receipt.ordered_identity_candidates, 0);
            assert_eq!(
                value.receipt.source_scanned_rows,
                Some(value.receipt.authority_point_reads)
            );
            final_reads = value.receipt.authority_point_reads;
        }
        let Some(token) = value.continuation.clone() else {
            assert!(value.complete);
            return (rows, final_reads);
        };
        request = serde_json::from_value(serde_json::json!({"continuation":token})).unwrap();
    }
    panic!("governed Claim pages did not terminate within the fixture bound");
}

#[test]
fn governed_claim_streaming_rejects_unlabeled_and_denied_fields_before_point_reads() {
    let (fixture, targets) = super::object_authorization::all_kinds_fixture_with_unlabeled_claim();
    let claim_ids: Vec<&str> = targets
        .iter()
        .filter(|(target, _, _)| target.kind == ObjectKind::Claim)
        .map(|(target, _, _)| target.id.as_str())
        .collect();
    assert_eq!(claim_ids.len(), 2);
    for (cypher, expected_rows, expected_reads) in [
        ("MATCH (c:Claim) RETURN c.id LIMIT 32", 1, 1),
        ("MATCH (c:Claim) RETURN c LIMIT 32", 0, 0),
        ("MATCH (c:Claim) RETURN c.confidence LIMIT 32", 0, 0),
        ("MATCH (c:Claim) RETURN c.subject LIMIT 32", 0, 0),
        ("MATCH (c:Claim) RETURN c.embedding LIMIT 32", 0, 0),
        (
            "MATCH (c:Claim) WHERE c.subject = 'entity:shared' RETURN c.id LIMIT 32",
            0,
            0,
        ),
    ] {
        let (materialized, _) = collect_governed_claim_pages(&fixture, cypher, "materialized");
        let (streaming, reads) = collect_governed_claim_pages(&fixture, cypher, "streaming");
        assert_eq!(streaming, materialized, "{cypher}");
        assert_eq!(streaming.len(), expected_rows, "{cypher}");
        assert_eq!(reads, expected_reads, "{cypher}");
        assert!(
            streaming.iter().all(|row| row["id"] != claim_ids[1]),
            "{cypher}"
        );
    }
}

#[test]
fn governed_typed_attribute_cursor_rechecks_authority_and_releases_on_type_failure() {
    use arrow_schema::DataType;
    let fixture = fixture();
    let baseline = fixture.db.metrics().unwrap().query_result_memory.used;
    let make = |kind| {
        let mut request = page_request();
        let mut query = request.query.take().unwrap();
        query.cypher =
            "MATCH (r:Resource) WHERE r.attr.owner IN ['reader'] RETURN r.attr.owner LIMIT 2"
                .into();
        fixture
            .db
            .governed_query_batch_cursor_with_attributes(
                query,
                1,
                request.execution.unwrap(),
                &BTreeMap::from([("attr.owner".to_owned(), kind)]),
            )
            .unwrap()
    };
    let next = |cursor: &mut crate::GovernedQueryBatchCursor| {
        cursor.next(&fixture.db, context(&fixture, grant(), options()).unwrap())
    };
    let mut wrong = make(DataType::Int64);
    assert!(matches!(next(&mut wrong), Err(Error::InvalidInput(_))));
    assert!(next(&mut wrong).unwrap().is_none());
    drop(wrong);
    assert_eq!(
        fixture.db.metrics().unwrap().query_result_memory.used,
        baseline
    );
    let mut cursor = make(DataType::Utf8);
    let first = next(&mut cursor).unwrap().unwrap();
    let batch = first.value(&fixture.db).unwrap();
    assert_eq!(batch.schema(), cursor.schema());
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap()
            .value(0),
        "reader"
    );
    let last = next(&mut cursor).unwrap().unwrap();
    assert_eq!(last.value(&fixture.db).unwrap().schema(), cursor.schema());
    fixture.issuer.invalidate();
    assert!(matches!(first.value(&fixture.db), Err(Error::Forbidden)));
    drop((first, last, cursor));
    assert_eq!(
        fixture.db.metrics().unwrap().query_result_memory.used,
        baseline
    );
}
