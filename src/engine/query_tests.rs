use super::*;

fn query_request(cypher: &str, valid_time: i64) -> QueryRequest {
    QueryRequest {
        cypher: cypher.into(),
        parameters: BTreeMap::new(),
        valid_time: Some(valid_time),
        max_rows: 100,
        max_scan_rows: 2_000,
        max_join_build_rows: 1_000,
        max_path_frontier: 1_000,
        max_expanded_edges: 10_000,
        max_sort_rows: 1_000,
        deadline_ms: 1_000,
        consistency: "strict".into(),
    }
}

fn resource_request(
    number: usize,
    attributes: BTreeMap<String, serde_json::Value>,
) -> ResourceWriteRequest {
    ResourceWriteRequest {
        id: Some(format!("query-access-{number:03}")),
        payload: ResourcePayload::Resource {
            iri: format!("urn:query-access:{number}"),
            types: vec!["query-access".into()],
            scope: "test".into(),
        },
        attributes,
        expected_version: None,
    }
}

#[test]
fn temporal_access_path_is_current_tenant_safe_and_restartable() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for number in 0..64 {
        db.upsert_resource(
            "tenant-a",
            &format!("temporal-{number}"),
            &resource_request(
                number,
                BTreeMap::from([
                    (
                        "valid_from".into(),
                        serde_json::json!(if number == 9 { 0 } else { 100 }),
                    ),
                    ("valid_to".into(), serde_json::json!(200)),
                ]),
            ),
        )
        .unwrap();
    }
    db.upsert_resource(
        "tenant-b",
        "temporal-cross-tenant",
        &resource_request(
            999,
            BTreeMap::from([
                ("valid_from".into(), serde_json::json!(0)),
                ("valid_to".into(), serde_json::json!(200)),
            ]),
        ),
    )
    .unwrap();
    let request = query_request(
        "EXPLAIN ANALYZE MATCH (r:Resource) RETURN r.id ORDER BY r.id LIMIT 100",
        5,
    );

    let result = db.query("tenant-a", &request).unwrap();
    assert_eq!(
        result.rows,
        vec![serde_json::json!({"id": "query-access-009"})]
    );
    assert_eq!(
        result.plan.actual_access_operator,
        Some(PhysicalOperator::TemporalIndexLookup)
    );
    assert_eq!(result.plan.candidate_rows, Some(1));
    assert_eq!(result.plan.candidate_rows_by_path, vec![1]);
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let restarted = reopened.query("tenant-a", &request).unwrap();
    assert_eq!(restarted.rows, result.rows);
    assert_eq!(
        restarted.plan.actual_access_operator,
        Some(PhysicalOperator::TemporalIndexLookup)
    );
}

#[derive(Debug)]
struct FailAfterFirstIndex<'a> {
    inner: &'a dyn Index,
    searches: AtomicU64,
}

impl Index for FailAfterFirstIndex<'_> {
    fn descriptor(&self) -> &IndexDescriptor {
        self.inner.descriptor()
    }

    fn watermark(&self) -> cognivium_index_api::IndexWatermark {
        self.inner.watermark()
    }

    fn search(
        &self,
        query: &IndexQuery,
        budget: &mut ResourceBudget,
    ) -> cognivium_common::Result<cognivium_types::CandidateSet> {
        if self.searches.fetch_add(1, Ordering::SeqCst) == 0 {
            self.inner.search(query, budget)
        } else {
            Err(cognivium_common::StableError::new(
                "INJECTED_INDEX_FAILURE",
                "second access path failed",
            ))
        }
    }

    fn statistics(&self) -> cognivium_common::Result<cognivium_index_api::IndexStatistics> {
        self.inner.statistics()
    }

    fn verify(&self) -> cognivium_common::Result<()> {
        self.inner.verify()
    }
}

#[test]
fn candidate_intersection_matches_authority_and_falls_back_as_a_unit() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for number in 0..100 {
        let first = if number < 20 { "selected" } else { "other" };
        let second = if number == 0 || (20..39).contains(&number) {
            "selected"
        } else {
            "other"
        };
        db.upsert_resource(
            "tenant-a",
            &format!("intersection-{number}"),
            &resource_request(
                number,
                BTreeMap::from([
                    ("first".into(), serde_json::json!(first)),
                    ("second".into(), serde_json::json!(second)),
                ]),
            ),
        )
        .unwrap();
    }
    let request = query_request(
        "EXPLAIN ANALYZE MATCH (r:Resource) WHERE r.attr.first = 'selected' AND r.attr.second = 'selected' RETURN r.id LIMIT 100",
        1,
    );

    let indexed = db.query("tenant-a", &request).unwrap();
    assert_eq!(
        indexed.rows,
        vec![serde_json::json!({"id": "query-access-000"})]
    );
    assert_eq!(
        indexed.plan.actual_access_operator,
        Some(PhysicalOperator::CandidateIntersect)
    );
    assert_eq!(indexed.plan.candidate_rows_by_path, vec![20, 20]);
    assert_eq!(indexed.plan.candidate_rows, Some(1));
    assert_eq!(indexed.plan.scanned_rows, Some(1));

    let state = db.state.read().unwrap();
    let claim_index = db.claim_index.read().unwrap();
    let resource_index = db.resource_index.read().unwrap();
    let (bound, logical) = cognivium_query::compile(
        &request.cypher,
        &request.parameters,
        state.commit_seq,
        1,
        request.max_rows,
    )
    .unwrap();
    let statistics = query_statistics(
        &state,
        "tenant-a",
        &bound,
        resource_index.watermark().delta_seq.0,
        QueryAccessCapabilities::from_indexes(claim_index.as_ref(), resource_index.as_ref()),
    );
    let plan = BuiltinCostPlanner
        .plan(&bound, &logical, &statistics)
        .unwrap();
    assert_eq!(plan.access_paths.len(), 2);
    let limits = QueryExecutionLimits {
        max_scan_rows: 2_000,
        max_join_build_rows: 1_000,
        max_path_frontier: 1_000,
        max_expanded_edges: 10_000,
        max_sort_rows: 1_000,
    };
    let mut authority_plan = plan.clone();
    authority_plan.access_paths.clear();
    authority_plan.operators[0] = PhysicalOperator::AuthorityResourceScan;
    let authority = execute_bound_query(
        &state,
        "tenant-a",
        &bound,
        &authority_plan,
        QueryExecutionContext {
            started: Instant::now(),
            deadline: Duration::from_secs(1),
            limits,
            claim_index: claim_index.as_ref(),
            resource_index: resource_index.as_ref(),
        },
    )
    .unwrap();
    let failing = FailAfterFirstIndex {
        inner: resource_index.as_ref(),
        searches: AtomicU64::new(0),
    };
    let fallback = execute_bound_query(
        &state,
        "tenant-a",
        &bound,
        &plan,
        QueryExecutionContext {
            started: Instant::now(),
            deadline: Duration::from_secs(1),
            limits,
            claim_index: claim_index.as_ref(),
            resource_index: &failing,
        },
    )
    .unwrap();
    assert_eq!(fallback.rows, authority.rows);
    assert!(fallback.degraded);
    assert_eq!(
        fallback.degradation_reason.as_deref(),
        Some("INDEX_ACCESS_FAILED")
    );
    assert_eq!(
        fallback.actual_access_operator,
        Some(PhysicalOperator::AuthorityResourceScan)
    );
}
