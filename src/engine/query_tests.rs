use super::*;

mod related_paths;

pub(super) fn query_request(cypher: &str, valid_time: i64) -> QueryRequest {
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

#[test]
fn query_response_owns_parent_governed_memory_until_drop() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let before = db.metrics().unwrap().query_result_memory.used;
    let response = db
        .query(
            "tenant-a",
            &query_request("EXPLAIN ANALYZE MATCH (c:Claim) RETURN COUNT(*) LIMIT 1", 1),
        )
        .unwrap();
    let retained = response.plan.result_retained_bytes.unwrap();
    assert!(retained > 0);
    assert_eq!(response.plan.result_admitted_bytes, Some(retained));
    let active = db.metrics().unwrap();
    assert_eq!(active.query_result_memory.used, before + retained);
    assert!(active.resource_governor.retained_memory.used >= active.query_result_memory.used);
    drop(response);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, before);
}

#[test]
fn query_result_memory_rejects_before_returning_an_unaccounted_response() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.resources.query_result_memory_hard_bytes = 1;
    let db = Database::open(config).unwrap();
    let error = db
        .query(
            "tenant-a",
            &query_request("EXPLAIN MATCH (c:Claim) RETURN c.id LIMIT 1", 1),
        )
        .unwrap_err();
    assert!(matches!(error, Error::Backpressure { ref code, .. } if code == "QUERY_RESULT_MEMORY"));
    let metrics = db.metrics().unwrap();
    assert_eq!(metrics.query_result_memory.used, 0);
    assert_eq!(metrics.query_result_memory_rejections, 1);
}

#[test]
fn concurrent_query_responses_share_the_child_limit_and_retry_after_drop() {
    let request = query_request("EXPLAIN MATCH (c:Claim) RETURN c.id LIMIT 1", 1);
    let calibration_directory = tempfile::tempdir().unwrap();
    let calibration = Database::open(DatabaseConfig::new(calibration_directory.path())).unwrap();
    let response = calibration.query("tenant-a", &request).unwrap();
    let exact_limit = response.plan.result_retained_bytes.unwrap();
    drop(response);
    drop(calibration);

    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.resources.query_result_memory_hard_bytes = exact_limit;
    let db = Database::open(config).unwrap();
    let first = db.query("tenant-a", &request).unwrap();
    assert_eq!(db.metrics().unwrap().query_result_memory.used, exact_limit);
    let error = db.query("tenant-a", &request).unwrap_err();
    assert!(matches!(error, Error::Backpressure { ref code, .. } if code == "QUERY_RESULT_MEMORY"));
    assert_eq!(db.metrics().unwrap().query_result_memory.used, exact_limit);
    drop(first);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, 0);
    let retry = db.query("tenant-a", &request).unwrap();
    assert_eq!(retry.plan.result_retained_bytes, Some(exact_limit));
}

#[test]
fn empty_typed_authority_scan_preserves_count_semantics_and_emits_zero_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let result = db
        .query(
            "tenant-a",
            &query_request("EXPLAIN ANALYZE MATCH (c:Claim) RETURN COUNT(*) LIMIT 1", 1),
        )
        .unwrap();
    assert_eq!(result.rows, vec![serde_json::json!({"count": 0})]);
    assert_eq!(result.plan.scanned_rows, Some(0));
    let trace = result
        .plan
        .storage_typed_scan
        .expect("empty authority inventory still has a typed execution receipt");
    assert_eq!(trace.physical_candidates, 0);
    assert_eq!(trace.result_bytes, 0);
}

#[test]
fn explicit_claim_projection_covers_the_complete_durable_schema() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let written = db
        .ingest(
            "tenant-a",
            "claim-schema-observation",
            ObservationInput {
                subject: "entity:claim-schema".into(),
                predicate: "risk".into(),
                object: TypedValue::String("high".into()),
                valid_from: -5,
                valid_to: None,
                confidence: 0.875,
                evidence: EvidenceInput {
                    artifact_id: None,
                    artifact_uri: "urn:claim-schema:evidence".into(),
                    content_hash: "sha256:claim-schema".into(),
                    locator: "record:1".into(),
                    trust: 0.9,
                },
                text: "governed claim schema".into(),
                embedding: vec![0.25, 0.75],
                context_hash: None,
                attributes: BTreeMap::from([("risk".into(), serde_json::json!({"level":2}))]),
            },
        )
        .unwrap();
    let request = query_request(
        "MATCH (c:Claim) RETURN c.id, c.tenant_id, c.subject, c.predicate, c.object, c.status, c.valid_from, c.valid_to, c.system_from, c.system_to, c.evidence_ids, c.confidence, c.text, c.embedding, c.observation_id, c.attributes, c.superseded_by, c.attr.risk LIMIT 1",
        1,
    );
    let result = db.query("tenant-a", &request).unwrap();
    assert_eq!(result.rows.len(), 1);
    let row = &result.rows[0];
    assert_eq!(row["id"], written.claim_ids[0]);
    assert_eq!(row["tenant_id"], "tenant-a");
    assert_eq!(row["subject"], "entity:claim-schema");
    assert_eq!(row["predicate"], "risk");
    assert_eq!(
        row["object"],
        serde_json::json!({"type":"string","value":"high"})
    );
    assert_eq!(row["status"], "verified");
    assert_eq!(row["valid_from"], -5);
    assert!(row["valid_to"].is_null());
    assert_eq!(row["system_from"], written.commit_seq);
    assert!(row["system_to"].is_null());
    assert_eq!(row["evidence_ids"].as_array().unwrap().len(), 1);
    assert_eq!(row["confidence"], 0.875);
    assert_eq!(row["text"], "governed claim schema");
    assert_eq!(row["embedding"], serde_json::json!([0.25, 0.75]));
    assert_eq!(row["observation_id"], written.external_observation_id);
    assert_eq!(row["attributes"], serde_json::json!({"risk":{"level":2}}));
    assert!(row["superseded_by"].is_null());
    assert_eq!(row["attr.risk"], serde_json::json!({"level":2}));
}

pub(super) fn resource_request(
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

pub(super) fn relationship_observation(number: usize) -> ObservationInput {
    ObservationInput {
        subject: format!("query-access-{number:03}"),
        predicate: "references".into(),
        object: TypedValue::Resource(format!("query-access-{number:03}")),
        valid_from: 0,
        valid_to: None,
        confidence: 0.99,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: format!("urn:query-access:evidence:{number}"),
            content_hash: format!("sha256:query-access-{number:03}"),
            locator: "record:1".into(),
            trust: 0.99,
        },
        text: format!("relationship access {number}"),
        embedding: Vec::new(),
        context_hash: None,
        attributes: BTreeMap::new(),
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

    let count = db
        .query(
            "tenant-a",
            &query_request(
                "EXPLAIN ANALYZE MATCH (r:Resource) RETURN COUNT(*) LIMIT 1",
                5,
            ),
        )
        .unwrap();
    assert_eq!(count.rows, vec![serde_json::json!({"count": 1})]);
    assert_eq!(count.plan.candidate_rows, Some(1));
    assert_eq!(
        count.plan.actual_access_operator,
        Some(PhysicalOperator::TemporalIndexLookup)
    );

    let head = db.metrics().unwrap().commit_seq;
    let historical = db
        .query(
            "tenant-a",
            &query_request(
                &format!(
                    "EXPLAIN ANALYZE MATCH (r:Resource) AS OF SYSTEM TIME {} RETURN r.id ORDER BY r.id LIMIT 100",
                    head - 1
                ),
                5,
            ),
        )
        .unwrap();
    assert_eq!(historical.rows, result.rows);
    assert_eq!(
        historical.plan.actual_access_operator,
        Some(PhysicalOperator::AuthorityResourceScan)
    );
    assert_eq!(
        historical.plan.statistics_source,
        StatisticsSource::AuthorityScan
    );
    let typed = historical
        .plan
        .storage_typed_scan
        .as_ref()
        .expect("historical authority scan uses the fixed storage snapshot");
    assert_eq!(typed.matched_winners, 64);
    assert!(typed.fallback_winners >= 64);
    assert_eq!(typed.closure_lookups, 64);
    assert_eq!(typed.closure_source.source_calls, 0);
    assert_eq!(typed.closure_source.resident_calls, 0);
    assert!(typed.closure_source.backend.is_some());
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let restarted = reopened.query("tenant-a", &request).unwrap();
    assert_eq!(restarted.rows, result.rows);
    assert_eq!(
        restarted.plan.actual_access_operator,
        Some(PhysicalOperator::TemporalIndexLookup)
    );
}

#[test]
fn claim_valid_time_cardinality_matches_authority_without_hiding_scan_work() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for number in 0..32 {
        let mut observation = relationship_observation(number);
        observation.valid_from = if number == 7 { 0 } else { 100 };
        observation.valid_to = Some(200);
        db.ingest("tenant-a", &format!("claim-temporal-{number}"), observation)
            .unwrap();
    }
    let request = query_request(
        "EXPLAIN ANALYZE MATCH (c:Claim) RETURN c.id ORDER BY c.id LIMIT 100",
        5,
    );

    let result = db.query("tenant-a", &request).unwrap();
    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        result.plan.actual_access_operator,
        Some(PhysicalOperator::AuthorityClaimScan)
    );
    assert_eq!(
        result.plan.statistics_source,
        StatisticsSource::IncrementalCatalog
    );
    let typed = result
        .plan
        .storage_typed_scan
        .as_ref()
        .expect("claim authority scan uses typed tenant candidates");
    assert_eq!(typed.matched_winners, 32);
    assert_eq!(
        typed.physical_candidates,
        typed.typed_rows_matched + typed.fallback_candidates
    );
    assert!(typed.physical_candidates >= typed.matched_winners);
    assert!(typed.schema_pruned_file_rows + typed.schema_pruned_delta_rows > 0);
    assert!(typed.schema_summary_pruned_file_rows <= typed.schema_pruned_file_rows);
    assert_eq!(
        typed.schema_summary_pruned_file_groups == 0,
        typed.schema_summary_pruned_file_rows == 0
    );
    assert!(typed.predicate_evaluations >= typed.matched_winners);
    assert!(typed.point_resolved_winners >= typed.predicate_evaluations);
    {
        let state = db.state.read().unwrap();
        let claim_index = db.claim_index.read().unwrap();
        let resource_index = db.resource_index.read().unwrap();
        let (bound, _) = cognivium_query::compile(
            &request.cypher,
            &request.parameters,
            state.commit_seq,
            5,
            request.max_rows,
        )
        .unwrap();
        let capabilities =
            QueryAccessCapabilities::from_indexes(claim_index.as_ref(), resource_index.as_ref());
        let catalog = query_statistics(
            &state,
            "tenant-a",
            &bound,
            claim_index.watermark().delta_seq.0,
            capabilities,
        );
        let authority = scan_query_statistics(
            &state,
            "tenant-a",
            &bound,
            claim_index.watermark().delta_seq.0,
            capabilities,
        );
        assert_eq!(catalog.claim_rows, 32);
        assert_eq!(catalog.left_filtered_rows, 1);
        assert_eq!(catalog.left_filtered_rows, authority.left_filtered_rows);
        assert_eq!(authority.claim_rows, 1);
    }
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let restarted = reopened.query("tenant-a", &request).unwrap();
    assert_eq!(restarted.rows, result.rows);
    assert_eq!(
        restarted.plan.statistics_source,
        StatisticsSource::IncrementalCatalog
    );
}

#[test]
fn historical_typed_authority_scan_revalidates_closures_updates_and_deletes() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.upsert_resource(
        "tenant-a",
        "typed-history-create-1",
        &resource_request(1, BTreeMap::new()),
    )
    .unwrap();
    db.upsert_resource(
        "tenant-a",
        "typed-history-create-2",
        &resource_request(2, BTreeMap::new()),
    )
    .unwrap();
    db.upsert_resource(
        "tenant-b",
        "typed-history-cross-tenant",
        &resource_request(3, BTreeMap::new()),
    )
    .unwrap();
    let historical_sequence = db.metrics().unwrap().commit_seq;
    db.checkpoint().unwrap();

    let mut update = resource_request(1, BTreeMap::new());
    update.expected_version = Some(1);
    if let ResourcePayload::Resource { iri, .. } = &mut update.payload {
        *iri = "urn:query-access:updated".into();
    }
    db.upsert_resource("tenant-a", "typed-history-update", &update)
        .unwrap();
    db.delete_resource(
        "tenant-a",
        "query-access-002",
        "typed-history-delete",
        &DeleteRequest {
            expected_version: 1,
            reason: "typed history test".into(),
        },
    )
    .unwrap();

    let historical = db
        .query(
            "tenant-a",
            &query_request(
                &format!(
                    "EXPLAIN ANALYZE MATCH (r:Resource) AS OF SYSTEM TIME {historical_sequence} RETURN r.id ORDER BY r.id LIMIT 100"
                ),
                1,
            ),
        )
        .unwrap();
    assert_eq!(
        historical.rows,
        vec![
            serde_json::json!({"id": "query-access-001"}),
            serde_json::json!({"id": "query-access-002"}),
        ]
    );
    let trace = historical
        .plan
        .storage_typed_scan
        .expect("historical query uses the typed authority adapter");
    assert!(trace.eligible_bases > 0);
    assert_eq!(trace.matched_winners, 2);
    assert!(trace.typed_rows_matched >= 2);
    assert_eq!(trace.closure_lookups, 2);
    assert!(trace.closure_source.resident_calls + trace.closure_source.source_calls >= 2);
    assert_eq!(historical.plan.scanned_rows, Some(2));
}

#[test]
fn paged_typed_authority_scan_preserves_global_logical_skip_order() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for number in 0..300 {
        db.upsert_resource(
            "tenant-a",
            &format!("typed-page-create-{number}"),
            &resource_request(number, BTreeMap::new()),
        )
        .unwrap();
    }
    let snapshot = db.metrics().unwrap().commit_seq;
    db.upsert_resource(
        "tenant-b",
        "typed-page-later-write",
        &resource_request(999, BTreeMap::new()),
    )
    .unwrap();
    let mut request = query_request(
        &format!(
            "EXPLAIN ANALYZE MATCH (r:Resource) AS OF SYSTEM TIME {snapshot} RETURN r.id SKIP 271 LIMIT 7"
        ),
        1,
    );
    request.max_scan_rows = 10_000;
    request.deadline_ms = 10_000;

    let result = db.query("tenant-a", &request).unwrap();
    assert_eq!(
        result.rows,
        (271..278)
            .map(|number| serde_json::json!({"id": format!("query-access-{number:03}")}))
            .collect::<Vec<_>>()
    );
    assert_eq!(result.plan.scanned_rows, Some(300));
    let trace = result
        .plan
        .storage_typed_scan
        .expect("historical authority scan uses bounded storage pages");
    assert!(trace.pages >= 2);
    assert_eq!(trace.continuation_pages + 1, trace.pages);
    assert!(trace.candidate_window_capacity <= 257);
    assert!(trace.candidate_admitted_bytes < 64 * 1024);
    assert!(trace.cursor_skipped_delta_boundary_versions > 0);
}

#[test]
fn typed_query_failure_retains_completed_page_work_and_releases_results() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for number in 0..300 {
        db.upsert_resource(
            "tenant-a",
            &format!("typed-failure-create-{number}"),
            &resource_request(number, BTreeMap::new()),
        )
        .unwrap();
    }
    let snapshot = db.metrics().unwrap().commit_seq;
    db.upsert_resource(
        "tenant-b",
        "typed-failure-later-write",
        &resource_request(999, BTreeMap::new()),
    )
    .unwrap();
    let before = db.metrics().unwrap().query_result_memory.used;
    let mut request = query_request(
        &format!(
            "EXPLAIN ANALYZE MATCH (r:Resource) AS OF SYSTEM TIME {snapshot} RETURN r.id LIMIT 300"
        ),
        1,
    );
    request.max_rows = 300;
    request.max_scan_rows = 1;
    request.deadline_ms = 10_000;

    let failure = db.query_with_receipt("tenant-a", &request).unwrap_err();
    assert!(matches!(failure.error, Error::InvalidInput(_)));
    let receipt = failure.receipt.expect("execution failure has a receipt");
    assert_eq!(receipt.version, QUERY_FAILURE_RECEIPT_VERSION);
    assert_eq!(receipt.stage, QueryFailureStage::RowProcessing);
    assert!(!receipt.work_complete);
    assert_eq!(receipt.snapshot_seq, snapshot);
    assert_eq!(receipt.completed_pages, 1);
    assert_eq!(receipt.failed_page_ordinal, None);
    assert_eq!(receipt.scanned_rows, Some(2));
    assert_eq!(receipt.discarded_rows, Some(1));
    let storage = receipt
        .storage_typed_scan
        .as_ref()
        .expect("typed work is retained on failure");
    assert_eq!(storage.pages, 1);
    assert!(storage.delta_rows_considered > 0);
    assert!(storage.authority_source.resident_calls + storage.authority_source.source_calls > 0);
    let wire = serde_json::to_string(&receipt).unwrap();
    assert!(!wire.contains("tenant-a"));
    assert!(!wire.contains("MATCH"));
    assert_eq!(db.metrics().unwrap().query_result_memory.used, before);
}

#[test]
fn query_validation_failure_does_not_fabricate_execution_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let mut request = query_request("MATCH (r:Resource) RETURN r.id LIMIT 1", 1);
    request.max_scan_rows = 0;
    let failure = db.query_with_receipt("tenant-a", &request).unwrap_err();
    assert!(matches!(failure.error, Error::InvalidInput(_)));
    assert!(failure.receipt.is_none());
}

#[derive(Debug)]
struct FailAfterFirstIndex<'a> {
    inner: &'a dyn Index,
    searches: AtomicU64,
}

#[derive(Debug)]
struct DescriptorOverrideIndex<'a> {
    inner: &'a dyn Index,
    descriptor: IndexDescriptor,
}

#[derive(Debug)]
struct FailingIndex {
    only_key: Option<&'static str>,
    inner: Arc<dyn MutableIndex>,
    code: &'static str,
}

impl Index for FailingIndex {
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
        if let Some(key) = self.only_key
            && !matches!(query, IndexQuery::Exact { value, .. } if value == key)
        {
            return self.inner.search(query, budget);
        }
        Err(cognivium_common::StableError::new(
            self.code,
            "index failure routes to fixed storage authority",
        ))
    }

    fn statistics(&self) -> cognivium_common::Result<cognivium_index_api::IndexStatistics> {
        self.inner.statistics()
    }

    fn verify(&self) -> cognivium_common::Result<()> {
        self.inner.verify()
    }

    fn resident_memory_bytes(&self) -> cognivium_common::Result<u64> {
        self.inner.resident_memory_bytes()
    }
}

impl MutableIndex for FailingIndex {
    fn apply_memory(
        &self,
        deltas: &[IndexDelta],
    ) -> cognivium_common::Result<cognivium_index_api::memory::IndexMemoryEstimate> {
        self.inner.apply_memory(deltas)
    }

    fn apply(
        &self,
        deltas: &[IndexDelta],
    ) -> cognivium_common::Result<cognivium_index_api::IndexWatermark> {
        self.inner.apply(deltas)
    }

    fn flush(&self) -> cognivium_common::Result<cognivium_index_api::IndexWatermark> {
        self.inner.flush()
    }
}

#[test]
fn index_failure_routes_to_fixed_paged_typed_authority_before_resident_scan() {
    check_index_fallback_source(false);
}

#[test]
fn index_failure_uses_decoded_groups_without_reporting_source_reads() {
    check_index_fallback_source(true);
}

fn check_index_fallback_source(cache_groups: bool) {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    if !cache_groups {
        // Select the source-reading path even after the indexed reference query.
        config.storage.columnar.max_cached_row_group_bytes = 1;
    }
    let db = Database::open(config).unwrap();
    for number in 0..300 {
        db.upsert_resource(
            "tenant-a",
            &format!("typed-index-fallback-{number}"),
            &resource_request(
                number,
                BTreeMap::from([(
                    "route".into(),
                    serde_json::json!(if number == 271 { "selected" } else { "other" }),
                )]),
            ),
        )
        .unwrap();
    }
    db.upsert_resource(
        "tenant-b",
        "typed-index-fallback-other-tenant",
        &resource_request(
            999,
            BTreeMap::from([("route".into(), serde_json::json!("selected"))]),
        ),
    )
    .unwrap();
    db.checkpoint().unwrap();
    let request = query_request(
        "EXPLAIN ANALYZE MATCH (r:Resource) WHERE r.attr.route = 'selected' RETURN r.id LIMIT 100",
        1,
    );
    let indexed = db.query("tenant-a", &request).unwrap();
    assert_eq!(
        indexed.plan.actual_access_operator,
        Some(PhysicalOperator::ExactIndexLookup)
    );
    assert!(indexed.plan.storage_typed_scan.is_none());
    let expected = indexed.rows.clone();
    drop(indexed);

    let original = db.resource_index.read().unwrap().clone();
    *db.resource_index.write().unwrap() = Arc::new(FailingIndex {
        only_key: None,
        inner: original.clone(),
        code: "INJECTED_INDEX_FAILURE",
    });
    let fallback = db.query("tenant-a", &request).unwrap();
    assert_eq!(fallback.rows, expected);
    assert_eq!(
        fallback.plan.actual_access_operator,
        Some(PhysicalOperator::AuthorityResourceScan)
    );
    assert!(fallback.plan.degraded);
    assert_eq!(
        fallback.plan.degradation_reason.as_deref(),
        Some("INDEX_ACCESS_FAILED")
    );
    assert_eq!(fallback.plan.scanned_rows, Some(300));
    let typed = fallback
        .plan
        .storage_typed_scan
        .as_ref()
        .expect("index failure must use the fixed typed authority route");
    assert!(typed.pages >= 2);
    assert!(typed.eligible_bases > 0);
    assert_eq!(typed.matched_winners, 300);
    assert!(typed.typed_pack_coalesced_groups > 0);
    assert_eq!(typed.typed_pack_fragmented_groups, 0);
    assert_eq!(
        typed.typed_pack_read_calls,
        typed.typed_pack_coalesced_groups
    );
    assert!(typed.typed_pack_coalesced_extra_read_bytes > 0);
    assert!(typed.candidate_source.source_calls > 0);
    assert!(typed.authority_point_batch_calls > 0);
    assert_eq!(typed.authority_point_batch_ids, 300);
    assert_eq!(typed.point_resolved_winners, 300);
    let reads = &typed.authority_source;
    if cache_groups {
        assert_eq!(reads.resident_calls + reads.source_calls, 0);
        assert_eq!(typed.authority_payload_read_bytes, 0);
    } else {
        assert!(reads.resident_calls + reads.source_calls > 0);
    }
    drop(fallback);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, 0);

    *db.resource_index.write().unwrap() = Arc::new(FailingIndex {
        only_key: None,
        inner: original,
        code: "DEADLINE_EXCEEDED",
    });
    assert!(matches!(
        db.query("tenant-a", &request).unwrap_err(),
        Error::DeadlineExceeded
    ));
    assert_eq!(db.metrics().unwrap().query_result_memory.used, 0);
}

impl Index for DescriptorOverrideIndex<'_> {
    fn descriptor(&self) -> &IndexDescriptor {
        &self.descriptor
    }

    fn watermark(&self) -> cognivium_index_api::IndexWatermark {
        self.inner.watermark()
    }

    fn search(
        &self,
        query: &IndexQuery,
        budget: &mut ResourceBudget,
    ) -> cognivium_common::Result<cognivium_types::CandidateSet> {
        self.inner.search(query, budget)
    }

    fn statistics(&self) -> cognivium_common::Result<cognivium_index_api::IndexStatistics> {
        self.inner.statistics()
    }

    fn verify(&self) -> cognivium_common::Result<()> {
        self.inner.verify()
    }
}

#[test]
fn numeric_range_is_exact_typed_tenant_safe_restartable_and_capability_gated() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let values = [
        (0, serde_json::json!(-1.5)),
        (1, serde_json::json!(0)),
        (2, serde_json::json!(10)),
        (3, serde_json::json!(9_007_199_254_740_992_u64)),
        (4, serde_json::json!(9_007_199_254_740_993_u64)),
        (5, serde_json::json!("9007199254740993")),
    ];
    for (number, value) in values {
        db.upsert_resource(
            "tenant-a",
            &format!("numeric-range-{number}"),
            &resource_request(number, BTreeMap::from([("ordinal".into(), value)])),
        )
        .unwrap();
    }
    db.upsert_resource(
        "tenant-b",
        "numeric-range-cross-tenant",
        &resource_request(
            999,
            BTreeMap::from([(
                "ordinal".into(),
                serde_json::json!(9_007_199_254_740_993_u64),
            )]),
        ),
    )
    .unwrap();
    let request = query_request(
        "EXPLAIN ANALYZE MATCH (r:Resource) WHERE r.attr.ordinal > 9007199254740992 AND r.attr.ordinal <= 9007199254740993 RETURN r.id ORDER BY r.id LIMIT 100",
        1,
    );

    let indexed = db.query("tenant-a", &request).unwrap();
    assert_eq!(
        indexed.rows,
        vec![serde_json::json!({"id": "query-access-004"})]
    );
    assert_eq!(
        indexed.plan.actual_access_operator,
        Some(PhysicalOperator::RangeIndexLookup)
    );
    assert_eq!(indexed.plan.candidate_rows_by_path, vec![1]);
    assert_eq!(indexed.plan.scanned_rows, Some(1));

    let state = db.state.read().unwrap();
    let claim_index = db.claim_index.read().unwrap();
    let resource_index = db.resource_index.read().unwrap();
    let mut legacy_descriptor = resource_index.descriptor().clone();
    legacy_descriptor
        .capabilities
        .queries
        .remove(&QueryCapability::NumericRange);
    let legacy_index = DescriptorOverrideIndex {
        inner: resource_index.as_ref(),
        descriptor: legacy_descriptor,
    };
    let (bound, logical) = cognivium_query::compile(
        &request.cypher,
        &request.parameters,
        state.commit_seq,
        1,
        request.max_rows,
    )
    .unwrap();
    let current_statistics = query_statistics(
        &state,
        "tenant-a",
        &bound,
        resource_index.watermark().delta_seq.0,
        QueryAccessCapabilities::from_indexes(claim_index.as_ref(), resource_index.as_ref()),
    );
    let current_plan = BuiltinCostPlanner
        .plan(&bound, &logical, &current_statistics)
        .unwrap();
    assert!(matches!(
        current_plan.access_paths[0].constraint,
        AccessConstraint::Range {
            lower_ordinal: Some(0),
            upper_ordinal: Some(1),
            ..
        }
    ));
    let limits = QueryExecutionLimits {
        max_scan_rows: 100,
        max_join_build_rows: 100,
        max_path_frontier: 100,
        max_expanded_edges: 1_000,
        max_sort_rows: 100,
    };
    let mut authority_plan = current_plan.clone();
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
            result_memory: &db.query_result_memory,
        },
    )
    .unwrap();
    let failing = FailAfterFirstIndex {
        inner: resource_index.as_ref(),
        searches: AtomicU64::new(1),
    };
    let fallback = execute_bound_query(
        &state,
        "tenant-a",
        &bound,
        &current_plan,
        QueryExecutionContext {
            started: Instant::now(),
            deadline: Duration::from_secs(1),
            limits,
            claim_index: claim_index.as_ref(),
            resource_index: &failing,
            result_memory: &db.query_result_memory,
        },
    )
    .unwrap();
    assert_eq!(fallback.rows, authority.rows);
    assert!(fallback.degraded);
    assert_eq!(
        fallback.actual_access_operator,
        Some(PhysicalOperator::AuthorityResourceScan)
    );
    let statistics = query_statistics(
        &state,
        "tenant-a",
        &bound,
        legacy_index.watermark().delta_seq.0,
        QueryAccessCapabilities::from_indexes(claim_index.as_ref(), &legacy_index),
    );
    assert!(
        statistics
            .access_paths
            .iter()
            .all(|candidate| candidate.method != AccessMethod::RangeLookup)
    );
    let legacy_plan = BuiltinCostPlanner
        .plan(&bound, &logical, &statistics)
        .unwrap();
    assert_ne!(legacy_plan.operators[0], PhysicalOperator::RangeIndexLookup);
    drop(resource_index);
    drop(claim_index);
    drop(state);
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let restarted = reopened.query("tenant-a", &request).unwrap();
    assert_eq!(restarted.rows, indexed.rows);
    assert_eq!(
        restarted.plan.actual_access_operator,
        Some(PhysicalOperator::RangeIndexLookup)
    );
    assert_eq!(restarted.plan.candidate_rows, Some(1));
    assert_eq!(
        restarted.plan.statistics_source,
        StatisticsSource::IncrementalCatalog
    );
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
            result_memory: &db.query_result_memory,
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
            result_memory: &db.query_result_memory,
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

#[test]
fn relationship_endpoint_seeks_cover_both_directions_canonical_identity_and_fallback() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for number in 0..64 {
        db.upsert_resource(
            "tenant-a",
            &format!("relationship-resource-{number}"),
            &resource_request(number, BTreeMap::new()),
        )
        .unwrap();
        db.ingest(
            "tenant-a",
            &format!("relationship-claim-{number}"),
            relationship_observation(number),
        )
        .unwrap();
    }
    db.upsert_resource(
        "tenant-a",
        "relationship-canonical-resource",
        &ResourceWriteRequest {
            id: Some("relationship-canonical-id".into()),
            payload: ResourcePayload::Entity {
                canonical_id: "relationship:canonical".into(),
                entity_type: "test".into(),
                state: "active".into(),
                aliases: Vec::new(),
            },
            attributes: BTreeMap::new(),
            expected_version: None,
        },
    )
    .unwrap();
    let mut canonical_claim = relationship_observation(900);
    canonical_claim.subject = "relationship:canonical".into();
    canonical_claim.object = TypedValue::String("not-a-resource".into());
    db.ingest("tenant-a", "relationship-canonical-claim", canonical_claim)
        .unwrap();
    db.upsert_resource(
        "tenant-b",
        "relationship-cross-tenant-resource",
        &ResourceWriteRequest {
            id: Some("query-access-cross-tenant".into()),
            payload: ResourcePayload::Resource {
                iri: "urn:query-access:cross-tenant".into(),
                types: vec!["query-access".into()],
                scope: "test".into(),
            },
            attributes: BTreeMap::new(),
            expected_version: None,
        },
    )
    .unwrap();
    let mut cross_tenant_claim = relationship_observation(0);
    cross_tenant_claim.object = TypedValue::String("tenant-b-only".into());
    db.ingest(
        "tenant-b",
        "relationship-cross-tenant-claim",
        cross_tenant_claim,
    )
    .unwrap();

    let subject_request = query_request(
        "EXPLAIN ANALYZE MATCH (c:Claim)-[:SUBJECT]->(r:Resource) WHERE c.subject = 'query-access-000' RETURN c.id, r.id LIMIT 100",
        1,
    );
    let subject = db.query("tenant-a", &subject_request).unwrap();
    assert_eq!(subject.rows.len(), 1);
    assert_eq!(subject.rows[0]["r.id"], "query-access-000");
    assert_eq!(
        subject.plan.actual_access_operator,
        Some(PhysicalOperator::RelationshipEndpointLookup)
    );
    assert!(
        subject
            .plan
            .physical_operators
            .contains(&PhysicalOperator::ClaimThenIdentityLookup)
    );
    assert_eq!(subject.plan.candidate_rows_by_path, vec![1, 1]);
    assert_eq!(subject.plan.scanned_rows, Some(2));

    let object_request = query_request(
        "EXPLAIN ANALYZE MATCH (c:Claim)-[:OBJECT]->(r:Resource) WHERE r.id = 'query-access-000' RETURN c.id, r.id LIMIT 100",
        1,
    );
    let object = db.query("tenant-a", &object_request).unwrap();
    assert_eq!(object.rows.len(), 1);
    assert_eq!(object.rows[0]["r.id"], "query-access-000");
    assert_eq!(
        object.plan.actual_access_operator,
        Some(PhysicalOperator::RelationshipEndpointLookup)
    );
    assert!(
        object
            .plan
            .physical_operators
            .contains(&PhysicalOperator::ResourceThenClaimAdjacency)
    );
    assert_eq!(object.plan.candidate_rows_by_path, vec![1, 1]);

    let canonical = db
        .query(
            "tenant-a",
            &query_request(
                "EXPLAIN ANALYZE MATCH (c:Claim)-[:SUBJECT]->(r:Resource) WHERE c.subject = 'relationship:canonical' RETURN c.id, r.id LIMIT 100",
                1,
            ),
        )
        .unwrap();
    assert_eq!(canonical.rows.len(), 1);
    assert_eq!(canonical.rows[0]["r.id"], "relationship-canonical-id");
    assert_eq!(
        canonical.plan.actual_access_operator,
        Some(PhysicalOperator::RelationshipEndpointLookup)
    );

    let historical = db
        .query(
            "tenant-a",
            &query_request(
                "EXPLAIN ANALYZE MATCH (c:Claim)-[:SUBJECT]->(r:Resource) AS OF SYSTEM TIME 2 WHERE c.subject = 'query-access-000' RETURN c.id, r.id LIMIT 100",
                1,
            ),
        )
        .unwrap();
    assert_eq!(historical.rows.len(), 1);
    assert!(
        !historical
            .plan
            .physical_operators
            .contains(&PhysicalOperator::RelationshipEndpointLookup)
    );
    assert_ne!(
        historical.plan.actual_access_operator,
        Some(PhysicalOperator::RelationshipEndpointLookup)
    );

    let mut over_budget = subject_request.clone();
    over_budget.max_scan_rows = 1;
    assert!(db.query("tenant-a", &over_budget).is_err());

    let state = db.state.read().unwrap();
    let claim_index = db.claim_index.read().unwrap();
    let resource_index = db.resource_index.read().unwrap();
    let (bound, logical) = cognivium_query::compile(
        &subject_request.cypher,
        &subject_request.parameters,
        state.commit_seq,
        1,
        subject_request.max_rows,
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
    assert!(plan.relationship_access.is_some());
    let failing_resource = FailAfterFirstIndex {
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
            limits: QueryExecutionLimits {
                max_scan_rows: 2_000,
                max_join_build_rows: 1_000,
                max_path_frontier: 1_000,
                max_expanded_edges: 10_000,
                max_sort_rows: 1_000,
            },
            claim_index: claim_index.as_ref(),
            resource_index: &failing_resource,
            result_memory: &db.query_result_memory,
        },
    )
    .unwrap();
    assert_eq!(fallback.rows, subject.rows);
    assert!(fallback.degraded);
    assert_eq!(
        fallback.degradation_reason.as_deref(),
        Some("INDEX_ACCESS_FAILED")
    );
    assert_eq!(
        fallback.actual_access_operator,
        Some(PhysicalOperator::ClaimThenIdentityLookup)
    );
    drop(resource_index);
    drop(claim_index);
    drop(state);
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for request in [&subject_request, &object_request] {
        let result = reopened.query("tenant-a", request).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.plan.actual_access_operator,
            Some(PhysicalOperator::RelationshipEndpointLookup)
        );
    }
}

#[test]
fn scalar_membership_filters_resource_attributes_in_tenant_and_snapshot() {
    use serde_json::json;
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for (number, value) in [
        json!("red"),
        json!(9007199254740993_u64),
        json!("9007199254740993"),
        serde_json::Value::Null,
        json!(true),
    ]
    .into_iter()
    .enumerate()
    {
        let row = resource_request(number, BTreeMap::from([("tag".into(), value)]));
        db.upsert_resource("tenant-a", &format!("member-{number}"), &row)
            .unwrap();
    }
    db.upsert_resource(
        "tenant-a",
        "missing-tag",
        &resource_request(6, BTreeMap::new()),
    )
    .unwrap();
    let other = resource_request(99, BTreeMap::from([("tag".into(), json!("red"))]));
    db.upsert_resource("tenant-b", "other-member", &other)
        .unwrap();

    let mut req = query_request(
        "MATCH (r:Resource) WHERE r.attr.tag IN $tags AND r.id >= 'query-access-000' RETURN r.id ORDER BY r.id LIMIT 10",
        1,
    );
    req.parameters.insert(
        "tags".into(),
        json!(["red", 9007199254740993_u64, null, true, "red"]),
    );
    let expected = vec![
        json!({"id":"query-access-000"}),
        json!({"id":"query-access-001"}),
        json!({"id":"query-access-004"}),
    ];
    assert_eq!(db.query("tenant-a", &req).unwrap().rows, expected);
    let old = db.query("tenant-b", &req).unwrap();
    assert_eq!(old.rows, vec![json!({"id":"query-access-099"})]);
    req.cypher =
        "MATCH (r:Resource) AS OF SYSTEM TIME 1 WHERE r.attr.tag IN $tags RETURN r.id LIMIT 10"
            .into();
    assert_eq!(
        db.query("tenant-a", &req).unwrap().rows,
        vec![json!({"id":"query-access-000"})]
    );
    req.cypher = "MATCH (r:Resource) WHERE r.attr.tag IN [] RETURN COUNT(*) LIMIT 1".into();
    assert_eq!(
        db.query("tenant-a", &req).unwrap().rows,
        vec![json!({"count":0})]
    );
}

#[test]
fn membership_index_unions_complete_postings_and_discards_partial_failures() {
    use serde_json::json;
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for i in 0..40 {
        let tag = match i {
            0 => json!(7),
            1 => json!("7"),
            2 => json!("selected"),
            3 => json!(-0.0),
            4 => json!(0.0),
            _ => json!("common"),
        };
        db.upsert_resource(
            "tenant-a",
            &format!("membership-{i}"),
            &resource_request(i, BTreeMap::from([("tag".into(), tag)])),
        )
        .unwrap();
    }
    let mut request = query_request(
        "EXPLAIN ANALYZE MATCH (r:Resource) WHERE r.attr.tag IN $tags RETURN COUNT(*) LIMIT 1",
        1,
    );
    for (tags, count, candidates) in [
        (json!([7, "selected", 7]), 2, 3),
        (json!([7, "7", "selected"]), 3, 3),
        (json!([-0.0]), 2, 2),
        (json!([]), 0, 0),
    ] {
        request.parameters.insert("tags".into(), tags);
        let result = db.query("tenant-a", &request).unwrap();
        assert_eq!(result.rows, [json!({"count": count})]);
        assert_eq!(
            result.plan.actual_access_operator,
            Some(PhysicalOperator::MembershipIndexLookup)
        );
        assert_eq!(result.plan.candidate_rows, Some(candidates));
        assert_eq!(result.plan.scanned_rows, Some(candidates));
    }
    let mut equality = query_request(
        "EXPLAIN ANALYZE MATCH (r:Resource) WHERE r.attr.tag = $tag RETURN COUNT(*) LIMIT 1",
        1,
    );
    for zero in [json!(-0.0), json!(0.0)] {
        equality.parameters.insert("tag".into(), zero);
        let result = db.query("tenant-a", &equality).unwrap();
        assert_eq!(
            result.rows,
            [json!({"count": 2})],
            "float equality must cover both signed zeros"
        );
    }

    request
        .parameters
        .insert("tags".into(), json!((0..256).collect::<Vec<_>>()));
    let dense = db.query("tenant-a", &request).unwrap();
    assert_eq!(dense.rows, [json!({"count": 1})]);
    assert_eq!(
        dense.plan.actual_access_operator,
        Some(PhysicalOperator::AuthorityResourceScan)
    );

    request
        .parameters
        .insert("tags".into(), json!([7, "selected"]));
    let original = db.resource_index.read().unwrap().clone();
    *db.resource_index.write().unwrap() = Arc::new(FailingIndex {
        only_key: Some("selected"),
        inner: original,
        code: "INJECTED_INDEX_FAILURE",
    });
    let recovered = db.query("tenant-a", &request).unwrap();
    assert_eq!(recovered.rows, [json!({"count": 2})]);
    assert_eq!(
        recovered.plan.degradation_reason.as_deref(),
        Some("INDEX_ACCESS_FAILED")
    );
    assert_eq!(recovered.plan.scanned_rows, Some(40));
}

#[test]
fn late_selective_attribute_limits_actual_authority_checks() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for number in 0..24 {
        let mut fields = (0..16)
            .map(|key| (format!("k{key}"), serde_json::json!("common")))
            .collect::<BTreeMap<_, _>>();
        fields.insert("rare".into(), serde_json::json!(number == 17));
        db.upsert_resource(
            "tenant-a",
            &format!("shortlist-{number}"),
            &resource_request(number, fields),
        )
        .unwrap();
    }
    let common = (0..16)
        .map(|key| format!("r.attr.k{key} = 'common'"))
        .collect::<Vec<_>>()
        .join(" AND ");
    for condition in [
        format!("{common} AND r.attr.rare = $want"),
        format!("r.attr.rare = $want AND {common}"),
    ] {
        let mut request = query_request(
            &format!("EXPLAIN ANALYZE MATCH (r:Resource) WHERE {condition} RETURN r.id LIMIT 10"),
            1,
        );
        request
            .parameters
            .insert("want".into(), serde_json::json!(true));
        let result = db.query("tenant-a", &request).unwrap();
        assert_eq!(
            result.rows,
            vec![serde_json::json!({"id":"query-access-017"})]
        );
        assert_eq!(
            result.plan.actual_access_operator,
            Some(PhysicalOperator::ExactIndexLookup)
        );
        assert_eq!(result.plan.candidate_rows_by_path, vec![1]);
        assert_eq!(result.plan.scanned_rows, Some(1));
        assert!(!result.plan.degraded);
    }
}
