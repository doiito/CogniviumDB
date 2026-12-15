use super::*;
use cogniviumdb::DatabaseConfig;
use cogniviumdb::model::{
    ClaimStatus, ClaimTransitionRequest, EvidenceInput, IndexActivationRequest, IndexBuildRequest,
    ObservationInput, RetrievalMode, RetrievalRequest, TypedValue,
};

const TENANT: &str = "graph-proof-tenant";
const HUB: &str = "urn:graph-proof:hub";

struct Fixture {
    _directory: tempfile::TempDir,
    database: Database,
    expectation: GraphExpectation,
    budget: QueryBudget,
    ids: Vec<String>,
}

impl Fixture {
    fn new() -> Self {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        let mut ids = Vec::new();
        for (key, text) in [
            ("seed", "uniqueseedtoken"),
            ("second", "secondtext"),
            ("third", "thirdtext"),
        ] {
            let result = database.ingest(TENANT, key, input(key, text)).unwrap();
            ids.push(result.claim_ids[0].clone());
            if key == "second" {
                transition(
                    &database,
                    &ids[1],
                    result.commit_seq,
                    ClaimStatus::Contested,
                );
            }
        }
        let mut future = input("future", "futuretext");
        future.valid_from = 2;
        database.ingest(TENANT, "future", future).unwrap();
        let mut past = input("past", "pasttext");
        past.valid_to = Some(1);
        database.ingest(TENANT, "past", past).unwrap();
        let rejected = database
            .ingest(TENANT, "rejected", input("rejected", "rejectedtext"))
            .unwrap();
        transition(
            &database,
            &rejected.claim_ids[0],
            rejected.commit_seq,
            ClaimStatus::Rejected,
        );
        database
            .ingest("foreign", "foreign", input("foreign", "foreigntext"))
            .unwrap();
        database
            .build_index_generation(
                "system",
                "graph-build",
                &IndexBuildRequest {
                    index_id: "claim-graph".into(),
                    provider: "builtin.graph.csr-csc".into(),
                    config: serde_json::json!({}),
                },
            )
            .unwrap();
        database
            .activate_index_generation(
                "system",
                "claim-graph",
                "graph-activate",
                &IndexActivationRequest {
                    generation: 2,
                    expected_active_generation: Some(1),
                },
            )
            .unwrap();
        let (_, workload) = super::super::super::rotation_test_support::plan_and_workload();
        Self {
            expectation: GraphExpectation {
                generation: 2,
                watermark: database.metrics().unwrap().commit_seq,
            },
            budget: QueryBudget::from_plan(&workload).unwrap(),
            _directory: directory,
            database,
            ids,
        }
    }

    fn retrieve(&self, query: &str) -> EvidenceBundle {
        self.database
            .retrieve(
                TENANT,
                &RetrievalRequest {
                    max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
                    query: query.into(),
                    query_vector: Vec::new(),
                    max_hops: 1,
                    max_candidates: self.budget.max_rows,
                    max_evidence: self.budget.max_rows,
                    valid_time: Some(VALID_TIME),
                    snapshot_seq: None,
                    mode: RetrievalMode::Strict,
                    ..RetrievalRequest::default()
                },
            )
            .unwrap()
    }

    fn validate(&self, response: &EvidenceBundle) -> Result<Option<SaturatedGraphProof>> {
        self.expectation
            .validate(&self.database, self.budget, TENANT, &self.ids[0], response)
    }
}

fn input(key: &str, text: &str) -> ObservationInput {
    ObservationInput {
        subject: format!("urn:graph-proof:{key}"),
        predicate: "related".into(),
        object: TypedValue::Resource(HUB.into()),
        valid_from: 0,
        valid_to: None,
        confidence: 0.99,
        text: text.into(),
        embedding: Vec::new(),
        context_hash: None,
        attributes: Default::default(),
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: "urn:graph-proof:evidence".into(),
            content_hash: "sha256:graph-proof".into(),
            locator: key.into(),
            trust: 0.99,
        },
    }
}

fn transition(database: &Database, id: &str, version: u64, status: ClaimStatus) {
    database
        .transition_claim(
            TENANT,
            id,
            &format!("transition-{id}"),
            &ClaimTransitionRequest {
                expected_system_from: version,
                new_status: status,
                superseded_by: None,
                actor: "proof-test".into(),
                reason: "test public visibility".into(),
            },
        )
        .unwrap();
}

#[test]
fn real_entity_saturation_is_complete_while_subset_requires_expansion() {
    let fixture = Fixture::new();
    let saturated = fixture.retrieve(HUB);
    assert_eq!(saturated.facts.len(), 3);
    assert_eq!(saturated.trace.expanded_candidates, 0);
    assert!(saturated.trace.graph_adjacency_visits.unwrap() > 0);
    // This real public response is the counterexample to the former unconditional assertion.
    assert!(!saturated.facts.iter().any(|fact| {
        fact.channels
            .iter()
            .any(|channel| channel == "graph_proximity")
    }));
    let proof = fixture.validate(&saturated).unwrap().unwrap();
    assert_eq!(proof.count(), 3);
    let mut reordered = saturated.clone();
    reordered.facts.reverse();
    assert_eq!(fixture.validate(&reordered).unwrap(), Some(proof));

    let subset = fixture.retrieve("uniqueseedtoken");
    assert!(subset.trace.expanded_candidates > 0);
    assert!(subset.facts.iter().any(|fact| {
        fact.claim.id != fixture.ids[0]
            && fact
                .channels
                .iter()
                .any(|channel| channel == "graph_proximity")
    }));
    assert_eq!(fixture.validate(&subset).unwrap(), None);
    let mut lost_channel = subset.clone();
    for fact in &mut lost_channel.facts {
        fact.channels.retain(|channel| channel != "graph_proximity");
    }
    assert!(fixture.validate(&lost_channel).is_err());
    let baseline = crate::oracle::WindowOracle::new([1; 32]).finish();
    let mut unchanged = crate::oracle::WindowOracle::new([1; 32]);
    unchanged.saturated_graph(None);
    assert_eq!(baseline, unchanged.finish());
    let mut bound = crate::oracle::WindowOracle::new([1; 32]);
    bound.saturated_graph(Some(proof));
    let changed = bound.finish();
    assert_ne!(baseline.0, changed.0);
    assert_ne!(baseline.1, changed.1);
}

#[test]
fn saturated_graph_rejects_forged_facts_trace_and_plan_bindings() {
    let fixture = Fixture::new();
    let healthy = fixture.retrieve(HUB);
    assert!(fixture.validate(&healthy).unwrap().is_some());
    for fault in 0..21 {
        let mut wrong = healthy.clone();
        match fault {
            0 => {
                wrong.facts.pop();
            }
            1 => {
                wrong.facts.push(wrong.facts[0].clone());
            }
            2 => {
                let non_target = wrong
                    .facts
                    .iter_mut()
                    .find(|fact| fact.claim.id != fixture.ids[0])
                    .unwrap();
                non_target.claim.id = "foreign-id-same-count".into();
            }
            3 => wrong.facts[0].claim.tenant_id = "foreign".into(),
            4 => wrong.snapshot_seq += 1,
            5 => wrong.trace.snapshot_seq += 1,
            6 => wrong.valid_time += 1,
            7 => wrong.trace.graph_index_generation += 1,
            8 => wrong.trace.graph_access_operator = Some("AuthorityGraphExpand".into()),
            9 => wrong.trace.graph_adjacency_visits = Some(0),
            10 => wrong.trace.graph_adjacency_visits = None,
            11 => wrong.facts[0].channels.push("graph_proximity".into()),
            12 => wrong.truncated = true,
            13 => wrong.degradation.push("fallback".into()),
            14 => wrong.trace.index_degradation_reason = Some("fallback".into()),
            15 => wrong.facts[0].claim.valid_from = 2,
            16 => wrong.facts[0].claim.valid_to = Some(1),
            17 => wrong.facts[0].claim.system_to = Some(fixture.expectation.watermark),
            18 => wrong.facts[0].claim.status = ClaimStatus::Rejected,
            19 => wrong.facts.clear(),
            _ => wrong.facts[0].claim.system_from = fixture.expectation.watermark + 1,
        }
        assert!(fixture.validate(&wrong).is_err(), "fault {fault}");
    }
    assert!(
        fixture
            .expectation
            .validate(
                &fixture.database,
                fixture.budget,
                "foreign",
                &fixture.ids[0],
                &healthy
            )
            .is_err()
    );
    for fault in 0..3 {
        let mut metrics = fixture.database.metrics().unwrap();
        match fault {
            0 => metrics.commit_seq += 1,
            1 => metrics.claim_graph_index_generation += 1,
            _ => metrics.claim_graph_index_delta_seq += 1,
        }
        assert!(fixture.expectation.validate_runtime(&metrics).is_err());
    }
    let unbound = super::super::oracle::ActiveIndexExpectations::new(vec![(
        crate::index_registry::IndexOracle::ClaimGraph,
        2,
        0,
        fixture.expectation.watermark,
        true,
    )])
    .unwrap();
    let probe = unbound.begin(&fixture.database).unwrap();
    assert!(
        unbound
            .validate_retrieval(&fixture.database, probe, &healthy, TENANT, &fixture.ids[0])
            .is_err()
    );
    let (plan, workload) = super::super::super::rotation_test_support::plan_and_workload();
    let bound = unbound.bind_query_plan(&plan, &workload).unwrap();
    assert!(
        bound
            .validate_retrieval(&fixture.database, probe, &healthy, TENANT, &fixture.ids[0])
            .unwrap()
            .is_some()
    );
    fixture
        .database
        .ingest(TENANT, "head-drift", input("head-drift", "newtext"))
        .unwrap();
    assert!(fixture.validate(&healthy).is_err());
}

#[test]
fn saturated_graph_fails_closed_at_result_and_scan_caps() {
    let fixture = Fixture::new();
    let response = fixture.retrieve(HUB);
    for maximum in [2, 3] {
        let budget = QueryBudget {
            max_rows: maximum,
            ..fixture.budget
        };
        assert!(
            fixture
                .expectation
                .validate(
                    &fixture.database,
                    budget,
                    TENANT,
                    &fixture.ids[0],
                    &response
                )
                .is_err()
        );
    }
    let exact_capacity = QueryBudget {
        max_rows: 4,
        ..fixture.budget
    };
    assert!(
        fixture
            .expectation
            .validate(
                &fixture.database,
                exact_capacity,
                TENANT,
                &fixture.ids[0],
                &response
            )
            .unwrap()
            .is_some()
    );
    let tiny_scan = QueryBudget {
        max_scan_rows: 1,
        ..fixture.budget
    };
    assert!(
        fixture
            .expectation
            .validate(
                &fixture.database,
                tiny_scan,
                TENANT,
                &fixture.ids[0],
                &response
            )
            .is_err()
    );
    let mut workload = super::super::super::rotation_test_support::plan_and_workload().1;
    workload.max_results_per_operation = 0;
    assert!(QueryBudget::from_plan(&workload).is_err());
}

#[test]
fn authoritative_query_receipts_and_exact_sets_are_required() {
    let fixture = Fixture::new();
    let response = fixture.retrieve(HUB);
    let ids = fixture
        .expectation
        .validate_facts(fixture.budget, TENANT, &response)
        .unwrap();
    let request = fixture.budget.request(format!(
        "EXPLAIN ANALYZE MATCH (c:Claim) AS OF SYSTEM TIME {} RETURN c.id ORDER BY c.id LIMIT {}",
        fixture.expectation.watermark, fixture.budget.max_rows,
    ));
    let authority = fixture.database.query(TENANT, &request).unwrap();
    validate_authority(
        &authority,
        fixture.budget,
        fixture.expectation.watermark,
        &ids,
    )
    .unwrap();
    assert_eq!(authority.rows.len(), 3); // excludes future, expired, rejected, historical and foreign Claims
    for fault in 0..11 {
        let mut wrong: QueryResponse =
            serde_json::from_value(serde_json::to_value(&authority).unwrap()).unwrap();
        match fault {
            0 => wrong.snapshot_seq += 1,
            1 => wrong.valid_time += 1,
            2 => wrong.plan.degraded = true,
            3 => wrong.plan.degradation_reason = Some("fallback".into()),
            4 => wrong.plan.scanned_rows = None,
            5 => wrong.plan.scanned_rows = Some(fixture.budget.max_scan_rows + 1),
            6 => wrong.plan.actual_rows = Some(0),
            7 => wrong.rows[1] = wrong.rows[0].clone(),
            8 => wrong.rows[0] = serde_json::json!({"id": "not-in-the-result"}),
            9 => wrong.rows[0] = serde_json::json!({"id": 42}),
            _ => wrong.mode = ExplainMode::Explain,
        }
        assert!(
            validate_authority(&wrong, fixture.budget, fixture.expectation.watermark, &ids)
                .is_err(),
            "fault {fault}"
        );
    }
}
