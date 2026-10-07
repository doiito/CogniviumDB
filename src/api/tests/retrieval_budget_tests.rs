use super::*;
use serde_json::json;

async fn request(app: Router, value: serde_json::Value) -> Response {
    app.oneshot(
        Request::builder()
            .method("POST")
            .uri("/v1/retrieval/graph-rag")
            .header("content-type", "application/json")
            .header("authorization", "Bearer retrieval-key")
            .body(Body::from(serde_json::to_vec(&value).unwrap()))
            .unwrap(),
    )
    .await
    .unwrap()
}

fn app(db: Arc<Database>) -> Router {
    router(
        db,
        ApiKeys::parse("retrieval-key=tenant-a").unwrap(),
        1024 * 1024,
    )
}

#[tokio::test]
async fn retrieval_index_work_is_independent_of_result_limit_on_real_centroid_pages() {
    let dir = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
    let mut expected = Vec::new();
    for ordinal in 0..8 {
        let mut input = graph_observation(&format!("indexed:{ordinal}"), "target:shared");
        input.text = "indexed budget witness".into();
        input.embedding = vec![0.0; 64];
        input.embedding[0] = 1.0;
        input.embedding[ordinal + 1] = 0.1;
        expected.extend(
            db.ingest("tenant-a", &format!("budget-{ordinal}"), input)
                .unwrap()
                .claim_ids,
        );
    }
    db.build_index_generation(
        "system",
        "budget-build",
        &IndexBuildRequest {
            index_id: "claim-vector".into(),
            provider: "builtin.vector.paged-exact".into(),
            config: json!({
                "dimension": 64,
                "max_documents": 272,
                "max_tenants": 4,
                "max_pages": 272,
                "max_query_k": 100,
                "max_rerank_candidates": 800,
                "candidate_quantization": {
                    "provider_id": "builtin.vector.segmented-rabitq4",
                    "rerank_factor": 8,
                    "exact_scan_threshold": 1,
                    "maximum_model_file_bytes": 1048576,
                    "maximum_model_resident_bytes": 4194304
                },
                "partitioning": {
                    "partition_count": 256,
                    "max_training_vectors": 272,
                    "training_iterations": 4,
                    "nprobe": 8,
                    "max_partitions_per_tenant": 256,
                    "maximum_model_file_bytes": 1048576,
                    "maximum_model_resident_bytes": 4194304
                }
            }),
        },
    )
    .unwrap();
    db.activate_index_generation(
        "system",
        "claim-vector",
        "budget-activate",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();
    let mut vector = vec![0.0; 64];
    vector[0] = 1.0;
    let body = |work| {
        json!({
            "query": "indexed", "query_vector": vector, "max_candidates": 100,
            "max_index_work": work, "max_hops": 0, "valid_time": 1
        })
    };
    let before = db.metrics().unwrap().paged_vector_io;
    let low = request(app(db.clone()), body(200)).await;
    assert_eq!(low.status(), StatusCode::OK);
    let low: EvidenceBundle =
        serde_json::from_slice(&to_bytes(low.into_body(), 1024 * 1024).await.unwrap()).unwrap();
    assert!(
        low.degradation
            .iter()
            .any(|reason| reason.contains("BUDGET_EXCEEDED"))
    );
    let rejected = db.metrics().unwrap().paged_vector_io;
    assert_eq!(rejected.budget_aborts, before.budget_aborts + 1);
    assert_eq!(rejected.quantized_queries, before.quantized_queries);

    // 256 covers the coarse model alone, but not the preceding fulltext work.
    let shared = request(app(db.clone()), body(256)).await;
    assert_eq!(shared.status(), StatusCode::OK);
    let shared: EvidenceBundle =
        serde_json::from_slice(&to_bytes(shared.into_body(), 1024 * 1024).await.unwrap()).unwrap();
    assert!(
        shared
            .degradation
            .iter()
            .any(|reason| reason.contains("BUDGET_EXCEEDED"))
    );
    let rejected = db.metrics().unwrap().paged_vector_io;
    assert_eq!(rejected.budget_aborts, before.budget_aborts + 2);
    assert_eq!(rejected.quantized_queries, before.quantized_queries);

    let high = request(app(db.clone()), body(1_000_000)).await;
    assert_eq!(high.status(), StatusCode::OK);
    let high: EvidenceBundle =
        serde_json::from_slice(&to_bytes(high.into_body(), 1024 * 1024).await.unwrap()).unwrap();
    assert!(high.degradation.is_empty(), "{:?}", high.degradation);
    assert_eq!(high.trace.vector_index_generation, 2);
    let mut actual = high
        .facts
        .iter()
        .map(|fact| fact.claim.id.clone())
        .collect::<Vec<_>>();
    actual.sort();
    expected.sort();
    assert_eq!(actual, expected);
    assert_eq!(high.facts.len(), low.facts.len());
    let scanned = db.metrics().unwrap().paged_vector_io;
    assert_eq!(scanned.budget_aborts, rejected.budget_aborts);
    assert!(scanned.quantized_queries > rejected.quantized_queries);
    assert!(scanned.quantized_code_pages > rejected.quantized_code_pages);
    assert!(scanned.quantized_code_bytes > rejected.quantized_code_bytes);
}

#[tokio::test]
async fn retrieval_index_work_rejects_invalid_values_before_query_execution() {
    let dir = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
    for work in [
        json!(0),
        json!(100_000_001),
        json!(-1),
        json!(1.5),
        json!(null),
    ] {
        let response = request(
            app(db.clone()),
            json!({"query": "indexed", "max_index_work": work}),
        )
        .await;
        assert!(response.status().is_client_error(), "{}", response.status());
    }
    assert_eq!(db.metrics().unwrap().queries_total, 0);
    for work in [1, 100_000_000] {
        let response = request(
            app(db.clone()),
            json!({
                "query": "indexed", "max_index_work": work, "max_hops": 0
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
    }
}
