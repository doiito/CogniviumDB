use super::*;

#[test]
fn portable_scalar_quantized_ann_generations_activate_query_and_restart() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let mut value = super::tests::input();
    value.embedding = (0..64)
        .map(|dimension| ((dimension as f32 + 3.0) * 0.071).sin())
        .collect();
    let claim_id = db
        .ingest("tenant-a", "scalar-quantized-base", value)
        .unwrap()
        .claim_ids[0]
        .clone();

    for (offset, algorithm, metric) in [
        (0_u64, "builtin.vector.graph-fp16", "l2"),
        (1, "builtin.vector.graph-bf16", "l2_squared"),
        (2, "builtin.vector.graph-sq8", "inner_product"),
    ] {
        let generation = 2 + offset;
        db.build_index_generation(
            "system",
            &format!("build-scalar-quantized-{generation}"),
            &IndexBuildRequest {
                index_id: "claim-vector".into(),
                provider: "builtin.ann".into(),
                config: serde_json::json!({
                    "algorithm_id": algorithm,
                    "dimension": 64,
                    "metric": metric,
                    "max_visits": 256,
                    "rerank_factor": 8,
                    "min_recall": 1.0,
                    "recall_sample_size": 16,
                    "recall_k": 1
                }),
            },
        )
        .unwrap();
        db.activate_index_generation(
            "system",
            "claim-vector",
            &format!("activate-scalar-quantized-{generation}"),
            &IndexActivationRequest {
                generation,
                expected_active_generation: (generation > 2).then_some(generation - 1),
            },
        )
        .unwrap();
        let request = RetrievalRequest {
            query: "知识".into(),
            query_vector: (0..64)
                .map(|dimension| ((dimension as f32 + 3.0) * 0.071).sin())
                .collect(),
            max_hops: 1,
            max_candidates: 10,
            max_evidence: 10,
            valid_time: Some(1),
            snapshot_seq: None,
            mode: RetrievalMode::Strict,
        };
        let result = db.retrieve("tenant-a", &request).unwrap();
        assert!(result.facts.iter().any(|fact| fact.claim.id == claim_id));
        assert_eq!(result.trace.vector_index_generation, generation);
    }
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert!(
        reopened
            .index_generations("system", "claim-vector")
            .unwrap()
            .iter()
            .any(|record| {
                record.state == LifecycleState::Active
                    && record.descriptor.generation == Generation(4)
                    && record.artifact.is_some()
            })
    );
    assert_eq!(reopened.metrics().unwrap().claim_vector_index_generation, 4);
}
