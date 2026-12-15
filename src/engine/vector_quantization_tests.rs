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
            max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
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
            ..RetrievalRequest::default()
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

#[test]
fn product_quantized_hot_ann_generations_activate_restart_and_restore() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent.path().join("product-quantized-backup");
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let mut value = super::tests::input();
    value.embedding = (0..64)
        .map(|dimension| ((dimension as f32 + 5.0) * 0.047).sin())
        .collect();
    let claim_id = db
        .ingest("tenant-a", "product-quantized-hot-base", value)
        .unwrap()
        .claim_ids[0]
        .clone();
    let request = RetrievalRequest {
        max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
        query: "知识".into(),
        query_vector: (0..64)
            .map(|dimension| ((dimension as f32 + 5.0) * 0.047).sin())
            .collect(),
        max_hops: 1,
        max_candidates: 10,
        max_evidence: 10,
        valid_time: Some(1),
        snapshot_seq: None,
        mode: RetrievalMode::Strict,
        ..RetrievalRequest::default()
    };

    for (offset, algorithm) in [
        (0_u64, "builtin.vector.graph-pq8-d12"),
        (1, "builtin.vector.graph-opq8-d12-b48"),
        (2, "builtin.vector.graph-binary"),
    ] {
        let generation = 2 + offset;
        db.build_index_generation(
            "system",
            &format!("build-product-quantized-hot-{generation}"),
            &IndexBuildRequest {
                index_id: "claim-vector".into(),
                provider: "builtin.ann".into(),
                config: serde_json::json!({
                    "algorithm_id": algorithm,
                    "dimension": 64,
                    "metric": "l2_squared",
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
            &format!("activate-product-quantized-hot-{generation}"),
            &IndexActivationRequest {
                generation,
                expected_active_generation: (generation > 2).then_some(generation - 1),
            },
        )
        .unwrap();
        let result = db.retrieve("tenant-a", &request).unwrap();
        assert!(result.facts.iter().any(|fact| fact.claim.id == claim_id));
        assert_eq!(result.trace.vector_index_generation, generation);
    }
    db.backup(&backup).unwrap();
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let result = reopened.retrieve("tenant-a", &request).unwrap();
    assert!(result.facts.iter().any(|fact| fact.claim.id == claim_id));
    assert_eq!(result.trace.vector_index_generation, 4);
    drop(reopened);

    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    let result = restored.retrieve("tenant-a", &request).unwrap();
    assert!(result.facts.iter().any(|fact| fact.claim.id == claim_id));
    assert_eq!(result.trace.vector_index_generation, 4);
}
