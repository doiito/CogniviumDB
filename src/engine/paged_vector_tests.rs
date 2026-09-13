use super::*;

#[test]
fn paged_vector_capacity_rejection_is_observable_and_never_creates_a_generation() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.index_artifact_emergency_reserve_bytes = u64::MAX;
    let db = Database::open(config).unwrap();
    db.ingest(
        "tenant-a",
        "paged-vector-capacity-base",
        super::tests::input(),
    )
    .unwrap();

    let error = db
        .build_index_generation(
            "system",
            "build-paged-vector-capacity",
            &IndexBuildRequest {
                index_id: "claim-vector".into(),
                provider: "builtin.vector.paged-exact".into(),
                config: serde_json::json!({
                    "dimension": 2,
                    "data_page_bytes": 16 * 1024,
                    "directory_leaf_bytes": 16 * 1024,
                    "compression": "raw"
                }),
            },
        )
        .unwrap_err();
    assert!(error.to_string().contains("DEVICE_CAPACITY"));
    assert!(
        db.index_generations("system", "claim-vector")
            .unwrap()
            .iter()
            .all(|record| record.descriptor.generation != Generation(2))
    );
    let metrics = db.metrics().unwrap();
    assert_eq!(metrics.index_external_build.successful_builds, 0);
    assert_eq!(metrics.index_external_build.rejected_builds, 1);
    assert_eq!(metrics.resource_governor.device_io.capacity.rejections, 1);
    assert_eq!(
        metrics.resource_governor.device_io.capacity.reserved_bytes,
        0
    );
}

#[test]
fn paged_vector_generation_activates_queries_and_reopens_from_range_artifact() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let base = db
        .ingest("tenant-a", "paged-vector-base", super::tests::input())
        .unwrap();
    let claim_id = base.claim_ids[0].clone();

    db.build_index_generation(
        "system",
        "build-paged-vector-2",
        &IndexBuildRequest {
            index_id: "claim-vector".into(),
            provider: "builtin.vector.paged-exact".into(),
            config: serde_json::json!({
                "dimension": 2,
                "data_page_bytes": 16 * 1024,
                "directory_leaf_bytes": 16 * 1024,
                "compression": "adaptive_lz4_fast"
            }),
        },
    )
    .unwrap();
    let build_metrics = db.metrics().unwrap();
    assert_eq!(
        build_metrics.index_provider_external_build_admissions_total,
        1
    );
    assert_eq!(
        build_metrics.index_provider_external_build_rejections_total,
        0
    );
    assert_eq!(build_metrics.wal.capacity.admissions_total, 2);
    assert_eq!(
        build_metrics
            .resource_governor
            .device_io
            .capacity
            .admissions,
        build_metrics.wal.capacity.admissions_total
            + build_metrics.index_provider_external_build_admissions_total
    );
    assert_eq!(
        build_metrics
            .resource_governor
            .device_io
            .capacity
            .observations,
        build_metrics
            .resource_governor
            .device_io
            .capacity
            .admissions
    );
    assert_eq!(
        build_metrics
            .resource_governor
            .device_io
            .capacity
            .reserved_bytes,
        0
    );
    assert!(
        build_metrics
            .resource_governor
            .device_io
            .capacity
            .peak_reserved_bytes
            > 0
    );
    assert_eq!(build_metrics.index_external_build.successful_builds, 1);
    assert_eq!(build_metrics.index_external_build.rejected_builds, 0);
    assert_eq!(build_metrics.index_external_build.source_records_total, 1);
    assert_eq!(build_metrics.index_external_build.output_records_total, 1);
    assert_eq!(build_metrics.index_external_build.final_files_total, 4);
    assert!(build_metrics.index_external_build.final_bytes_total > 0);
    assert!(build_metrics.index_external_build.scratch_peak_bytes_max > 0);
    assert!(build_metrics.index_external_build.scratch_write_calls_total > 0);
    assert!(
        build_metrics
            .index_external_build
            .scratch_written_bytes_total
            > 0
    );
    assert!(build_metrics.index_external_build.scratch_open_calls_total > 0);
    assert!(build_metrics.index_external_build.scratch_read_calls_total > 0);
    assert!(build_metrics.index_external_build.scratch_read_bytes_total > 0);
    assert_eq!(
        build_metrics
            .index_external_build
            .scratch_remove_calls_total,
        build_metrics.index_external_build.scratch_write_calls_total
    );
    assert_eq!(
        build_metrics.index_external_build.final_write_calls_total,
        4
    );
    db.activate_index_generation(
        "system",
        "claim-vector",
        "activate-paged-vector-2",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();

    let request = RetrievalRequest {
        query: "knowledge graph".into(),
        query_vector: vec![1.0, 0.0],
        max_hops: 1,
        max_candidates: 10,
        max_evidence: 10,
        valid_time: Some(1),
        snapshot_seq: None,
    };
    let result = db.retrieve("tenant-a", &request).unwrap();
    assert!(result.facts.iter().any(|fact| fact.claim.id == claim_id));
    assert_eq!(result.trace.vector_index_generation, 2);
    let generation = db
        .index_generations("system", "claim-vector")
        .unwrap()
        .into_iter()
        .find(|record| record.state == LifecycleState::Active)
        .unwrap();
    assert_eq!(
        generation.descriptor.provider.as_str(),
        "builtin.vector.paged-exact"
    );
    assert_eq!(
        generation.descriptor.format,
        FormatVersion { major: 1, minor: 1 }
    );
    assert!(
        generation
            .descriptor
            .capabilities
            .queries
            .contains(&QueryCapability::VectorRerank)
    );
    assert!(generation.artifact.is_some());
    assert_eq!(
        db.claim_vector_index
            .read()
            .unwrap()
            .statistics()
            .unwrap()
            .entries,
        1
    );
    let added = db
        .ingest("tenant-a", "paged-vector-added", super::tests::input())
        .unwrap();
    assert_eq!(
        db.claim_vector_index
            .read()
            .unwrap()
            .statistics()
            .unwrap()
            .entries,
        2
    );
    db.transition_claim(
        "tenant-a",
        &added.claim_ids[0],
        "paged-vector-expire-added",
        &ClaimTransitionRequest {
            expected_system_from: added.commit_seq,
            new_status: ClaimStatus::Expired,
            superseded_by: None,
            actor: "test".into(),
            reason: "cardinality precondition".into(),
        },
    )
    .unwrap();
    assert_eq!(
        db.claim_vector_index
            .read()
            .unwrap()
            .statistics()
            .unwrap()
            .entries,
        1
    );
    let metrics = db.metrics().unwrap();
    assert!(metrics.paged_vector_query_memory_admissions_total > 0);
    assert_eq!(metrics.paged_vector_query_memory.used, 0);
    assert_eq!(metrics.paged_vector_query_memory_rejections, 0);
    assert!(metrics.paged_vector_io.directory_read_calls > 0);
    assert!(metrics.paged_vector_io.data_source_read_calls > 0);
    assert!(metrics.paged_vector_io.pages_read > 0);
    assert!(metrics.paged_vector_io.tenant_records_scanned > 0);
    assert_eq!(metrics.paged_vector_io.checksum_failures, 0);
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let metrics = reopened.metrics().unwrap();
    assert_eq!(metrics.index_artifact_opens_total, 1);
    assert_eq!(metrics.index_artifact_fallbacks_total, 0);
    assert_eq!(metrics.claim_vector_index_generation, 2);
    assert!(
        reopened
            .retrieve("tenant-a", &request)
            .unwrap()
            .facts
            .iter()
            .any(|fact| fact.claim.id == claim_id)
    );
    assert!(
        reopened
            .metrics()
            .unwrap()
            .paged_vector_io
            .data_source_read_calls
            > 0
    );
}

#[test]
fn paged_vector_query_memory_limit_is_validated_before_directory_creation() {
    for (name, mutate) in [
        (
            "query-memory",
            (|config: &mut DatabaseConfig| {
                config.resources.paged_vector_query_memory_hard_bytes = 0;
            }) as fn(&mut DatabaseConfig),
        ),
        (
            "artifact-limits",
            (|config: &mut DatabaseConfig| {
                config.index_artifact_max_file_bytes = 2;
                config.index_artifact_max_generation_bytes = 1;
            }) as fn(&mut DatabaseConfig),
        ),
    ] {
        let root = std::env::current_dir()
            .unwrap()
            .join(format!(".invalid-{name}-{}", uuid::Uuid::now_v7()));
        let mut config = DatabaseConfig::new(&root);
        mutate(&mut config);
        let error = Database::open(config).unwrap_err();
        assert!(matches!(error, Error::InvalidInput(_)));
        assert!(!root.exists());
    }
}
