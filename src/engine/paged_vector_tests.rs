use super::*;
use std::fs::OpenOptions;
use std::os::unix::fs::FileExt;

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
    assert_eq!(build_metrics.index_external_build.final_files_total, 6);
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
        6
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
        max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
        query: "knowledge graph".into(),
        query_vector: vec![1.0, 0.0],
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
        FormatVersion { major: 1, minor: 3 }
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
    let verification = db.verify().unwrap();
    assert!(verification.valid);
    assert_eq!(verification.index_scrubs.len(), 6);
    assert!(
        verification
            .index_scrubs
            .windows(2)
            .all(|pair| pair[0].index_id <= pair[1].index_id)
    );
    let vector_scrub = verification
        .index_scrubs
        .iter()
        .find(|scrub| scrub.index_id.as_str() == "claim-vector")
        .unwrap();
    assert_eq!(
        vector_scrub.integrity.depth,
        cognivium_index_api::IndexIntegrityDepth::FullArtifact
    );
    assert_eq!(vector_scrub.integrity.checked_files, 6);
    assert_eq!(vector_scrub.integrity.checked_entries, 1);
    assert!(vector_scrub.integrity.checked_pages > 0);
    assert!(verification.index_checked_bytes > 0);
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
    assert!(metrics.paged_vector_io.quantized_queries > 0);
    assert!(metrics.paged_vector_io.quantized_code_records > 0);
    assert!(metrics.paged_vector_io.quantized_code_pages > 0);
    assert!(metrics.paged_vector_io.quantized_code_bytes > 0);
    drop(db);

    let mut replica_config = DatabaseConfig::new(directory.path());
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let replica = Database::open(replica_config).unwrap();
    assert_eq!(replica.verify().unwrap().commit_seq, metrics.commit_seq);
    assert_eq!(replica.metrics().unwrap().claim_vector_index_generation, 2);
    drop(replica);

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
            .quantized_queries
            > 0
    );
}

#[test]
fn format_1_3_generation_backup_restores_reopens_and_fails_closed_on_damage() {
    let database_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent.path().join("format-1-3-backup");
    let db = Database::open(DatabaseConfig::new(database_parent.path())).unwrap();
    let mut observation = super::tests::input();
    observation.embedding = vec![0.0; 64];
    observation.embedding[0] = 1.0;
    let claim_id = db
        .ingest("tenant-a", "format-1-3-base", observation)
        .unwrap()
        .claim_ids[0]
        .clone();
    let provider_config = serde_json::json!({
        "dimension": 64,
        "data_page_bytes": 16 * 1024,
        "directory_leaf_bytes": 16 * 1024,
        "compression": "adaptive_lz4_fast",
        "candidate_quantization": {
            "exact_scan_threshold": 1,
            "maximum_model_file_bytes": 1024 * 1024,
            "maximum_model_resident_bytes": 4 * 1024 * 1024
        },
        "partitioning": {
            "partition_count": 8,
            "max_training_vectors": 1_000,
            "training_iterations": 4,
            "nprobe": 8,
            "max_partitions_per_tenant": 8,
            "point_route_node_bytes": 64 * 1024,
            "partition_directory_node_bytes": 64 * 1024,
            "maximum_model_file_bytes": 1024 * 1024,
            "maximum_model_resident_bytes": 4 * 1024 * 1024
        }
    });
    db.build_index_generation(
        "system",
        "build-format-1-3-backup",
        &IndexBuildRequest {
            index_id: "claim-vector".into(),
            provider: "builtin.vector.paged-exact".into(),
            config: provider_config,
        },
    )
    .unwrap();
    db.activate_index_generation(
        "system",
        "claim-vector",
        "activate-format-1-3-backup",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();

    let active = db
        .index_generations("system", "claim-vector")
        .unwrap()
        .into_iter()
        .find(|record| record.state == LifecycleState::Active)
        .unwrap();
    assert_eq!(
        active.descriptor.format,
        FormatVersion { major: 1, minor: 3 }
    );
    let binding = active.artifact.as_ref().unwrap();
    let key = ArtifactKey {
        index_id: active.descriptor.id.clone(),
        generation: active.descriptor.generation,
    };
    let export = db
        .artifact_store
        .export_view(&key, &binding.manifest_digest)
        .unwrap();
    assert_eq!(export.manifest.body.files.len(), 6);
    assert_eq!(export.files.len(), 7);
    let request = RetrievalRequest {
        max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
        query: "knowledge graph".into(),
        query_vector: {
            let mut vector = vec![0.0; 64];
            vector[0] = 1.0;
            vector
        },
        max_hops: 1,
        max_candidates: 10,
        max_evidence: 10,
        valid_time: Some(1),
        snapshot_seq: None,
        mode: RetrievalMode::Strict,
        ..RetrievalRequest::default()
    };
    assert!(
        db.retrieve("tenant-a", &request)
            .unwrap()
            .facts
            .iter()
            .any(|fact| fact.claim.id == claim_id)
    );
    let verification = db.verify().unwrap();
    let vector_scrub = verification
        .index_scrubs
        .iter()
        .find(|scrub| scrub.index_id.as_str() == "claim-vector")
        .unwrap();
    assert_eq!(vector_scrub.integrity.checked_files, 6);
    assert_eq!(vector_scrub.integrity.checked_entries, 1);

    let backup_manifest = db.backup(&backup).unwrap();
    for relative in export.files.keys() {
        assert!(
            backup_manifest
                .files
                .contains_key(&format!("index-artifacts/{relative}")),
            "backup omitted {relative}"
        );
    }
    drop(db);

    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    let restored_active = restored
        .index_generations("system", "claim-vector")
        .unwrap()
        .into_iter()
        .find(|record| record.state == LifecycleState::Active)
        .unwrap();
    assert_eq!(
        restored_active.descriptor.format,
        FormatVersion { major: 1, minor: 3 }
    );
    assert_eq!(restored_active.descriptor.generation, Generation(2));
    assert!(
        restored
            .retrieve("tenant-a", &request)
            .unwrap()
            .facts
            .iter()
            .any(|fact| fact.claim.id == claim_id)
    );
    let restored_verification = restored.verify().unwrap();
    let restored_vector_scrub = restored_verification
        .index_scrubs
        .iter()
        .find(|scrub| scrub.index_id.as_str() == "claim-vector")
        .unwrap();
    assert_eq!(restored_vector_scrub.integrity.checked_files, 6);
    assert_eq!(restored_vector_scrub.integrity.checked_entries, 1);
    drop(restored);

    let damaged_relative = backup_manifest
        .files
        .keys()
        .find(|path| path.ends_with("vector.quantization-model.bin"))
        .unwrap();
    let damaged_path = backup.join(damaged_relative);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&damaged_path)
        .unwrap();
    let offset = file.metadata().unwrap().len() - 1;
    let mut byte = [0_u8; 1];
    file.read_exact_at(&mut byte, offset).unwrap();
    byte[0] ^= 0x80;
    assert_eq!(file.write_at(&byte, offset).unwrap(), 1);
    file.sync_data().unwrap();
    drop(file);
    let damaged = fs::read(&damaged_path).unwrap();
    let mut replica_config = DatabaseConfig::new(&backup);
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    assert!(Database::open(replica_config).is_err());
    assert_eq!(fs::read(damaged_path).unwrap(), damaged);
}

#[test]
fn format_1_3_hyperbolic_generation_activates_and_restarts_through_engine_registry() {
    for (case, metric, curvature, point) in [
        ("poincare", "poincare", 4.0, vec![0.1, 0.0]),
        ("lorentz", "lorentz", 4.0, vec![0.5, 0.0]),
    ] {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let mut observation = super::tests::input();
        observation.embedding = point.clone();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        let claim_id = db
            .ingest("tenant-a", &format!("format-1-3-{case}"), observation)
            .unwrap()
            .claim_ids[0]
            .clone();
        db.build_index_generation(
            "system",
            &format!("build-format-1-3-{case}"),
            &IndexBuildRequest {
                index_id: "claim-vector".into(),
                provider: "builtin.vector.paged-exact".into(),
                config: serde_json::json!({
                    "dimension": 2,
                    "metric": metric,
                    "curvature": curvature,
                    "data_page_bytes": 16 * 1024,
                    "directory_leaf_bytes": 16 * 1024,
                    "compression": "adaptive_lz4_fast",
                    "candidate_quantization": {
                        "provider_id": "builtin.vector.segmented-exact-fp32",
                        "build_seed": 17,
                        "rerank_factor": 8,
                        "exact_scan_threshold": 1,
                        "maximum_model_file_bytes": 1024 * 1024,
                        "maximum_model_resident_bytes": 1024 * 1024
                    },
                    "partitioning": {
                        "provider_id": "builtin.vector.partition.single",
                        "build_seed": 17,
                        "partition_count": 1,
                        "max_training_vectors": 16,
                        "training_iterations": 1,
                        "nprobe": 1,
                        "max_partitions_per_tenant": 1,
                        "maximum_partition_skew_permille": 1_000,
                        "point_route_node_bytes": 64 * 1024,
                        "partition_directory_node_bytes": 64 * 1024,
                        "maximum_model_file_bytes": 1024 * 1024,
                        "maximum_model_resident_bytes": 1024 * 1024
                    }
                }),
            },
        )
        .unwrap();
        db.activate_index_generation(
            "system",
            "claim-vector",
            &format!("activate-format-1-3-{case}"),
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )
        .unwrap();
        let request = RetrievalRequest {
            max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
            query: "knowledge graph".into(),
            query_vector: point,
            max_hops: 1,
            max_candidates: 10,
            max_evidence: 10,
            valid_time: Some(1),
            snapshot_seq: None,
            mode: RetrievalMode::Strict,
            ..RetrievalRequest::default()
        };
        assert!(
            db.retrieve("tenant-a", &request)
                .unwrap()
                .facts
                .iter()
                .any(|fact| fact.claim.id == claim_id)
        );
        assert!(db.metrics().unwrap().paged_vector_io.quantized_queries > 0);
        let vector_scrub = db
            .verify()
            .unwrap()
            .index_scrubs
            .into_iter()
            .find(|scrub| scrub.index_id.as_str() == "claim-vector")
            .unwrap();
        assert_eq!(vector_scrub.integrity.checked_files, 6);
        drop(db);

        let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        assert!(
            reopened
                .retrieve("tenant-a", &request)
                .unwrap()
                .facts
                .iter()
                .any(|fact| fact.claim.id == claim_id)
        );
        let active = reopened
            .index_generations("system", "claim-vector")
            .unwrap()
            .into_iter()
            .find(|record| record.state == LifecycleState::Active)
            .unwrap();
        assert_eq!(
            active.descriptor.format,
            FormatVersion { major: 1, minor: 3 }
        );
    }
}

#[test]
fn format_1_3_extensible_quantizers_build_query_scrub_and_restart() {
    for (case, quantizer) in [
        ("pq8", "builtin.vector.segmented-pq8-d12"),
        ("opq8", "builtin.vector.segmented-opq8-d12-b48"),
        ("binary", "builtin.vector.segmented-binary"),
    ] {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        let mut first = super::tests::input();
        first.embedding = vec![0.0; 64];
        first.embedding[0] = 1.0;
        let first_claim = db
            .ingest("tenant-a", &format!("format-1-3-{case}-first"), first)
            .unwrap()
            .claim_ids[0]
            .clone();
        let mut second = super::tests::input();
        second.embedding = vec![0.0; 64];
        second.embedding[1] = 1.0;
        db.ingest("tenant-a", &format!("format-1-3-{case}-second"), second)
            .unwrap();
        db.build_index_generation(
            "system",
            &format!("build-format-1-3-{case}"),
            &IndexBuildRequest {
                index_id: "claim-vector".into(),
                provider: "builtin.vector.paged-exact".into(),
                config: serde_json::json!({
                    "dimension": 64,
                    "data_page_bytes": 16 * 1024,
                    "directory_leaf_bytes": 16 * 1024,
                    "compression": "raw",
                    "candidate_quantization": {
                        "provider_id": quantizer,
                        "build_seed": 17,
                        "rerank_factor": 8,
                        "exact_scan_threshold": 1,
                        "maximum_model_file_bytes": 4 * 1024 * 1024,
                        "maximum_model_resident_bytes": 8 * 1024 * 1024
                    },
                    "partitioning": {
                        "provider_id": "builtin.vector.partition.single",
                        "build_seed": 17,
                        "partition_count": 1,
                        "max_training_vectors": 2,
                        "training_iterations": 1,
                        "nprobe": 1,
                        "max_partitions_per_tenant": 1,
                        "maximum_partition_skew_permille": 1_000,
                        "point_route_node_bytes": 64 * 1024,
                        "partition_directory_node_bytes": 64 * 1024,
                        "maximum_model_file_bytes": 1024 * 1024,
                        "maximum_model_resident_bytes": 1024 * 1024
                    }
                }),
            },
        )
        .unwrap();
        db.activate_index_generation(
            "system",
            "claim-vector",
            &format!("activate-format-1-3-{case}"),
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )
        .unwrap();
        let request = RetrievalRequest {
            max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
            query: "knowledge graph".into(),
            query_vector: {
                let mut vector = vec![0.0; 64];
                vector[0] = 1.0;
                vector
            },
            max_hops: 1,
            max_candidates: 10,
            max_evidence: 10,
            valid_time: Some(1),
            snapshot_seq: None,
            mode: RetrievalMode::Strict,
            ..RetrievalRequest::default()
        };
        assert!(
            db.retrieve("tenant-a", &request)
                .unwrap()
                .facts
                .iter()
                .any(|fact| fact.claim.id == first_claim)
        );
        assert!(db.metrics().unwrap().paged_vector_io.quantized_queries > 0);
        let vector_scrub = db
            .verify()
            .unwrap()
            .index_scrubs
            .into_iter()
            .find(|scrub| scrub.index_id.as_str() == "claim-vector")
            .unwrap();
        assert_eq!(vector_scrub.integrity.checked_files, 6);
        drop(db);

        let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        assert!(
            reopened
                .retrieve("tenant-a", &request)
                .unwrap()
                .facts
                .iter()
                .any(|fact| fact.claim.id == first_claim)
        );
        assert!(reopened.verify().unwrap().valid);
    }
}

#[test]
fn database_verify_rejects_active_paged_vector_damage_after_activation() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.ingest("tenant-a", "paged-vector-scrub-base", super::tests::input())
        .unwrap();
    db.build_index_generation(
        "system",
        "build-paged-vector-scrub",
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
    .unwrap();
    db.activate_index_generation(
        "system",
        "claim-vector",
        "activate-paged-vector-scrub",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();
    let generation = db
        .index_generations("system", "claim-vector")
        .unwrap()
        .into_iter()
        .find(|generation| generation.state == LifecycleState::Active)
        .unwrap();
    let binding = generation.artifact.unwrap();
    let key = ArtifactKey {
        index_id: generation.descriptor.id,
        generation: generation.descriptor.generation,
    };
    let view = db
        .artifact_store
        .export_view(&key, &binding.manifest_digest)
        .unwrap();
    let data_path = view
        .files
        .values()
        .map(|(path, _)| path)
        .find(|path| {
            path.file_name()
                .is_some_and(|name| name == "vector.partition-fp32.bin")
        })
        .unwrap();
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(data_path)
        .unwrap();
    let mut byte = [0_u8; 1];
    let offset = file.metadata().unwrap().len() - 1;
    file.read_exact_at(&mut byte, offset).unwrap();
    byte[0] ^= 0x20;
    assert_eq!(file.write_at(&byte, offset).unwrap(), 1);
    file.sync_data().unwrap();
    drop(file);

    let error = db.verify().unwrap_err();
    assert!(error.to_string().contains("ARTIFACT_SCRUB_CORRUPT"));
    drop(db);
    let damaged = fs::read(data_path).unwrap();
    let mut replica_config = DatabaseConfig::new(directory.path());
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    assert!(Database::open(replica_config).is_err());
    assert_eq!(fs::read(data_path).unwrap(), damaged);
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
        (
            "scrub-io-budget",
            (|config: &mut DatabaseConfig| {
                config.index_scrub_io_budget_bytes = 0;
            }) as fn(&mut DatabaseConfig),
        ),
        (
            "scrub-timeout",
            (|config: &mut DatabaseConfig| {
                config.index_scrub_timeout_millis = 0;
            }) as fn(&mut DatabaseConfig),
        ),
        (
            "scrub-timeout-overflow",
            (|config: &mut DatabaseConfig| {
                config.index_scrub_timeout_millis = u64::MAX;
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
