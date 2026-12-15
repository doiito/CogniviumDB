use std::os::unix::fs::FileExt;

use super::*;

fn files_below(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        for entry in fs::read_dir(path).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                files.push(path);
            }
        }
    }
    files
}

fn paged_config() -> serde_json::Value {
    serde_json::json!({
        "data_page_bytes": 16 * 1024,
        "directory_leaf_bytes": 16 * 1024,
        "max_document_metadata_bytes": 1024 * 1024,
        "compression": "adaptive_lz4_fast",
        "max_query_io_bytes": 64 * 1024 * 1024,
        "max_query_candidates": 100_000,
        "max_apply_io_bytes": 4 * 1024 * 1024,
        "max_buffered_build_bytes": 64 * 1024 * 1024,
        "max_documents": 100_000,
        "max_positions_per_document": 100_000
    })
}

fn request(query: &str) -> RetrievalRequest {
    RetrievalRequest {
        max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
        query: query.into(),
        query_vector: vec![1.0, 0.0],
        max_hops: 1,
        max_candidates: 10,
        max_evidence: 10,
        valid_time: Some(1),
        snapshot_seq: None,
        mode: RetrievalMode::Strict,
        ..RetrievalRequest::default()
    }
}

fn memory(id: &str, text: &str) -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some(id.into()),
        kind: MemoryKind::Episodic,
        agent_id: "agent-paged".into(),
        content: serde_json::json!({"text": text}),
        text: text.into(),
        source_digest: Some("sha256:paged-fulltext".into()),
        provenance_ids: Vec::new(),
        event_time: Some(100),
        expires_at: None,
        expected_version: None,
    }
}

#[test]
fn paged_fulltext_generation_external_build_overlay_restart_and_backup_restore() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent.path().join("backup");
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let base = db
        .ingest("tenant-a", "paged-fulltext-base", super::tests::input())
        .unwrap();
    let base_claim = base.claim_ids[0].clone();

    db.build_index_generation(
        "system",
        "build-paged-fulltext-2",
        &IndexBuildRequest {
            index_id: "claim-fulltext".into(),
            provider: "builtin.bm25.paged".into(),
            config: paged_config(),
        },
    )
    .unwrap();
    let built = db.metrics().unwrap();
    assert_eq!(built.index_provider_external_profile_admissions_total, 1);
    assert_eq!(built.index_provider_external_profile_rejections_total, 0);
    assert_eq!(built.index_provider_external_build_admissions_total, 1);
    assert_eq!(built.index_external_build.successful_builds, 1);
    assert_eq!(built.index_external_build.final_files_total, 3);
    assert_eq!(built.index_external_build.source_records_total, 1);
    assert_eq!(built.index_external_build.output_records_total, 1);
    assert!(built.index_external_build.scratch_write_calls_total > 0);
    assert_eq!(
        built.index_external_build.scratch_remove_calls_total,
        built.index_external_build.scratch_write_calls_total
    );

    db.activate_index_generation(
        "system",
        "claim-fulltext",
        "activate-paged-fulltext-2",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();
    let base_result = db
        .retrieve("tenant-a", &request("knowledge graph"))
        .unwrap();
    assert!(
        base_result
            .facts
            .iter()
            .any(|fact| fact.claim.id == base_claim)
    );
    assert_eq!(base_result.trace.text_index_generation, 2);
    let verification = db.verify().unwrap();
    let fulltext_scrub = verification
        .index_scrubs
        .iter()
        .find(|scrub| scrub.index_id.as_str() == "claim-fulltext")
        .unwrap();
    assert_eq!(
        fulltext_scrub.integrity.depth,
        cognivium_index_api::IndexIntegrityDepth::FullArtifact
    );
    assert_eq!(fulltext_scrub.integrity.checked_files, 3);
    assert_eq!(fulltext_scrub.integrity.checked_entries, 1);
    assert!(fulltext_scrub.integrity.checked_pages > 0);
    assert!(fulltext_scrub.integrity.checked_bytes > 0);

    let mut added = super::tests::input();
    added.subject = "entity:paged-delta".into();
    added.text = "durable paged retrieval delta".into();
    let delta_claim = db
        .ingest("tenant-a", "paged-fulltext-delta", added)
        .unwrap()
        .claim_ids[0]
        .clone();
    let delta_request = request("paged retrieval");
    let delta_result = db.retrieve("tenant-a", &delta_request).unwrap();
    assert!(
        delta_result
            .facts
            .iter()
            .any(|fact| fact.claim.id == delta_claim)
    );
    assert_eq!(delta_result.trace.text_index_generation, 2);

    let generation = db
        .index_generations("system", "claim-fulltext")
        .unwrap()
        .into_iter()
        .find(|record| record.state == LifecycleState::Active)
        .unwrap();
    assert_eq!(
        generation.descriptor.provider.as_str(),
        "builtin.bm25.paged"
    );
    assert_eq!(
        generation
            .artifact
            .as_ref()
            .unwrap()
            .verification
            .checked_files,
        3
    );
    let metrics = db.metrics().unwrap();
    assert!(metrics.paged_fulltext_query_memory_admissions_total > 0);
    assert_eq!(metrics.paged_fulltext_query_memory.used, 0);
    assert_eq!(metrics.paged_fulltext_query_memory_rejections, 0);
    assert!(metrics.paged_fulltext_io.directory_reads > 0);
    assert!(metrics.paged_fulltext_io.data_reads > 0);
    assert!(metrics.paged_fulltext_io.pages_verified > 0);
    assert_eq!(metrics.paged_fulltext_io.checksum_failures, 0);
    let build = metrics.paged_fulltext_io.external_build;
    assert!(build.total.completions > 0);
    assert_eq!(build.total.failures, 0);
    for stage in [
        build.plan_revalidation,
        build.source_spill,
        build.source_merge,
        build.directory_layout,
        build.directory_merge,
        build.final_emit_verify_retire,
    ] {
        assert!(stage.completions > 0);
        assert_eq!(stage.failures, 0);
        assert!(stage.elapsed_micros_total > 0);
    }

    let manifest = db.backup(&backup).unwrap();
    assert!(
        manifest
            .files
            .keys()
            .any(|path| path.starts_with("index-artifacts/generations/"))
    );
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_eq!(reopened.metrics().unwrap().claim_index_generation, 2);
    assert_eq!(
        reopened
            .verify()
            .unwrap()
            .index_scrubs
            .iter()
            .find(|scrub| scrub.index_id.as_str() == "claim-fulltext")
            .unwrap()
            .integrity
            .depth,
        cognivium_index_api::IndexIntegrityDepth::FullArtifact
    );
    let result = reopened.retrieve("tenant-a", &delta_request).unwrap();
    assert!(result.facts.iter().any(|fact| fact.claim.id == delta_claim));
    assert!(
        reopened
            .retrieve("tenant-a", &request("knowledge graph"))
            .unwrap()
            .facts
            .iter()
            .any(|fact| fact.claim.id == base_claim)
    );
    let reopened_metrics = reopened.metrics().unwrap();
    assert!(reopened_metrics.paged_fulltext_io.data_reads > 0);
    assert_eq!(
        reopened_metrics
            .paged_fulltext_io
            .external_build
            .total
            .attempts,
        0
    );
    drop(reopened);

    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    assert_eq!(restored.metrics().unwrap().claim_index_generation, 2);
    assert!(
        restored
            .retrieve("tenant-a", &delta_request)
            .unwrap()
            .facts
            .iter()
            .any(|fact| fact.claim.id == delta_claim)
    );
}

#[test]
fn paged_fulltext_query_memory_limit_is_rejected_before_directory_creation() {
    let parent = DatabaseConfig::new("unused")
        .resources
        .retained_memory_hard_bytes;
    for limit in [0, parent + 1] {
        let root = std::env::current_dir().unwrap().join(format!(
            ".invalid-paged-fulltext-memory-{limit}-{}",
            uuid::Uuid::now_v7()
        ));
        let mut config = DatabaseConfig::new(&root);
        config.resources.paged_fulltext_query_memory_hard_bytes = limit;
        let error = Database::open(config).unwrap_err();
        assert!(matches!(error, Error::InvalidInput(_)));
        assert!(!root.exists());
    }
}

#[test]
fn database_verify_rejects_active_paged_fulltext_damage() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.ingest(
        "tenant-a",
        "paged-fulltext-scrub-base",
        super::tests::input(),
    )
    .unwrap();
    db.build_index_generation(
        "system",
        "build-paged-fulltext-scrub",
        &IndexBuildRequest {
            index_id: "claim-fulltext".into(),
            provider: "builtin.bm25.paged".into(),
            config: paged_config(),
        },
    )
    .unwrap();
    db.activate_index_generation(
        "system",
        "claim-fulltext",
        "activate-paged-fulltext-scrub",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();
    let generation = db
        .index_generations("system", "claim-fulltext")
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
                .is_some_and(|name| name == "fulltext.data.bin")
        })
        .unwrap();
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(data_path)
        .unwrap();
    let mut byte = [0_u8; 1];
    file.read_exact_at(&mut byte, 96 + 128).unwrap();
    byte[0] ^= 0x20;
    assert_eq!(file.write_at(&byte, 96 + 128).unwrap(), 1);
    drop(file);

    let error = db.verify().unwrap_err();
    assert!(error.to_string().contains("PAGED_FULLTEXT_CORRUPT"));
}

#[test]
fn paged_memory_fulltext_generation_queries_overlay_and_reopens() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.upsert_memory(
        "tenant-a",
        "paged-memory-base",
        &memory("memory-paged-base", "durable database memory"),
    )
    .unwrap();
    db.build_index_generation(
        "system",
        "build-paged-memory-fulltext-2",
        &IndexBuildRequest {
            index_id: "memory-fulltext".into(),
            provider: "builtin.bm25.paged".into(),
            config: paged_config(),
        },
    )
    .unwrap();
    db.activate_index_generation(
        "system",
        "memory-fulltext",
        "activate-paged-memory-fulltext-2",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();
    let base_query = MemorySearchRequest {
        text: Some("durable database".into()),
        trace: true,
        ..MemorySearchRequest::default()
    };
    let base = db.search_memories("tenant-a", &base_query).unwrap();
    assert_eq!(base.records.len(), 1);
    assert_eq!(base.trace.unwrap().fulltext_generation, Some(2));

    db.upsert_memory(
        "tenant-a",
        "paged-memory-overlay",
        &memory("memory-paged-overlay", "external overlay token"),
    )
    .unwrap();
    let overlay_query = MemorySearchRequest {
        text: Some("overlay token".into()),
        trace: true,
        ..MemorySearchRequest::default()
    };
    let overlay = db.search_memories("tenant-a", &overlay_query).unwrap();
    assert_eq!(overlay.records.len(), 1);
    assert_eq!(overlay.records[0].id, "memory-paged-overlay");
    assert_eq!(overlay.trace.unwrap().fulltext_generation, Some(2));
    assert_eq!(db.metrics().unwrap().paged_fulltext_query_memory.used, 0);
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_eq!(
        reopened.metrics().unwrap().memory_fulltext_index_generation,
        2
    );
    assert_eq!(
        reopened
            .search_memories("tenant-a", &base_query)
            .unwrap()
            .records[0]
            .id,
        "memory-paged-base"
    );
    assert_eq!(
        reopened
            .search_memories("tenant-a", &overlay_query)
            .unwrap()
            .records[0]
            .id,
        "memory-paged-overlay"
    );
}

#[test]
fn paged_fulltext_provider_is_rejected_for_non_fulltext_logical_index() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let error = db
        .build_index_generation(
            "system",
            "reject-paged-fulltext-domain",
            &IndexBuildRequest {
                index_id: "claim-vector".into(),
                provider: "builtin.bm25.paged".into(),
                config: paged_config(),
            },
        )
        .unwrap_err();
    assert!(matches!(error, Error::InvalidInput(_)));
    assert!(
        db.index_generations("system", "claim-vector")
            .unwrap()
            .iter()
            .all(|record| record.descriptor.generation != Generation(2))
    );
}

#[test]
fn corrupted_paged_fulltext_artifact_is_quarantined_and_falls_back_exactly() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.ingest("tenant-a", "paged-corrupt-base", super::tests::input())
        .unwrap();
    db.build_index_generation(
        "system",
        "build-paged-corrupt-2",
        &IndexBuildRequest {
            index_id: "claim-fulltext".into(),
            provider: "builtin.bm25.paged".into(),
            config: paged_config(),
        },
    )
    .unwrap();
    db.activate_index_generation(
        "system",
        "claim-fulltext",
        "activate-paged-corrupt-2",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();
    drop(db);

    let mut healthy_replica_config = DatabaseConfig::new(directory.path());
    healthy_replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let healthy_replica = Database::open(healthy_replica_config).unwrap();
    assert_eq!(healthy_replica.verify().unwrap().commit_seq, 3);
    drop(healthy_replica);

    let data = files_below(&directory.path().join("index-artifacts/generations"))
        .into_iter()
        .find(|path| {
            path.file_name()
                .is_some_and(|name| name == "fulltext.data.bin")
        })
        .unwrap();
    fs::write(&data, b"tampered").unwrap();

    let mut replica_config = DatabaseConfig::new(directory.path());
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    assert!(Database::open(replica_config).is_err());
    assert_eq!(fs::read(&data).unwrap(), b"tampered");

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let metrics = reopened.metrics().unwrap();
    assert_eq!(metrics.index_artifact_fallbacks_total, 1);
    assert_eq!(metrics.index_artifact_quarantines_total, 1);
    assert_eq!(metrics.claim_index_generation, 1);
    let result = reopened
        .retrieve("tenant-a", &request("knowledge graph"))
        .unwrap();
    assert_eq!(result.facts.len(), 1);
    assert_eq!(result.trace.text_index_generation, 1);
}
