use super::*;

fn graph_input(subject: &str, destination: &str, text: &str) -> ObservationInput {
    ObservationInput {
        subject: subject.into(),
        predicate: "related".into(),
        object: TypedValue::Resource(destination.into()),
        valid_from: 0,
        valid_to: None,
        confidence: 0.99,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: "urn:graph:test".into(),
            content_hash: "sha256:graph-test".into(),
            locator: "row:1".into(),
            trust: 0.99,
        },
        text: text.into(),
        embedding: Vec::new(),
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

fn request(snapshot_seq: Option<u64>) -> RetrievalRequest {
    RetrievalRequest {
        max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
        query: "unique-seed-token".into(),
        query_vector: Vec::new(),
        max_hops: 2,
        max_candidates: 10,
        max_evidence: 10,
        valid_time: Some(1),
        snapshot_seq,
        mode: RetrievalMode::Strict,
        ..RetrievalRequest::default()
    }
}

fn fact_ids(bundle: &EvidenceBundle) -> BTreeSet<String> {
    bundle
        .facts
        .iter()
        .map(|fact| fact.claim.id.clone())
        .collect()
}

#[test]
fn graph_provider_matches_authority_activates_catches_up_and_recovers() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent.path().join("graph-backup");
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let seed = db
        .ingest(
            "tenant-a",
            "graph-seed",
            graph_input("entity:a", "entity:b", "unique-seed-token"),
        )
        .unwrap()
        .claim_ids[0]
        .clone();
    let same_source = db
        .ingest(
            "tenant-a",
            "graph-same-source",
            graph_input("entity:a", "entity:c", "unrelated second"),
        )
        .unwrap()
        .claim_ids[0]
        .clone();
    let same_destination = db
        .ingest(
            "tenant-a",
            "graph-same-destination",
            graph_input("entity:d", "entity:b", "unrelated third"),
        )
        .unwrap()
        .claim_ids[0]
        .clone();
    db.ingest(
        "tenant-b",
        "graph-foreign",
        graph_input("entity:a", "entity:b", "foreign unique-seed-token"),
    )
    .unwrap();

    let indexed = db.retrieve("tenant-a", &request(None)).unwrap();
    assert_eq!(
        fact_ids(&indexed),
        BTreeSet::from([seed.clone(), same_source.clone(), same_destination.clone()])
    );
    assert_eq!(
        indexed.trace.graph_access_operator.as_deref(),
        Some("CsrCscGraphExpand")
    );
    assert!(
        indexed
            .trace
            .graph_adjacency_visits
            .is_some_and(|value| value > 0)
    );
    assert!(
        indexed
            .facts
            .iter()
            .filter(|fact| fact.claim.id != seed)
            .all(|fact| {
                fact.channels
                    .iter()
                    .any(|channel| channel == "graph_proximity")
            })
    );

    let authority = db.retrieve("tenant-a", &request(Some(3))).unwrap();
    assert_eq!(fact_ids(&authority), fact_ids(&indexed));
    assert_eq!(
        authority.trace.graph_access_operator.as_deref(),
        Some("AuthorityGraphExpand")
    );
    assert!(
        authority
            .facts
            .iter()
            .filter(|fact| fact.claim.id != seed)
            .all(|fact| {
                fact.channels
                    .iter()
                    .any(|channel| channel == "graph_proximity")
            })
    );

    db.build_index_generation(
        "system",
        "build-claim-graph-2",
        &IndexBuildRequest {
            index_id: "claim-graph".into(),
            provider: "builtin.graph.csr-csc".into(),
            config: serde_json::json!({}),
        },
    )
    .unwrap();
    db.activate_index_generation(
        "system",
        "claim-graph",
        "activate-claim-graph-2",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();
    let delta = db
        .ingest(
            "tenant-a",
            "graph-delta",
            graph_input("entity:c", "entity:e", "delta graph edge"),
        )
        .unwrap()
        .claim_ids[0]
        .clone();
    let caught_up = db.retrieve("tenant-a", &request(None)).unwrap();
    assert!(fact_ids(&caught_up).contains(&delta));
    assert_eq!(caught_up.trace.graph_index_generation, 2);
    assert!(
        db.index_generations("system", "claim-graph")
            .unwrap()
            .iter()
            .any(|record| record.state == LifecycleState::Active && record.artifact.is_some())
    );
    let active_graph = db
        .index_generations("system", "claim-graph")
        .unwrap()
        .into_iter()
        .find(|record| record.state == LifecycleState::Active)
        .unwrap();
    let graph_binding = active_graph.artifact.unwrap();
    let graph_key = ArtifactKey {
        index_id: active_graph.descriptor.id,
        generation: active_graph.descriptor.generation,
    };
    let graph_file = db
        .artifact_store
        .export_view(&graph_key, &graph_binding.manifest_digest)
        .unwrap()
        .files
        .values()
        .next()
        .unwrap()
        .0
        .clone();
    db.backup(&backup).unwrap();
    drop(db);

    let mut replica_config = DatabaseConfig::new(directory.path());
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let replica = Database::open(replica_config).unwrap();
    assert_eq!(replica.metrics().unwrap().claim_graph_index_generation, 2);
    assert_eq!(
        fact_ids(&replica.retrieve("tenant-a", &request(None)).unwrap()),
        fact_ids(&caught_up)
    );
    drop(replica);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let recovered = reopened.retrieve("tenant-a", &request(None)).unwrap();
    assert_eq!(fact_ids(&recovered), fact_ids(&caught_up));
    assert_eq!(recovered.trace.graph_index_generation, 2);
    assert_eq!(
        recovered.trace.graph_access_operator.as_deref(),
        Some("CsrCscGraphExpand")
    );
    let metrics = reopened.metrics().unwrap();
    assert_eq!(metrics.claim_graph_index_generation, 2);
    assert_eq!(metrics.claim_graph_index_delta_seq, metrics.commit_seq);
    drop(reopened);

    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    let recovered_backup = restored.retrieve("tenant-a", &request(None)).unwrap();
    assert_eq!(fact_ids(&recovered_backup), fact_ids(&caught_up));
    assert_eq!(recovered_backup.trace.graph_index_generation, 2);
    assert_eq!(restored.metrics().unwrap().index_artifact_opens_total, 1);
    drop(restored);

    std::fs::write(&graph_file, b"tampered").unwrap();
    let mut damaged_replica_config = DatabaseConfig::new(directory.path());
    damaged_replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    assert!(Database::open(damaged_replica_config).is_err());
    assert_eq!(std::fs::read(graph_file).unwrap(), b"tampered");
}
