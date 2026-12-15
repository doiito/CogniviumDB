use super::*;

#[test]
fn ordinary_evidence_query_filters_and_projects_durable_payload_after_mirror_poison() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let (seq, claim, evidence) = durable_fixture(&db);
    db.state
        .write()
        .unwrap()
        .knowledge
        .evidence
        .get_mut(&evidence.id)
        .unwrap()
        .trust = 0.01;
    let head = db.state.read().unwrap().commit_seq;
    let wal = claim_lifecycle_tests::wal_bytes(root.path());
    let request = QueryRequest {
        cypher: "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) WHERE e.trust > $minimum_trust RETURN c.id, e.id, e.artifact_uri, e.locator LIMIT 10".into(),
        parameters: BTreeMap::from([("minimum_trust".into(), serde_json::json!(0.5))]), valid_time: Some(1), max_rows: 10,
        max_scan_rows: 1000, max_join_build_rows: 100, max_path_frontier: 100,
        max_expanded_edges: 1000, max_sort_rows: 100, deadline_ms: 1000,
        consistency: "strict".into(),
    };
    let actual = db.query("tenant-a", &request).unwrap();
    eprintln!(
        "evidence_query_case=ordinary head={head} snapshot={} rows={}",
        actual.snapshot_seq,
        actual.rows.len()
    );
    assert_eq!(db.state.read().unwrap().commit_seq, head);
    assert_eq!(claim_lifecycle_tests::wal_bytes(root.path()), wal);
    assert_eq!(actual.snapshot_seq, seq);
    assert_eq!(
        actual.rows,
        vec![serde_json::json!({
            "c.id":claim, "e.id":evidence.id,
            "e.artifact_uri":evidence.artifact_uri, "e.locator":evidence.locator,
        })],
        "ordinary Evidence QL must filter/project the durable payload"
    );
}

fn plain_request(cypher: impl Into<String>) -> QueryRequest {
    QueryRequest {
        cypher: cypher.into(),
        parameters: BTreeMap::new(),
        valid_time: Some(1),
        max_rows: 10,
        max_scan_rows: 1000,
        max_join_build_rows: 100,
        max_path_frontier: 100,
        max_expanded_edges: 1000,
        max_sort_rows: 100,
        deadline_ms: 1000,
        consistency: "strict".into(),
    }
}

#[test]
fn ordinary_evidence_query_uses_durable_unicode_in_range_and_whole_entity_projection() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let (_, _, evidence) = durable_fixture(&db);
    {
        let mut state = db.state.write().unwrap();
        let mirror = state.knowledge.evidence.get_mut(&evidence.id).unwrap();
        mirror.trust = 0.01;
    }
    let mut request = plain_request(
        "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) WHERE e.content_hash IN $hashes AND e.locator >= $minimum RETURN e LIMIT 10",
    );
    request
        .parameters
        .insert("hashes".into(), serde_json::json!([evidence.content_hash]));
    request
        .parameters
        .insert("minimum".into(), serde_json::json!(evidence.locator));
    let before = db.metrics().unwrap().query_result_memory.used;
    let actual = db.query("tenant-a", &request).unwrap();
    assert_eq!(actual.rows, vec![serde_json::json!({"e":evidence})]);
    assert_eq!(actual.plan.scanned_rows, Some(2));
    assert_eq!(actual.plan.join_build_rows, Some(1));
    assert_eq!(actual.plan.join_probe_rows, Some(1));
    assert!(db.metrics().unwrap().query_result_memory.used > before);
    drop(actual);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, before);
}

#[test]
fn ordinary_evidence_query_parent_pressure_refuses_before_payload_and_retry_releases() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    durable_fixture(&db);
    let request =
        plain_request("MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN e.id LIMIT 10");
    let before = authority::evidence_payload_read_attempts();
    let pool = db
        .query_result_memory
        .bounded_child(db.config.resources.query_result_memory_hard_bytes)
        .unwrap();
    let competition = pool.reserve(pool.available_bytes()).unwrap();
    let head = db.state.read().unwrap().commit_seq;
    let wal = claim_lifecycle_tests::wal_bytes(root.path());
    assert!(
        matches!(db.query("tenant-a", &request), Err(Error::Backpressure { ref code, .. }) if code=="QUERY_RESULT_MEMORY")
    );
    assert_eq!(authority::evidence_payload_read_attempts(), before);
    assert_eq!(db.state.read().unwrap().commit_seq, head);
    assert_eq!(claim_lifecycle_tests::wal_bytes(root.path()), wal);
    drop(competition);
    let actual = db.query("tenant-a", &request).unwrap();
    assert_eq!(actual.rows.len(), 1);
    drop(actual);
    assert_eq!(pool.usage().used, 0);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn ordinary_evidence_query_releases_state_before_io_and_keeps_captured_claim_boundary() {
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(root.path())).unwrap());
    let (seq, claim, evidence) = durable_fixture(&db);
    let writer = db.clone();
    let claim_id = claim.clone();
    let actual = authority::with_evidence_read_hook(Box::new(move || {
        assert!(writer.state.try_write().is_ok(), "State lock must be released before provider I/O");
        writer.transition_claim("tenant-a", &claim_id, "later-rejection", &ClaimTransitionRequest {
            expected_system_from: seq, new_status: ClaimStatus::Rejected,
            superseded_by: None, actor: "reviewer".into(), reason: "concurrent transition".into(),
        }).unwrap();
    }), || db.query("tenant-a", &plain_request("MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN c.id, c.system_to, e.id LIMIT 10"))).unwrap();
    assert!(db.state.read().unwrap().commit_seq > seq);
    assert_eq!(actual.snapshot_seq, seq);
    assert_eq!(
        actual.rows,
        vec![serde_json::json!({"c.id":claim,"c.system_to":null,"e.id":evidence.id})]
    );
    assert_eq!(
        db.query(
            "tenant-a",
            &plain_request("MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN COUNT(*) LIMIT 1")
        )
        .unwrap()
        .rows,
        vec![serde_json::json!({"count":0})]
    );
}

#[test]
fn ordinary_historical_evidence_query_survives_reopen_and_excludes_other_tenants() {
    let root = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(root.path());
    let db = Database::open(config.clone()).unwrap();
    let (seq, _, evidence) = durable_fixture(&db);
    db.ingest("tenant-b", "foreign", tests::input()).unwrap();
    let mut later = tests::input();
    later.subject = "entity:later".into();
    db.ingest("tenant-a", "later", later).unwrap();
    drop(db);
    let db = Database::open(config).unwrap();
    let request = plain_request(format!(
        "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) AS OF SYSTEM TIME {seq} RETURN e.id LIMIT 10"
    ));
    assert_eq!(
        db.query("tenant-a", &request).unwrap().rows,
        vec![serde_json::json!({"e.id":evidence.id})]
    );
    assert!(db.query("tenant-b", &request).unwrap().rows.is_empty());
}
