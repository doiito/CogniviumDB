use super::*;

#[test]
fn related_paths_share_endpoints_but_charge_all_postings() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let mut ids = Vec::new();
    // A reaches D via both B and C. E shares both identities with A.
    for (i, (subject, object)) in [("a", "b"), ("a", "c"), ("b", "d"), ("c", "d"), ("b", "a")]
        .into_iter()
        .enumerate()
    {
        let mut input = relationship_observation(i);
        input.subject = format!("node:{subject}");
        input.object = TypedValue::Resource(format!("node:{object}"));
        let result = db.ingest("tenant-a", &format!("path-{i}"), input).unwrap();
        ids.push(result.claim_ids[0].clone());
    }
    let mut extra = relationship_observation(5);
    extra.subject = "node:a".into();
    db.ingest("tenant-b", "foreign", extra.clone()).unwrap();
    extra.valid_from = 10;
    db.ingest("tenant-a", "future", extra).unwrap();

    let pattern = format!(
        "EXPLAIN ANALYZE MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.id = '{}'",
        ids[0]
    );
    let mut request = query_request(&format!("{pattern} RETURN COUNT(*) LIMIT 1"), 1);
    request.max_expanded_edges = 22;
    request.max_path_frontier = 4;
    let result = db.query("tenant-a", &request).unwrap();
    assert_eq!(result.rows, vec![serde_json::json!({"count": 4})]);
    assert_eq!(result.plan.expanded_edges, Some(22));
    assert_eq!(result.plan.path_frontier_rows, Some(4));

    request.cypher = format!("{pattern} AND n.id = '{}' RETURN COUNT(*) LIMIT 1", ids[3]);
    let filtered = db.query("tenant-a", &request).unwrap();
    assert_eq!(filtered.rows, vec![serde_json::json!({"count": 1})]);
    assert_eq!(filtered.plan.expanded_edges, Some(22));
    request.cypher = format!("{pattern} RETURN n.id ORDER BY n.id SKIP 1 LIMIT 2");
    let page = db.query("tenant-a", &request).unwrap();
    ids[1..].sort();
    assert_eq!(
        page.rows,
        vec![
            serde_json::json!({"n.id": ids[2]}),
            serde_json::json!({"n.id": ids[3]}),
        ]
    );

    for (edges, frontier) in [(21, 4), (22, 3)] {
        request.max_expanded_edges = edges;
        request.max_path_frontier = frontier;
        assert!(matches!(
            db.query("tenant-a", &request),
            Err(Error::InvalidInput(message)) if message == "query execution budget exceeded"
        ));
    }
}
