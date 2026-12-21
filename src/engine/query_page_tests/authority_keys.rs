use super::*;
use serde_json::json;

#[test]
fn claim_key_query_and_ordered_pages_spend_only_distinct_keys() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let mut ids = Vec::new();
    for i in 0..12 {
        ids.push(
            db.ingest("tenant-a", &format!("k-{i}"), relationship_observation(i))
                .unwrap()
                .claim_ids[0]
                .clone(),
        );
    }
    db.checkpoint().unwrap();
    let mut req = query_request("EXPLAIN ANALYZE MATCH (c:Claim) WHERE c.id = $id RETURN COUNT(*)");
    req.parameters.insert("id".into(), json!(ids[11]));
    req.max_scan_rows = 1;
    {
        let out = db.query("tenant-a", &req).unwrap();
        assert_eq!(out.rows, [json!({"count":1})]);
        assert_eq!(out.plan.scanned_rows, Some(1));
        assert_eq!(out.plan.candidate_rows, Some(1));
        assert!(out.plan.storage_typed_scan.is_none());
    }
    assert_eq!(
        db.query("tenant-b", &req).unwrap().rows,
        [json!({"count":0})]
    );
    req.valid_time = Some(-1);
    assert_eq!(
        db.query("tenant-a", &req).unwrap().rows,
        [json!({"count":0})]
    );
    req.valid_time = Some(1);
    req.cypher =
        "MATCH (c:Claim) WHERE c.id = $id AND c.predicate = 'other' RETURN COUNT(*)".into();
    assert_eq!(
        db.query("tenant-a", &req).unwrap().rows,
        [json!({"count":0})]
    );
    req.cypher = "MATCH (c:Claim) WHERE c.id IN $ids RETURN c.id LIMIT 5".into();
    req.parameters = BTreeMap::from([("ids".into(), json!([ids[11], "missing", ids[3], ids[11]]))]);
    req.max_scan_rows = 2;
    assert!(db.query("tenant-a", &req).is_err());
    req.max_scan_rows = 3;
    let mut keys = [&ids[3], &ids[11]];
    keys.sort();
    let expected = keys.map(|id| json!({"id":id}));
    assert_eq!(db.query("tenant-a", &req).unwrap().rows, expected);
    let (rows, receipts) = collect_streaming_pages(&db, "tenant-a", req.clone(), 1);
    assert_eq!(rows, expected);
    let receipt = receipts.last().unwrap();
    assert_eq!(receipt.authority_point_reads, 3);
    assert_eq!(receipt.ordered_identity_candidates, 0);
    req.parameters.insert("ids".into(), json!([]));
    let empty = db.query("tenant-a", &req).unwrap();
    assert!(empty.rows.is_empty());
    assert_eq!(empty.plan.scanned_rows, Some(0));
}

#[test]
fn history_key_query_resolves_closure_before_residuals_and_aggregation() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    for i in 1..=4 {
        db.upsert_resource("tenant-a", &format!("key-{i}"), &resource_request(i))
            .unwrap();
    }
    db.checkpoint().unwrap();
    db.delete_resource(
        "tenant-a",
        "query-page-002",
        "delete-key",
        &DeleteRequest {
            expected_version: 1,
            reason: "key history".into(),
        },
    )
    .unwrap();
    let mut req = query_request(
        "MATCH (r:Resource) AS OF SYSTEM TIME 4 WHERE r.id = 'query-page-002' RETURN r.id, r.system_to LIMIT 2",
    );
    req.max_scan_rows = 1;
    let baseline = db.metrics().unwrap().query_result_memory.used;
    {
        let old = db.query("tenant-a", &req).unwrap();
        assert_eq!(old.rows, [json!({"id":"query-page-002","system_to":5})]);
        assert_eq!(old.plan.scanned_rows, Some(1));
    }
    req.cypher = "MATCH (r:Resource) WHERE r.id = 'query-page-002' RETURN COUNT(*)".into();
    assert_eq!(
        db.query("tenant-a", &req).unwrap().rows,
        [json!({"count":0})]
    );
    assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
}
