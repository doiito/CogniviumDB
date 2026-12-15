use super::*;

fn result(fixture: &Fixture) -> AuthorizedQueryResponse {
    let mut query_context = context(fixture, grant(), options()).unwrap();
    fixture
        .db
        .query_with_security_context(
            &mut query_context,
            &QueryRequest {
                cypher: "MATCH (r:Resource) RETURN r.id LIMIT 1".into(),
                parameters: BTreeMap::new(),
                valid_time: None,
                max_rows: 1,
                max_scan_rows: 100,
                max_join_build_rows: 100,
                max_path_frontier: 100,
                max_expanded_edges: 100,
                max_sort_rows: 100,
                deadline_ms: 1_000,
                consistency: "strict".into(),
            },
        )
        .unwrap()
}

#[test]
fn governed_query_wire_retains_result_witness_and_refunds_wire_memory() {
    let fixture = fixture();
    let before = fixture.db.metrics().unwrap().query_wire_memory.used;
    let wire = fixture
        .db
        .encode_authorized_query(result(&fixture))
        .unwrap();
    wire.verify(&fixture.db).unwrap();
    let body: serde_json::Value = serde_json::from_slice(wire.encoded()).unwrap();
    assert_eq!(body["rows"][0]["id"], "labeled");
    assert!(fixture.db.metrics().unwrap().query_wire_memory.used > before);
    assert!(fixture.issuer.invalidate());
    assert!(matches!(wire.verify(&fixture.db), Err(Error::Forbidden)));
    drop(wire);
    assert_eq!(fixture.db.metrics().unwrap().query_wire_memory.used, before);
}

#[test]
fn governed_query_wire_rechecks_identity_after_encoding_and_rejects_foreign_database() {
    let fixture = fixture();
    let before = fixture.db.metrics().unwrap().query_wire_memory.used;
    let backup = fixture._root.path().join("query-wire-foreign");
    fixture.db.backup(&backup).unwrap();
    let foreign = Database::open(test_config::bounded_database_fixture(&backup)).unwrap();
    assert!(foreign.encode_authorized_query(result(&fixture)).is_err());
    let issuer = fixture.issuer.clone();
    Database::set_governed_query_encode_hook(Box::new(move |_| {
        assert!(issuer.invalidate());
    }));
    assert!(matches!(
        fixture.db.encode_authorized_query(result(&fixture)),
        Err(Error::Forbidden)
    ));
    assert_eq!(fixture.db.metrics().unwrap().query_wire_memory.used, before);
}
