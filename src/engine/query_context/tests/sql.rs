use super::*;
use crate::SqlRequest;
use crate::engine::AuthorizedPointWire;

fn request(sql: &str) -> SqlRequest {
    SqlRequest {
        sql: sql.to_owned(),
        valid_time: Some(1),
        deadline_ms: 30_000,
        ..Default::default()
    }
}

#[tokio::test]
async fn sql_checks_predicate_only_fields_and_revocation_before_publication() {
    let (fixture, _) = super::object_authorization::all_kinds_fixture_with_unlabeled_claim();
    let mut contexts = Vec::new();
    for _ in 0..5 {
        contexts.push(context(&fixture, grant(), options()).unwrap());
    }
    let db = Arc::new(fixture.db);
    let deadline = Deadline::after(Duration::from_secs(30));
    let before = db.metrics().unwrap().query_wire_memory.used;
    let mut graph = request("SELECT * FROM graph_edges");
    graph.graph = Some(crate::SqlGraphScope {
        documents: vec!["private".into()],
        ..Default::default()
    });
    assert!(matches!(
        db.governed_sql_wire(contexts.pop().unwrap(), graph, deadline)
            .await,
        Err(crate::Error::Forbidden)
    ));
    let intervals = db
        .governed_sql_wire(
            contexts.pop().unwrap(),
            request("SELECT * FROM cdb_visible_counts('claims', 0, 10, 1)"),
            deadline,
        )
        .await;
    assert!(intervals.is_err());
    let restricted = db
        .governed_sql_wire(
            contexts.pop().unwrap(),
            request("SELECT count(*) FROM claims c JOIN resources r ON c.subject=r.id"),
            deadline,
        )
        .await;
    assert!(restricted.is_err());
    let filtered = db
        .governed_sql_wire(
            contexts.pop().unwrap(),
            request("SELECT count(*) FROM claims WHERE confidence > 0"),
            deadline,
        )
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(filtered.encoded()).unwrap();
    assert_eq!(json["rows"], serde_json::json!([[0]]));
    drop(filtered);
    let wire = db
        .governed_sql_wire(
            contexts.pop().unwrap(),
            request("SELECT count(*) FROM claims"),
            deadline,
        )
        .await
        .unwrap();
    wire.verify(&db).unwrap();
    let json: serde_json::Value = serde_json::from_slice(wire.encoded()).unwrap();
    assert_eq!(json["rows"], serde_json::json!([[1]]));
    assert!(json.get("scanned_rows").is_none());
    fixture.issuer.invalidate();
    assert!(matches!(wire.verify(&db), Err(Error::Forbidden)));
    drop(wire);
    assert_eq!(db.metrics().unwrap().query_wire_memory.used, before);
}
