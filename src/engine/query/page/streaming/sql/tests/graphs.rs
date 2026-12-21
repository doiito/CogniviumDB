use super::*;
use crate::model::{ContextRegistrationRequest, SemanticDocumentWriteRequest};
use serde_json::json;

fn seed_graph(db: &Database) -> u64 {
    let registered = db
        .register_context(
            "tenant-a",
            "edge-context",
            &ContextRegistrationRequest {
                context_id: "edge-context".into(),
                document: json!({"@context":{"label":{"@id":"urn:label","@language":"en"}}}),
                actor: "schema-admin".into(),
                deadline_ms: 10000,
            },
        )
        .unwrap();
    let write = |id: &str, key: &str, doc: serde_json::Value, version| {
        db.upsert_semantic_document(
            "tenant-a",
            key,
            &SemanticDocumentWriteRequest {
                id: Some(id.into()),
                context_hash: registered.resource_id.clone(),
                document: doc,
                ontology_id: None,
                projection_set_id: None,
                expected_version: version,
                deadline_ms: 10000,
            },
        )
        .unwrap()
        .commit_seq
    };
    write(
        "left-doc",
        "left",
        json!({"@id":"urn:g","label":"default","@graph":[
            {"@id":"urn:x","urn:link":[{"@id":"urn:y"},{"@id":"urn:y"}],"label":"urn:y"},
            {"@id":"urn:q","label":"shared"}
        ]}),
        None,
    );
    let right = |text: &str| {
        json!({"@id":"urn:g","@graph":[
            {"@id":"urn:y","label":text},{"@id":"urn:q","label":"shared"}
        ]})
    };
    let old = write("right-doc", "right", right("before"), None);
    write("right-doc", "right-update", right("after"), Some(1));
    old
}

#[tokio::test]
async fn graph_scope_rejects_invisible_documents_before_membership_pruning() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    let old = seed_graph(&db);
    let used = db.metrics().unwrap().query_result_memory.used;
    let scope = SqlGraphScope {
        documents: vec!["left-doc".into(), "right-doc".into()],
        graph: Some("urn:g".into()),
        subject: Some("urn:q".into()),
        predicate: Some("urn:label".into()),
    };
    for snapshot in [Some(old), None] {
        for (filter, rows, docs) in [
            ("document_id IN ('right-doc','outside')", 1, 1),
            ("document_id='left-doc' OR document_id='outside'", 1, 1),
            ("document_id IN ('other','outside')", 0, 0),
            ("graph='urn:other'", 0, 0),
            ("graph IN ('urn:other','urn:g')", 2, 2),
            ("subject='urn:x'", 0, 0),
            ("predicate IN ('urn:link','urn:other')", 0, 0),
            ("document_id='left-doc' OR graph='urn:g'", 2, 2),
            ("graph IS NOT NULL", 2, 2),
        ] {
            let mut q = request(&format!("SELECT count(*) FROM graph_edges WHERE {filter}"));
            q.graph = Some(scope.clone());
            q.snapshot_seq = snapshot;
            let out = db.query_sql("tenant-a", &q).await.unwrap();
            assert_eq!(number(&out), rows, "{filter}");
            assert_eq!(out.scan_metrics.graph_documents, docs, "{filter}");
            assert_eq!(out.scanned_rows, docs, "{filter}");
            drop(out);
            q.max_scan_rows = 1;
            assert_eq!(
                db.query_sql("tenant-a", &q).await.is_err(),
                docs > 1,
                "{filter}"
            );
            assert!(db.query_sql("tenant-b", &q).await.is_err());
            q.graph.as_mut().unwrap().documents.push("missing".into());
            assert!(db.query_sql("tenant-a", &q).await.is_err());
        }
    }
    let mut q = request("SELECT count(*) FROM graph_edges WHERE graph='urn:g'");
    q.graph = Some(SqlGraphScope {
        documents: scope.documents,
        ..Default::default()
    });
    let out = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!((number(&out), out.scan_metrics.graph_documents), (0, 0));
    drop(out);
    q.sql = "SELECT count(*) FROM graph_edges WHERE graph IS NULL".into();
    assert_eq!(number(&db.query_sql("tenant-a", &q).await.unwrap()), 1);
    assert_eq!(db.metrics().unwrap().query_result_memory.used, used);
}

#[tokio::test]
async fn sql_graph_edges_keep_snapshot_scope_multiplicity_and_iri_joins() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path());
    let old = seed_graph(&db);
    db.checkpoint().unwrap();
    drop(db);
    let db = database(dir.path());
    let used = db.metrics().unwrap().query_result_memory.used;
    let mut q = request(
        "SELECT a.document_id,b.document_id,b.object_term,b.document_version FROM graph_edges a JOIN graph_edges b ON a.object_iri=b.subject WHERE a.predicate='urn:link' AND b.predicate='urn:label'",
    );
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    let scope = SqlGraphScope {
        documents: vec!["left-doc".into(), "right-doc".into()],
        graph: Some("urn:g".into()),
        ..Default::default()
    };
    q.graph = Some(scope.clone());
    for (seq, expected, version) in [(Some(old), r#""before"@en"#, 1), (None, r#""after"@en"#, 2)] {
        q.snapshot_seq = seq;
        let out = db.query_sql("tenant-a", &q).await.unwrap();
        let batch = &out.batches()[0];
        assert_eq!(batch.num_rows(), 1);
        for (i, word) in ["left-doc", "right-doc", expected].into_iter().enumerate() {
            assert_eq!(
                batch
                    .column(i)
                    .as_any()
                    .downcast_ref::<arrow_array::StringArray>()
                    .unwrap()
                    .value(0),
                word
            );
        }
        assert_eq!(
            batch
                .column(3)
                .as_any()
                .downcast_ref::<arrow_array::UInt64Array>()
                .unwrap()
                .value(0),
            version
        );
        assert_eq!(out.scan_metrics.graph_edges, 5);
    }
    q.sql = "SELECT count(*) FROM graph_edges WHERE subject='urn:q'".into();
    q.max_scan_rows = 2;
    let out = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!((number(&out), out.scanned_rows), (2, 2));
    drop(out);
    q.max_scan_rows = 1;
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    q.sql =
        "SELECT count(*) FROM graph_edges WHERE document_id='left-doc' AND subject='urn:q'".into();
    let one = db.query_sql("tenant-a", &q).await.unwrap();
    assert_eq!((number(&one), one.scan_metrics.graph_documents), (1, 1));
    drop(one);
    q.sql = "SELECT count(*) FROM graph_edges".into();
    q.graph.as_mut().unwrap().graph = None;
    assert_eq!(number(&db.query_sql("tenant-a", &q).await.unwrap()), 1);
    assert!(db.query_sql("tenant-b", &q).await.is_err());
    for id in ["missing", "left-doc", ""] {
        q.graph = Some(SqlGraphScope {
            documents: vec!["left-doc".into(), id.into()],
            ..scope.clone()
        });
        assert!(db.query_sql("tenant-a", &q).await.is_err());
    }
    q.graph = Some(SqlGraphScope {
        subject: Some("_:blank".into()),
        ..scope.clone()
    });
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    q.graph = Some(SqlGraphScope {
        documents: vec![],
        ..scope
    });
    assert!(db.query_sql("tenant-a", &q).await.is_err());
    assert_eq!(db.metrics().unwrap().query_result_memory.used, used);
}
