use super::*;
use crate::model::SemanticDocumentWriteRequest;

const PATH: &str = "/v1/semantic/documents/rotation-document";
pub(super) const READER: &str = "document-reader";

pub(super) fn app(db: &Arc<EncryptedDatabase>) -> Router {
    let keys = ApiKeys::parse("document-reader=tenant-a|allow=semantic.read,foreign-reader=tenant-b|allow=semantic.read,document-writer=tenant-a|allow=semantic.write").unwrap();
    encrypted_database_router(db.clone(), keys, 65536)
}

pub(super) fn seed(f: &Fixture) -> (SemanticDocumentWriteRequest, u64) {
    let Case::Document(input) = Case::setup(f, Kind::Document) else {
        unreachable!()
    };
    let seq =
        f.db.upsert_semantic_document("tenant-a", "first", &input)
            .unwrap()
            .commit_seq;
    (input, seq)
}

#[tokio::test]
async fn point_read_matches_closed_and_current_versions_with_tenant_and_action_checks() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let (mut input, first) = seed(&f);
    let router = app(&f.db);
    let mut original = read(&f.db, &router, PATH, READER).await;
    assert_eq!(original["source_document"], input.document);
    assert_eq!(original["version"], 1);
    assert_eq!(original["system_from"], first);
    assert!(original["system_to"].is_null());
    input.expected_version = Some(1);
    input.document["name"] = "Revised".into();
    let second =
        f.db.upsert_semantic_document("tenant-a", "second", &input)
            .unwrap()
            .commit_seq;
    original["system_to"] = second.into();
    let historical = format!("{PATH}?snapshot_seq={first}");
    let last = format!("{PATH}?snapshot_seq={second}");
    let current = read(&f.db, &router, &last, READER).await;
    assert_eq!(current["source_document"], input.document);
    assert_eq!(current["tenant_id"], "tenant-a");
    assert_eq!(current["system_from"], second);
    assert_eq!(current["version"], 2);
    assert!(current["system_to"].is_null());
    assert_eq!(read(&f.db, &router, &historical, READER).await, original);
    let malformed = format!("{PATH}?snapshot_seq=bad");
    for (uri, token, status) in [
        (malformed.clone(), None, StatusCode::UNAUTHORIZED),
        (
            malformed.clone(),
            Some("document-writer"),
            StatusCode::FORBIDDEN,
        ),
        (malformed, Some(READER), StatusCode::BAD_REQUEST),
        (
            format!("{PATH}?snapshot_seq={}", second + 1),
            Some(READER),
            StatusCode::BAD_REQUEST,
        ),
        (
            format!("{PATH}?snapshot_seq={}", first - 1),
            Some(READER),
            StatusCode::NOT_FOUND,
        ),
        (
            "/v1/semantic/documents/missing".into(),
            Some(READER),
            StatusCode::NOT_FOUND,
        ),
        (PATH.into(), Some("foreign-reader"), StatusCode::NOT_FOUND),
        (
            historical.clone(),
            Some("foreign-reader"),
            StatusCode::NOT_FOUND,
        ),
    ] {
        assert_eq!(get(&router, &uri, token).await.status(), status, "{uri}");
    }
    drop(router);
    let f = matrix::reopen(f);
    f.provider.forbidden.store(true, Ordering::SeqCst);
    let router = app(&f.db);
    assert_eq!(read(&f.db, &router, PATH, READER).await, current);
    assert_eq!(read(&f.db, &router, &historical, READER).await, original);
    assert_head(&f.db, second);
}

#[tokio::test]
async fn point_read_refunds_document_copy_and_wire_pressure_and_can_retry() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let (_, head) = seed(&f);
    let router = app(&f.db);
    let parent = f.db.resources.resource_governor.retained_memory();
    let original = parent.usage();
    let held = parent
        .reserve(original.limit - original.used - 8192 - 128)
        .unwrap();
    let used = parent.usage().used;
    assert_eq!(
        code(
            get(&router, PATH, Some(READER)).await,
            StatusCode::SERVICE_UNAVAILABLE
        )
        .await,
        "SEMANTIC_RESPONSE_MEMORY"
    );
    assert_eq!(parent.usage().used, used);
    assert_eq!(f.db.metrics().unwrap().query_wire_memory.used, 0);
    drop(held);
    let wire = &f.db.resources.query_wire_memory;
    let held = wire
        .reserve_frame(f.db.metrics().unwrap().query_wire_memory.limit)
        .unwrap();
    assert_eq!(
        code(
            get(&router, PATH, Some(READER)).await,
            StatusCode::SERVICE_UNAVAILABLE
        )
        .await,
        "QUERY_WIRE_MEMORY"
    );
    drop(held);
    assert_eq!(parent.usage().used, original.used);
    assert_eq!(
        read(&f.db, &router, PATH, READER).await["system_from"],
        head
    );
    assert_head(&f.db, head);
}

#[tokio::test]
async fn flattening_survives_encrypted_replay_with_graph_scoped_node_definitions() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let (mut input, _) = seed(&f);
    input.expected_version = Some(1);
    input.document = serde_json::json!([
        {"@id":"urn:a","urn:child":{"@id":"urn:b","urn:p":"outside"}},
        {"@id":"urn:b","urn:q":1},
        {"@id":"urn:g","@graph":[{"@id":"urn:b","urn:p":"inside"}]}
    ]);
    f.db.upsert_semantic_document("tenant-a", "flattened", &input)
        .unwrap();
    let expected = serde_json::json!([
        {"@id":"urn:a","urn:child":[{"@id":"urn:b"}]},
        {"@id":"urn:b","urn:p":[{"@value":"outside"}],"urn:q":[{"@value":1}]},
        {"@id":"urn:g","@graph":[{"@id":"urn:b","urn:p":[{"@value":"inside"}]}]}
    ]);
    let first = read(&f.db, &app(&f.db), PATH, READER).await;
    assert_eq!(first["processed"]["flattened"], expected);
    assert_eq!(
        first["processed"]["profile"],
        cognivium_semantic::DATATYPE_PROFILE
    );
    let f = matrix::reopen(f);
    let router = app(&f.db);
    assert_eq!(read(&f.db, &router, PATH, READER).await, first);
    assert_eq!(
        get(&router, PATH, Some("foreign-reader")).await.status(),
        StatusCode::NOT_FOUND
    );
}
