use super::document_reads::{READER, app, seed};
use super::*;

const PATH: &str = "/v1/semantic/documents/rotation-document/export";

#[tokio::test]
async fn export_matches_plaintext_for_both_formats_and_the_pinned_historical_context() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    use crate::model::{SemanticExportFormat, SemanticExportRequest};
    let f = fixture();
    let (mut input, first) = seed(&f);
    let directory = tempfile::tempdir().unwrap();
    let plain = crate::engine::Database::open(DatabaseConfig::new(directory.path())).unwrap();
    plain
        .ingest("tenant-seed", "seed", crate::engine::tests::input())
        .unwrap();
    plain
        .register_context("tenant-a", "context", &context())
        .unwrap();
    assert_eq!(
        plain
            .upsert_semantic_document("tenant-a", "first", &input)
            .unwrap()
            .commit_seq,
        first
    );
    let mut replacement = context();
    replacement.context_id = "urn:changed:context".into();
    replacement.document = serde_json::json!({"@context":{"display":"urn:name"}});
    let updated =
        f.db.register_context("tenant-a", "updated-context", &replacement)
            .unwrap();
    plain
        .register_context("tenant-a", "updated-context", &replacement)
        .unwrap();
    input.context_hash = updated.resource_id;
    input.expected_version = Some(1);
    input.document = serde_json::json!({"@id":"urn:rotation:person","display":"Revised"});
    let head =
        f.db.upsert_semantic_document("tenant-a", "second", &input)
            .unwrap()
            .commit_seq;
    assert_eq!(
        plain
            .upsert_semantic_document("tenant-a", "second", &input)
            .unwrap()
            .commit_seq,
        head
    );
    let router = app(&f.db);
    for (format, name) in [
        (SemanticExportFormat::NQuads, "n_quads"),
        (SemanticExportFormat::CompactedJsonLd, "compacted_json_ld"),
    ] {
        for snapshot in [first, head] {
            let req = SemanticExportRequest {
                format,
                snapshot_seq: Some(snapshot),
                ..Default::default()
            };
            let expected = plain
                .export_semantic_document("tenant-a", "rotation-document", &req)
                .unwrap();
            let url = format!(
                "{PATH}?format={name}&snapshot_seq={snapshot}&maximum_bytes={}",
                expected.content_bytes
            );
            let res = get(&router, &url, Some(READER)).await;
            assert_eq!(res.status(), StatusCode::OK, "{url}");
            let h = res.headers();
            for (key, value) in [
                ("x-cognivium-export-profile", expected.profile),
                ("x-cognivium-context-hash", expected.context_hash),
                (
                    "x-cognivium-context-generation",
                    expected.context_generation.to_string(),
                ),
                (
                    "x-cognivium-document-version",
                    expected.semantic_document_version.to_string(),
                ),
                ("x-cognivium-snapshot-seq", snapshot.to_string()),
                ("x-cognivium-content-digest", expected.content_digest),
                ("x-cognivium-dataset-digest", expected.dataset_digest),
                ("content-type", expected.media_type),
                ("content-length", expected.content_bytes.to_string()),
                ("cache-control", "private, no-store".into()),
            ] {
                assert_eq!(h[key].to_str().unwrap(), value);
            }
            let bytes = to_bytes(res.into_body(), 65536).await.unwrap();
            let clone = bytes.clone();
            drop(bytes);
            assert!(f.db.metrics().unwrap().query_wire_memory.used > 0);
            assert_eq!(clone.as_ref(), expected.content.as_bytes());
            drop(clone);
            assert_eq!(f.db.metrics().unwrap().query_wire_memory.used, 0);
            let short = format!(
                "{PATH}?format={name}&snapshot_seq={snapshot}&maximum_bytes={}",
                expected.content_bytes - 1
            );
            assert_eq!(
                code(
                    get(&router, &short, Some(READER)).await,
                    StatusCode::SERVICE_UNAVAILABLE
                )
                .await,
                "SEMANTIC_EXPORT_LIMIT"
            );
        }
    }
    assert_head(&f.db, head);
}

#[tokio::test]
async fn export_rejects_an_anonymous_inner_graph_and_keeps_its_source_readable() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let (mut input, first) = seed(&f);
    input.expected_version = Some(1);
    input.document = serde_json::json!({"@id":"urn:outer", "@graph":[{
        "@graph":[{"@id":"urn:person","name":"nested"}]
    }]});
    f.db.upsert_semantic_document("tenant-a", "anonymous-inner", &input)
        .unwrap();
    let router = app(&f.db);
    let path = format!("{PATH}?format=n_quads");
    assert_eq!(
        code(
            get(&router, &path, Some(READER)).await,
            StatusCode::CONFLICT
        )
        .await,
        "NQUADS_UNSUPPORTED"
    );
    assert_eq!(
        get(&router, PATH, Some(READER)).await.status(),
        StatusCode::OK
    );
    assert_eq!(
        get(
            &router,
            &format!("{path}&snapshot_seq={first}"),
            Some(READER)
        )
        .await
        .status(),
        StatusCode::OK
    );
    assert_eq!(
        get(&router, &path, Some("foreign-reader")).await.status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn export_uses_registered_container_profile_for_encrypted_document() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let (mut input, _) = seed(&f);
    let mut registration = context();
    registration.context_id = "language-map".into();
    registration.document =
        serde_json::json!({"@context": {"labels":{"@id":"urn:label","@container":"@language"}}});
    input.context_hash =
        f.db.register_context("tenant-a", "language-map", &registration)
            .unwrap()
            .resource_id;
    input.expected_version = Some(1);
    input.document = serde_json::json!({"@id":"urn:person","labels":{"FR":"salut","@none":"x"}});
    f.db.upsert_semantic_document("tenant-a", "tagged", &input)
        .unwrap();
    f.db.register_context("tenant-a", "language-map-again", &registration)
        .unwrap();
    let router = app(&f.db);
    let compact = get(&router, PATH, Some(READER)).await;
    assert_eq!(compact.status(), StatusCode::OK);
    assert_eq!(
        compact.headers()["x-cognivium-export-profile"],
        cognivium_semantic::CONTAINER_EXPORT_PROFILE
    );
    let dataset = compact.headers()["x-cognivium-dataset-digest"].clone();
    let bytes = to_bytes(compact.into_body(), 1024).await.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        body["labels"],
        serde_json::json!({"@none":"x","fr":"salut"})
    );
    let response = get(&router, &format!("{PATH}?format=n_quads"), Some(READER)).await;
    assert_eq!(
        response.headers()["x-cognivium-export-profile"],
        cognivium_semantic::SEMANTIC_EXPORT_PROFILE
    );
    assert_eq!(response.headers()["x-cognivium-dataset-digest"], dataset);
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), 1024).await.unwrap();
    assert_eq!(
        bytes.as_ref(),
        b"<urn:person> <urn:label> \"salut\"@fr .\n<urn:person> <urn:label> \"x\" .\n"
    );
}

#[tokio::test]
async fn export_validates_access_limits_and_refunds_native_and_wire_pressure() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let (_, head) = seed(&f);
    let router = app(&f.db);
    for (query, token, status) in [
        ("bad=1", None, StatusCode::UNAUTHORIZED),
        ("bad=1", Some("document-writer"), StatusCode::FORBIDDEN),
        ("format=unrecognized", Some(READER), StatusCode::BAD_REQUEST),
        ("snapshot_seq=0", Some(READER), StatusCode::NOT_FOUND),
        ("snapshot_seq=100", Some(READER), StatusCode::BAD_REQUEST),
        ("maximum_bytes=0", Some(READER), StatusCode::BAD_REQUEST),
        (
            "maximum_bytes=67108865",
            Some(READER),
            StatusCode::BAD_REQUEST,
        ),
        ("deadline_ms=30001", Some(READER), StatusCode::BAD_REQUEST),
        ("deadline_ms=0", Some(READER), StatusCode::BAD_REQUEST),
        (
            "format=n_quads",
            Some("foreign-reader"),
            StatusCode::NOT_FOUND,
        ),
    ] {
        assert_eq!(
            get(&router, &format!("{PATH}?{query}"), token)
                .await
                .status(),
            status
        );
    }
    let parent = f.db.resources.resource_governor.retained_memory();
    let initial = parent.usage();
    let held = parent
        .reserve(initial.limit - initial.used - 16384)
        .unwrap();
    let used = parent.usage().used;
    assert_eq!(
        code(
            get(&router, PATH, Some(READER)).await,
            StatusCode::SERVICE_UNAVAILABLE
        )
        .await,
        "SEMANTIC_EXPORT_MEMORY"
    );
    assert_eq!(parent.usage().used, used);
    drop(held);
    let held =
        f.db.resources
            .query_wire_memory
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
    assert_eq!(parent.usage().used, initial.used);
    let response = get(&router, PATH, Some(READER)).await;
    assert_eq!(response.status(), StatusCode::OK);
    drop(response);
    assert_eq!(parent.usage().used, initial.used);
    assert_head(&f.db, head);
}

#[tokio::test]
async fn export_expires_while_waiting_for_the_transaction_and_retries() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let (_, head) = seed(&f);
    let router = app(&f.db);
    let db = f.db.clone();
    let (ready, entered) = mpsc::channel();
    let (resume, held) = mpsc::channel();
    let holder = std::thread::spawn(move || {
        db.runtime
            .hold_transaction_lock_with_hook_for_test(|| {
                ready.send(()).unwrap();
                let _ = held.recv();
            })
            .unwrap();
    });
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    let result = get(&router, &format!("{PATH}?deadline_ms=30"), Some(READER)).await;
    resume.send(()).unwrap();
    holder.join().unwrap();
    assert_eq!(
        code(result, StatusCode::REQUEST_TIMEOUT).await,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(
        get(&router, PATH, Some(READER)).await.status(),
        StatusCode::OK
    );
    assert_head(&f.db, head);
}

#[tokio::test]
async fn direction_survives_encrypted_reopen_and_rdf_export() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let (mut input, _) = seed(&f);
    let mut registration = context();
    registration.context_id = "directional".into();
    registration.document = serde_json::json!({"@context":{"@direction":"rtl","p":"urn:p"}});
    input.context_hash =
        f.db.register_context("tenant-a", "direction-ctx", &registration)
            .unwrap()
            .resource_id;
    input.expected_version = Some(1);
    input.document = serde_json::json!({"@id":"urn:x","p":"abc"});
    f.db.upsert_semantic_document("tenant-a", "direction-write", &input)
        .unwrap();
    let f = matrix::reopen(f);
    let router = app(&f.db);
    let response = get(&router, &format!("{PATH}?format=n_quads"), Some(READER)).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["x-cognivium-export-profile"],
        cognivium_semantic::DIRECTION_EXPORT_PROFILE
    );
    assert_eq!(
        to_bytes(response.into_body(), 1024).await.unwrap().as_ref(),
        b"<urn:x> <urn:p> \"abc\"^^<https://www.w3.org/ns/i18n#_rtl> .\n"
    );
}

#[tokio::test]
async fn language_reset_survives_encrypted_reopen_and_compact_export() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let (mut input, _) = seed(&f);
    let mut registration = context();
    registration.context_id = "neutral".into();
    registration.document = serde_json::json!({"@context":{"@language":"en","@direction":"rtl","p":{"@id":"urn:p","@language":null}}});
    input.context_hash =
        f.db.register_context("tenant-a", "neutral-ctx", &registration)
            .unwrap()
            .resource_id;
    input.expected_version = Some(1);
    input.document = serde_json::json!({"@id":"urn:x","p":"abc"});
    f.db.upsert_semantic_document("tenant-a", "neutral-write", &input)
        .unwrap();
    let f = matrix::reopen(f);
    let router = app(&f.db);
    let compact = get(&router, PATH, Some(READER)).await;
    assert_eq!(compact.status(), StatusCode::OK);
    assert_eq!(
        compact.headers()["x-cognivium-export-profile"],
        cognivium_semantic::LANGUAGE_EXPORT_PROFILE
    );
    let wire: serde_json::Value =
        serde_json::from_slice(&to_bytes(compact.into_body(), 4096).await.unwrap()).unwrap();
    assert_eq!(wire["p"], "abc");
    assert_eq!(wire["@context"], registration.document["@context"]);
    let rdf = get(&router, &format!("{PATH}?format=n_quads"), Some(READER)).await;
    assert_eq!(rdf.status(), StatusCode::OK);
    assert_eq!(
        to_bytes(rdf.into_body(), 1024).await.unwrap().as_ref(),
        b"<urn:x> <urn:p> \"abc\"^^<https://www.w3.org/ns/i18n#_rtl> .\n"
    );
}

#[tokio::test]
async fn typed_literal_forms_match_across_encrypted_reopen_and_snapshots() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let (mut input, _) = seed(&f);
    let mut registration = context();
    registration.context_id = "typed".into();
    registration.document = serde_json::json!({"@context":{"p":{"@id":"urn:p","@type":"ns:T"},"ns":"https://types.example/"}});
    input.context_hash =
        f.db.register_context("tenant-a", "typed-context", &registration)
            .unwrap()
            .resource_id;
    input.expected_version = Some(1);
    input.document =
        serde_json::json!({"@id":"urn:x","p":{"@value":"x","@type":"https://types.example/T"}});
    let old =
        f.db.upsert_semantic_document("tenant-a", "typed-explicit", &input)
            .unwrap()
            .commit_seq;
    input.expected_version = Some(2);
    input.document = serde_json::json!({"@id":"urn:x","p":"x"});
    f.db.upsert_semantic_document("tenant-a", "typed-coerced", &input)
        .unwrap();
    let f = matrix::reopen(f);
    let router = app(&f.db);
    let mut digests = Vec::new();
    for url in [PATH.to_owned(), format!("{PATH}?snapshot_seq={old}")] {
        let res = get(&router, &url, Some(READER)).await;
        assert_eq!(res.status(), StatusCode::OK);
        digests.push(res.headers()["x-cognivium-dataset-digest"].clone());
        assert_eq!(
            res.headers()["x-cognivium-export-profile"],
            cognivium_semantic::DATATYPE_EXPORT_PROFILE
        );
        let value: serde_json::Value =
            serde_json::from_slice(&to_bytes(res.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(value["p"], "x");
    }
    assert_eq!(digests[0], digests[1]);
}

#[tokio::test]
async fn numeric_rdf_survives_encrypted_reopen_and_honors_exact_output_limit() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let (mut input, _) = seed(&f);
    input.expected_version = Some(1);
    input.document = serde_json::json!({"@id":"urn:g","@graph":[{"@id":"urn:x","urn:p":1.5}]});
    f.db.upsert_semantic_document("tenant-a", "numeric-write", &input)
        .unwrap();
    let f = matrix::reopen(f);
    let router = app(&f.db);
    let expected =
        b"<urn:x> <urn:p> \"1.5E0\"^^<http://www.w3.org/2001/XMLSchema#double> <urn:g> .\n";
    let url = format!("{PATH}?format=n_quads&maximum_bytes={}", expected.len());
    let response = get(&router, &url, Some(READER)).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["x-cognivium-export-profile"],
        cognivium_semantic::NUMERIC_EXPORT_PROFILE
    );
    assert_eq!(
        to_bytes(response.into_body(), expected.len())
            .await
            .unwrap()
            .as_ref(),
        expected
    );
}

#[tokio::test]
async fn floating_point_document_proof_replays_exactly_after_encrypted_restart() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let (mut input, _) = seed(&f);
    input.expected_version = Some(1);
    let text = "3.633421936766886e+205";
    let number = text.parse::<f64>().unwrap();
    input.document = serde_json::json!({"@id":"urn:x","urn:p":number});
    f.db.upsert_semantic_document("tenant-a", "exact-number", &input)
        .unwrap();
    let url = format!("{PATH}?format=n_quads");
    let before = get(&app(&f.db), &url, Some(READER)).await;
    assert_eq!(before.status(), StatusCode::OK);
    let digest = before.headers()["x-cognivium-dataset-digest"].clone();
    let wire = to_bytes(before.into_body(), 1024).await.unwrap();
    let f = matrix::reopen(f);
    let after = get(&app(&f.db), &url, Some(READER)).await;
    assert_eq!(after.status(), StatusCode::OK);
    assert_eq!(after.headers()["x-cognivium-dataset-digest"], digest);
    assert_eq!(to_bytes(after.into_body(), 1024).await.unwrap(), wire);
}
