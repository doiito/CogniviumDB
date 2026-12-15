use super::*;
use crate::model::{ProjectionSetActivationRequest, SemanticDocumentWriteRequest};

const DERIVED: &str = "/v1/semantic/documents/employee-a/derived";
const ROWS: &str = "/v1/projections/rotation-projection/rows";
const READER: &str = "result-reader";

fn app(f: &Fixture) -> Router {
    let keys = ApiKeys::parse("result-reader=tenant-a|allow=schema.read+semantic.read,result-peer=tenant-a|allow=schema.read+semantic.read,result-foreign=tenant-b|allow=schema.read+semantic.read,only-schema=tenant-a|allow=schema.read,only-semantic=tenant-a|allow=semantic.read").unwrap();
    encrypted_database_router(f.db.clone(), keys, 65536)
}

fn seed(f: &Fixture) -> SemanticDocumentWriteRequest {
    Case::setup(f, Kind::OntologyActivate)
        .execute(&f.db, "activate-ontology")
        .unwrap();
    let Case::ProjectionRegister(mut projection) = Case::setup(f, Kind::ProjectionRegister) else {
        unreachable!()
    };
    projection.document["rules"][0]["target_type"] = "urn:type:Employee".into();
    f.db.register_projection_set("tenant-a", "projection", &projection)
        .unwrap();
    f.db.build_projection_set("tenant-a", "rotation-projection", "build", &cases::build())
        .unwrap();
    f.db.activate_projection_set(
        "tenant-a",
        "rotation-projection",
        "activate",
        &ProjectionSetActivationRequest {
            generation: 1,
            actor: "test".into(),
            expected_active_generation: None,
            deadline_ms: 5000,
        },
    )
    .unwrap();
    let Case::Document(mut input) = Case::setup(f, Kind::Document) else {
        unreachable!()
    };
    input.ontology_id = Some("rotation-ontology".into());
    input.projection_set_id = Some("rotation-projection".into());
    input.document["@type"] = "urn:type:Employee".into();
    for id in ["employee-a", "employee-b"] {
        write_employee(f, &mut input, id);
    }
    input
}

fn write_employee(f: &Fixture, input: &mut SemanticDocumentWriteRequest, id: &str) {
    input.id = Some(id.into());
    input.document["@id"] = format!("urn:{id}").into();
    f.db.upsert_semantic_document("tenant-a", id, input)
        .unwrap();
}

#[tokio::test]
async fn both_lists_and_pages_pin_rows_scope_and_database_epoch() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let mut input = seed(&f);
    let router = app(&f);
    let head = f.db.commit_seq().unwrap();
    let mut resumes = Vec::new();
    for (path, count, selector) in [
        (DERIVED, 1, format!("snapshot_seq={head}")),
        (ROWS, 2, "generation=1".into()),
    ] {
        let rows = read(&f.db, &router, path, READER).await;
        assert_eq!(rows.as_array().unwrap().len(), count);
        assert_eq!(
            read(&f.db, &router, &format!("{path}?{selector}"), READER).await,
            rows
        );
        let page_path = format!("{path}/pages?limit=1&maximum_examined=1");
        let page = read(&f.db, &router, &page_path, READER).await;
        assert_eq!(page["snapshot_seq"], head);
        assert_eq!(page["examined"], 1);
        assert_eq!(page["rows"][0], rows[0]);
        let next = format!(
            "{page_path}&continuation={}",
            page["continuation"].as_str().unwrap()
        );
        assert_eq!(
            code(
                get(&router, &next, Some("result-peer")).await,
                StatusCode::CONFLICT
            )
            .await,
            "SEMANTIC_PAGE_CURSOR"
        );
        resumes.push((next, rows));
    }
    write_employee(&f, &mut input, "employee-c");
    for (next, rows) in &resumes {
        let page = read(&f.db, &router, next, READER).await;
        assert_eq!(page["snapshot_seq"], head);
        assert!(page["continuation"].is_null());
        assert_eq!(
            page["rows"].as_array().unwrap().as_slice(),
            &rows.as_array().unwrap()[1..]
        );
    }
    assert_eq!(
        read(&f.db, &router, ROWS, READER)
            .await
            .as_array()
            .unwrap()
            .len(),
        3
    );
    drop(router);
    let f = matrix::reopen(f);
    let router = app(&f);
    f.provider.forbidden.store(true, Ordering::SeqCst);
    for (next, _) in resumes {
        assert_eq!(
            code(
                get(&router, &next, Some(READER)).await,
                StatusCode::CONFLICT
            )
            .await,
            "SEMANTIC_PAGE_CURSOR"
        );
    }
    assert_eq!(
        read(&f.db, &router, ROWS, READER)
            .await
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert_head(&f.db, head + 1);
}

#[tokio::test]
async fn result_reads_enforce_actions_tenants_request_limits_and_wire_refunds() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    seed(&f);
    let router = app(&f);
    let head = f.db.commit_seq().unwrap();
    for (path, wrong) in [(DERIVED, "only-schema"), (ROWS, "only-semantic")] {
        for suffix in ["", "/pages"] {
            let url = format!("{path}{suffix}");
            assert_eq!(
                get(&router, &url, None).await.status(),
                StatusCode::UNAUTHORIZED
            );
            assert_eq!(
                get(&router, &url, Some(wrong)).await.status(),
                StatusCode::FORBIDDEN
            );
            assert_eq!(
                get(&router, &url, Some("result-foreign")).await.status(),
                StatusCode::NOT_FOUND
            );
            let wire = &f.db.resources.query_wire_memory;
            let held = wire
                .reserve_frame(f.db.metrics().unwrap().query_wire_memory.limit)
                .unwrap();
            assert_eq!(
                code(
                    get(&router, &url, Some(READER)).await,
                    StatusCode::SERVICE_UNAVAILABLE
                )
                .await,
                "QUERY_WIRE_MEMORY"
            );
            drop(held);
            assert_eq!(
                get(&router, &url, Some(READER)).await.status(),
                StatusCode::OK
            );
        }
        let too_long = format!(
            "{path}/pages?x={}",
            "a".repeat(crate::model::MAX_SEMANTIC_PAGE_QUERY_BYTES)
        );
        assert_eq!(
            get(&router, &too_long, Some(READER)).await.status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            get(&router, &format!("{path}/pages?limit=0"), Some(READER))
                .await
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(
        get(
            &router,
            &format!("{DERIVED}?snapshot_seq={}", head + 1),
            Some(READER)
        )
        .await
        .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        get(&router, &format!("{ROWS}?generation=42"), Some(READER))
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_head(&f.db, head);
}

#[tokio::test]
async fn page_input_and_transaction_wait_obey_the_parent_and_request_deadline() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    seed(&f);
    let head = f.db.commit_seq().unwrap();
    let router = app(&f);
    let parent = f.db.resources.resource_governor.retained_memory();
    let initial = parent.usage();
    let held = parent.reserve(initial.limit - initial.used).unwrap();
    for path in [DERIVED, ROWS] {
        assert_eq!(
            code(
                get(&router, &format!("{path}/pages"), Some(READER)).await,
                StatusCode::SERVICE_UNAVAILABLE
            )
            .await,
            "SEMANTIC_PAGE_MEMORY"
        );
    }
    drop(held);
    assert_eq!(parent.usage().used, initial.used);
    let db = f.db.clone();
    let (ready, entered) = mpsc::channel();
    let (resume, wait) = mpsc::channel();
    let holder = std::thread::spawn(move || {
        db.runtime
            .hold_transaction_lock_with_hook_for_test(|| {
                ready.send(()).unwrap();
                let _ = wait.recv();
            })
            .unwrap()
    });
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    let mut responses = Vec::new();
    for path in [DERIVED, ROWS] {
        responses.push(
            get(
                &router,
                &format!("{path}/pages?deadline_ms=30"),
                Some(READER),
            )
            .await,
        );
    }
    resume.send(()).unwrap();
    holder.join().unwrap();
    for response in responses {
        assert_eq!(
            code(response, StatusCode::REQUEST_TIMEOUT).await,
            "DEADLINE_EXCEEDED"
        );
    }
    for path in [DERIVED, ROWS] {
        assert_eq!(
            get(&router, &format!("{path}/pages"), Some(READER))
                .await
                .status(),
            StatusCode::OK
        );
    }
    assert_head(&f.db, head);
}
