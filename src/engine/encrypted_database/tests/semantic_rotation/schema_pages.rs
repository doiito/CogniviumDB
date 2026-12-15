use super::*;

const READER: &str = "schema-read-a";

async fn plain_page(app: &Router, path: &str) -> Value {
    let response = get(app, path, Some(READER)).await;
    assert_eq!(response.status(), StatusCode::OK);
    serde_json::from_slice(&to_bytes(response.into_body(), 65536).await.unwrap()).unwrap()
}

fn next_path(path: &str, first: &Value) -> String {
    format!(
        "{path}&continuation={}",
        first["continuation"].as_str().unwrap()
    )
}

fn compare_rows(mut encrypted: Value, mut plain: Value) {
    // The writes go to independent clocks. Check both timestamps and compare every other field.
    for row in [&mut encrypted, &mut plain] {
        assert!(
            row.as_object_mut()
                .unwrap()
                .remove("registered_at")
                .unwrap()
                .is_number()
        );
    }
    assert_eq!(encrypted, plain);
}

#[tokio::test]
async fn four_catalogs_match_plain_pages_and_reject_changes_of_scope_revision_or_epoch() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let encrypted = app(&f.db);
    let directory = tempfile::tempdir().unwrap();
    let plain_db = crate::Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_eq!(
        plain_db
            .ingest("tenant-seed", "seed", rotation_seed())
            .unwrap()
            .commit_seq,
        1
    );
    let plain = crate::api::router(
        Arc::new(plain_db),
        ApiKeys::parse(
            "schema-read-a=tenant-a|allow=schema.read,schema-write-a=tenant-a|allow=schema.manage",
        )
        .unwrap(),
        65536,
    );
    let mut paths = Vec::new();
    for (kind, field) in COLLECTIONS {
        let (path, mut body, _) = route(&Case::setup(&f, kind));
        for id in ["z", "a"] {
            body[field] = id.into();
            if kind == Kind::Context {
                body["document"]["@context"]["name"] = format!("urn:{id}").into();
            }
            let idem = format!("{field}-{id}");
            for router in [&encrypted, &plain] {
                let response =
                    post(router, path, "schema-write-a", &[&idem], body.to_string()).await;
                assert_eq!(response.status(), StatusCode::CREATED);
            }
        }
        paths.push(format!("{path}/pages?limit=1"));
    }
    let mut cursors = Vec::new();
    for path in &paths {
        let first = read(&f.db, &encrypted, path, READER).await;
        let plain_first = plain_page(&plain, path).await;
        let next = next_path(path, &first);
        let last = read(&f.db, &encrypted, &next, READER).await;
        let plain_last = plain_page(&plain, &next_path(path, &plain_first)).await;
        for (page, other) in [(&first, &plain_first), (&last, &plain_last)] {
            assert_eq!(page["rows"].as_array().unwrap().len(), 1);
            assert_eq!(page["revision"], other["revision"]);
            assert_eq!(page["examined"], 1);
            compare_rows(page["rows"][0].clone(), other["rows"][0].clone());
        }
        assert_ne!(first["rows"][0], last["rows"][0]);
        assert!(last["continuation"].is_null());
        for token in ["schema-read-peer", "schema-read-b"] {
            assert_eq!(
                code(
                    get(&encrypted, &next, Some(token)).await,
                    StatusCode::CONFLICT
                )
                .await,
                "SCHEMA_PAGE_CURSOR"
            );
        }
        assert_eq!(
            read(&f.db, &encrypted, path, "schema-read-b").await["rows"],
            serde_json::json!([])
        );
        let wrong_path = paths.iter().find(|other| *other != path).unwrap();
        for invalid in [next_path(wrong_path, &first), format!("{next}x")] {
            assert_eq!(
                code(
                    get(&encrypted, &invalid, Some(READER)).await,
                    StatusCode::CONFLICT
                )
                .await,
                "SCHEMA_PAGE_CURSOR"
            );
        }
        cursors.push(next);
    }
    let mut changed = context();
    changed.context_id = "new".into();
    changed.document = serde_json::json!({"@context":{"x":"urn:new"}});
    f.db.register_context("tenant-a", "change", &changed)
        .unwrap();
    for next in cursors {
        assert_eq!(
            code(
                get(&encrypted, &next, Some(READER)).await,
                StatusCode::CONFLICT
            )
            .await,
            "SCHEMA_PAGE_CURSOR"
        );
    }
    let path = &paths[0];
    let next = next_path(path, &read(&f.db, &encrypted, path, READER).await);
    drop(encrypted);
    let f = matrix::reopen(f);
    let reopened = app(&f.db);
    assert_eq!(
        code(
            get(&reopened, &next, Some(READER)).await,
            StatusCode::CONFLICT
        )
        .await,
        "SCHEMA_PAGE_CURSOR"
    );
    read(&f.db, &reopened, path, READER).await;
}

#[tokio::test]
async fn schema_page_checks_auth_before_input_and_refunds_input_and_wire_budgets() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let db = &f.db;
    let router = app(db);
    let path = "/v1/schema/contexts/pages";
    let invalid = format!("{path}?unknown=x");
    for (who, expected) in [
        (None, StatusCode::UNAUTHORIZED),
        (Some("schema-write-a"), StatusCode::FORBIDDEN),
        (Some(READER), StatusCode::BAD_REQUEST),
    ] {
        assert_eq!(get(&router, &invalid, who).await.status(), expected);
    }
    let parent = db.resources.resource_governor.retained_memory();
    let initial = parent.usage();
    let pressure = parent.reserve(initial.limit - initial.used).unwrap();
    assert_eq!(
        code(
            get(&router, path, Some(READER)).await,
            StatusCode::SERVICE_UNAVAILABLE
        )
        .await,
        "SCHEMA_PAGE_MEMORY"
    );
    drop(pressure);
    let held = db
        .resources
        .query_wire_memory
        .reserve_frame(db.metrics().unwrap().query_wire_memory.limit)
        .unwrap();
    assert_eq!(
        code(
            get(&router, path, Some(READER)).await,
            StatusCode::SERVICE_UNAVAILABLE
        )
        .await,
        "QUERY_WIRE_MEMORY"
    );
    drop(held);
    assert_eq!(
        read(db, &router, path, READER).await["rows"],
        serde_json::json!([])
    );
    assert_eq!(parent.usage().used, initial.used);
    let (ready, entered) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let locked = db.clone();
    let holder = std::thread::spawn(move || {
        locked
            .runtime
            .hold_transaction_lock_with_hook_for_test(|| {
                ready.send(()).unwrap();
                let _ = wait.recv();
            })
            .unwrap()
    });
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    let response = get(&router, &format!("{path}?deadline_ms=30"), Some(READER)).await;
    release.send(()).unwrap();
    holder.join().unwrap();
    assert_eq!(
        code(response, StatusCode::REQUEST_TIMEOUT).await,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(
        read(db, &router, path, READER).await["rows"],
        serde_json::json!([])
    );
}
