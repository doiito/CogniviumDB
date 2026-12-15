use super::*;

#[path = "schema_pages.rs"]
mod pages;

const PATH: &str = "/v1/schema/contexts";
const COLLECTIONS: [(Kind, &str); 4] = [
    (Kind::Context, "context_id"),
    (Kind::ShapeRegister, "shape_set_id"),
    (Kind::OntologyRegister, "ontology_id"),
    (Kind::ProjectionRegister, "projection_set_id"),
];

fn app(db: &Arc<EncryptedDatabase>) -> Router {
    let keys = ApiKeys::parse("schema-read-a=tenant-a|allow=schema.read,schema-read-peer=tenant-a|allow=schema.read,schema-read-b=tenant-b|allow=schema.read,schema-read-c=tenant-c|allow=schema.read,schema-write-a=tenant-a|allow=schema.manage,schema-write-b=tenant-b|allow=schema.manage").unwrap();
    encrypted_database_router(db.clone(), keys, 65536)
}

#[tokio::test]
async fn lists_isolate_tenants_preserve_order_and_match_after_authenticated_reopen() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let router = app(&f.db);
    let mut snapshots = Vec::new();
    for (kind, field) in COLLECTIONS {
        let (path, mut body, _) = route(&Case::setup(&f, kind));
        assert_eq!(
            get(&router, path, None).await.status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            get(&router, path, Some("schema-write-a")).await.status(),
            StatusCode::FORBIDDEN
        );
        let mut generations = Vec::new();
        for (token, id) in [
            ("schema-write-a", "z"),
            ("schema-write-a", "a"),
            ("schema-write-b", "a"),
        ] {
            body[field] = id.into();
            if kind == Kind::Context {
                body["document"]["@context"]["name"] = format!("urn:{token}:{id}").into();
            }
            let key = format!("{field}-{id}");
            let r = post(&router, path, token, &[&key], body.to_string()).await;
            let committed = receipt(&f.db, r, StatusCode::CREATED).await;
            generations.push(if kind == Kind::Context {
                committed["commit_seq"].as_u64().unwrap()
            } else {
                1
            });
        }
        let a = read(&f.db, &router, path, "schema-read-a").await;
        let b = read(&f.db, &router, path, "schema-read-b").await;
        assert_eq!(a.as_array().unwrap().len(), 2);
        assert_eq!(b.as_array().unwrap().len(), 1);
        for (row, tenant, id, generation) in [
            (&a[0], "tenant-a", "a", generations[1]),
            (&a[1], "tenant-a", "z", generations[0]),
            (&b[0], "tenant-b", "a", generations[2]),
        ] {
            assert_eq!(row[field], id);
            assert_eq!(row["tenant_id"], tenant);
            assert_eq!(row["generation"], generation);
        }
        assert_eq!(
            read(&f.db, &router, path, "schema-read-c").await,
            serde_json::json!([])
        );
        snapshots.push((path, a, b));
    }
    let head = f.db.commit_seq().unwrap();
    drop(router);
    let f = matrix::reopen(f);
    f.provider.forbidden.store(true, Ordering::SeqCst);
    let router = app(&f.db);
    for (path, a, b) in snapshots {
        assert_eq!(read(&f.db, &router, path, "schema-read-a").await, a);
        assert_eq!(read(&f.db, &router, path, "schema-read-b").await, b);
    }
    assert_head(&f.db, head);
}

#[tokio::test]
async fn rejected_catalog_copy_and_wire_allocation_return_only_the_error_and_refund() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let router = app(&f.db);
    f.db.register_context("tenant-a", "seed-read", &context())
        .unwrap();
    let head = f.db.commit_seq().unwrap();
    let parent = f.db.resources.resource_governor.retained_memory();
    let original = parent.usage();
    // Leave room for the dispatch and tenant lookup, but not a Context clone.
    let held = parent
        .reserve(original.limit - original.used - 8192 - 32)
        .unwrap();
    let pressure = parent.usage().used;
    assert_eq!(
        code(
            get(&router, PATH, Some("schema-read-a")).await,
            StatusCode::SERVICE_UNAVAILABLE
        )
        .await,
        "SCHEMA_RESPONSE_MEMORY"
    );
    assert_eq!(parent.usage().used, pressure);
    drop(held);
    let wire = &f.db.resources.query_wire_memory;
    let limit = f.db.metrics().unwrap().query_wire_memory.limit;
    let held = wire.reserve_frame(limit).unwrap();
    assert_eq!(
        code(
            get(&router, PATH, Some("schema-read-a")).await,
            StatusCode::SERVICE_UNAVAILABLE
        )
        .await,
        "QUERY_WIRE_MEMORY"
    );
    drop(held);
    assert_eq!(parent.usage().used, original.used);
    assert_eq!(
        read(&f.db, &router, PATH, "schema-read-a")
            .await
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_head(&f.db, head);
}

#[test]
fn queue_and_transaction_lock_expire_while_the_http_worker_remains_available() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let router = app(&f.db);
    let head = f.db.commit_seq().unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    for lock in [false, true] {
        let (tx, entered) = mpsc::channel();
        let (resume, held) = mpsc::channel();
        let hold = move || {
            tx.send(()).unwrap();
            let _ = held.recv();
        };
        let db = f.db.clone();
        let blocker = if lock {
            std::thread::spawn(move || {
                db.runtime
                    .hold_transaction_lock_with_hook_for_test(hold)
                    .unwrap()
            })
        } else {
            let blocker = runtime.spawn_blocking(hold);
            let handle = runtime.handle().clone();
            std::thread::spawn(move || handle.block_on(blocker).unwrap())
        };
        entered.recv_timeout(Duration::from_secs(5)).unwrap();
        let service = router.clone();
        let request =
            runtime.spawn(async move { get(&service, PATH, Some("schema-read-a")).await });
        let (tx, rx) = mpsc::channel();
        let service = router.clone();
        runtime.spawn(async move {
            let health = get(&service, "/health/live", None).await.status();
            let _ = tx.send((health, request.await.unwrap()));
        });
        let observed = rx.recv_timeout(Duration::from_secs(3));
        // The native read must relinquish the only blocking worker even while
        // the external holder still owns the database mutex.
        let native_finished = if lock {
            let (tx, done) = mpsc::channel();
            runtime.spawn_blocking(move || {
                let _ = tx.send(());
            });
            done.recv_timeout(Duration::from_secs(2)).is_ok()
        } else {
            true
        };
        resume.send(()).unwrap();
        blocker.join().unwrap();
        assert!(native_finished);
        let (health, response) = observed.unwrap();
        assert_eq!(health, StatusCode::OK);
        assert_eq!(
            runtime.block_on(code(response, StatusCode::REQUEST_TIMEOUT)),
            "DEADLINE_EXCEEDED"
        );
        assert_head(&f.db, head);
    }
}
