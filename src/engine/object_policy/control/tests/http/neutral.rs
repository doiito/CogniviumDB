use super::*;
use axum::body::to_bytes;

struct Fixture {
    root: tempfile::TempDir,
    db: Arc<Database>,
    control: Arc<ObjectSecurityAnchorControl>,
    app: Router,
    head: PathBuf,
    original: Vec<u8>,
}

async fn fixture() -> Fixture {
    let (root, db, control) = super::super::data_query::data_fixture_with_policy(|policy| {
        policy["create_defaults"] = serde_json::json!({
            "classification":"internal", "source":"tenant-config", "labels":{}
        });
    });
    let keys = ApiKeys::parse(
        "writer-key=tenant-a|subject=writer|allow=resource.write|policy_generation=7,health-a=tenant-a|allow=metrics.read|policy_generation=7",
    )
    .unwrap();
    let app = api::router_with_runtime_security(
        db.clone(),
        keys.authorizer(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(control.clone()),
            ..Default::default()
        },
    );
    let head = fs::read_dir(root.path().join("source"))
        .unwrap()
        .map(|entry| entry.unwrap().path().join("HEAD"))
        .find(|path| path.is_file())
        .unwrap();
    let original = fs::read(&head).unwrap();
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/resources")
                .header("authorization", "Bearer writer-key")
                .header("content-type", "application/json")
                .header("idempotency-key", "health-neutral-create")
                .body(Body::from(
                    serde_json::json!({
                        "id":"health-neutral-created",
                        "payload":{"kind":"resource","iri":"urn:health-created","scope":"test"}
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    to_bytes(response.into_body(), 16 * 1024).await.unwrap();
    let refresh = control.refresh(&db, &AtomicBool::new(false)).unwrap();
    assert_eq!(
        (refresh.current, refresh.failed, refresh.activation_attempts),
        (1, 0, 0)
    );
    assert_eq!(fs::read(&head).unwrap(), original);
    assert!(
        check(&control, &db).is_err(),
        "strict administration remains strict"
    );
    Fixture {
        root,
        db,
        control,
        app,
        head,
        original,
    }
}

#[tokio::test]
async fn admitted_neutral_prefix_keeps_global_and_tenant_health_ready_without_publishing() {
    let f = fixture().await;
    assert_eq!(
        status(&f.app, "/health/security", Some("health-a")).await,
        StatusCode::OK
    );
    assert_eq!(status(&f.app, "/health/ready", None).await, StatusCode::OK);
    assert_eq!(fs::read(&f.head).unwrap(), f.original);
    let saved = f.head.with_extension("saved");
    fs::rename(&f.head, &saved).unwrap();
    assert_eq!(
        f.control
            .refresh(&f.db, &AtomicBool::new(false))
            .unwrap()
            .failed,
        1
    );
    assert_eq!(
        status(&f.app, "/health/ready", None).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        status(&f.app, "/health/security", Some("health-a")).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    fs::rename(&saved, &f.head).unwrap();
    assert_eq!(
        f.control
            .refresh(&f.db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    assert_eq!(status(&f.app, "/health/ready", None).await, StatusCode::OK);
    assert_eq!(fs::read(&f.head).unwrap(), f.original);
    publish(f.root.path(), &f.db, &f.control, 3, "admin");
    assert_eq!(
        status(&f.app, "/health/ready", None).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        status(&f.app, "/health/security", Some("health-a")).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        f.control
            .refresh(&f.db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    assert_eq!(status(&f.app, "/health/ready", None).await, StatusCode::OK);
}

#[tokio::test]
async fn all_tenant_data_readiness_refuses_original_expiry_and_any_missing_tenant() {
    let (root, db, control) = super::super::isolation::two_tenants();
    let db = Arc::new(db);
    let before = db.resource_governor.device_io().snapshot().unwrap();
    assert!(matches!(
        control.check_all_data_tenants(&db, Deadline::after(Duration::ZERO)),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(db.resource_governor.device_io().snapshot().unwrap(), before);
    let keys = ApiKeys::parse("health-a=tenant-a|allow=metrics.read").unwrap();
    let app = api::router_with_runtime_security(
        db.clone(),
        keys.authorizer(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(control.clone()),
            ..Default::default()
        },
    );
    assert_eq!(status(&app, "/health/ready", None).await, StatusCode::OK);
    let head = super::super::isolation::tenant_head(root.path(), &control, "tenant-b");
    let saved = head.with_extension("saved");
    fs::rename(&head, &saved).unwrap();
    let refresh = control.refresh(&db, &AtomicBool::new(false)).unwrap();
    assert_eq!((refresh.current, refresh.failed), (1, 1));
    assert_eq!(
        status(&app, "/health/security", Some("health-a")).await,
        StatusCode::OK
    );
    assert_eq!(
        status(&app, "/health/ready", None).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    fs::rename(&saved, &head).unwrap();
    assert_eq!(
        control
            .refresh(&db, &AtomicBool::new(false))
            .unwrap()
            .current,
        2
    );
    assert_eq!(status(&app, "/health/ready", None).await, StatusCode::OK);
}

#[tokio::test]
async fn valid_neutral_prefix_cannot_override_generation_or_identity_unavailability() {
    let f = fixture().await;
    let identity = Arc::new(
        ReloadableAuthorizer::new(
            ApiKeys::parse("health-a=tenant-a|allow=metrics.read|policy_generation=7")
                .unwrap()
                .authorizer(),
        )
        .unwrap(),
    );
    let generation = Arc::new(AtomicBool::new(true));
    let app = api::router_with_runtime_security(
        f.db.clone(),
        identity.clone(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            readiness: Some(generation.clone()),
            object_security: Some(f.control.clone()),
            transport: None,
        },
    );
    assert_eq!(status(&app, "/health/ready", None).await, StatusCode::OK);
    generation.store(false, Ordering::Release);
    assert_eq!(
        status(&app, "/health/ready", None).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    generation.store(true, Ordering::Release);
    assert_eq!(status(&app, "/health/ready", None).await, StatusCode::OK);
    identity.mark_unavailable();
    assert_eq!(
        f.control
            .refresh(&f.db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    assert_eq!(
        status(&app, "/health/ready", None).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(identity.recover_same_snapshot());
    assert_eq!(status(&app, "/health/ready", None).await, StatusCode::OK);
    assert!(check(&f.control, &f.db).is_err());
}
