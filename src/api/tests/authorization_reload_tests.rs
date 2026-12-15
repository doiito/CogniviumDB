use super::*;

#[tokio::test]
async fn unavailable_authorizer_fences_readiness_and_rejects_before_body() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
    let initial = ApiKeys::parse("reload-key=tenant-a|roles=writer|policy_generation=7").unwrap();
    let controller = Arc::new(ReloadableAuthorizer::new(initial.authorizer()).unwrap());
    let authorizer: SharedAuthorizer = controller.clone();
    let app = router_with_authorizer_and_readiness(
        db.clone(),
        authorizer,
        16,
        Arc::new(AtomicBool::new(true)),
    );
    let ready = || {
        Request::builder()
            .uri("/health/ready")
            .body(Body::empty())
            .unwrap()
    };
    assert_eq!(
        app.clone().oneshot(ready()).await.unwrap().status(),
        StatusCode::OK
    );
    let before = db.metrics().unwrap().commit_seq;
    assert!(controller.mark_unavailable());
    assert_eq!(
        app.clone().oneshot(ready()).await.unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/knowledge/external-observations")
                .header("content-type", "application/json")
                .header("authorization", "Bearer reload-key")
                .body(Body::from(vec![b'x'; 1_024]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers().get(CACHE_CONTROL).unwrap(), "no-store");
    let body = to_bytes(response.into_body(), 16 * 1024).await.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["code"], "AUTHORIZATION_PROVIDER_UNAVAILABLE");
    assert_eq!(body["retryable"], true);
    assert_eq!(db.metrics().unwrap().commit_seq, before);
}

fn metrics_request(credential: &str) -> Request<Body> {
    Request::builder()
        .uri("/metrics")
        .header("authorization", format!("Bearer {credential}"))
        .body(Body::empty())
        .unwrap()
}

async fn exercise_router_and_authorization_switch_order(authorization_first: bool) {
    let first_directory = tempfile::tempdir().unwrap();
    let second_directory = tempfile::tempdir().unwrap();
    let first_database =
        Arc::new(Database::open(DatabaseConfig::new(first_directory.path())).unwrap());
    let second_database =
        Arc::new(Database::open(DatabaseConfig::new(second_directory.path())).unwrap());
    let old =
        ApiKeys::parse("router-old-key=tenant-a|allow=metrics.read|policy_generation=11").unwrap();
    let controller = Arc::new(ReloadableAuthorizer::new(old.authorizer()).unwrap());
    let shared: SharedAuthorizer = controller.clone();
    let first_readiness = Arc::new(AtomicBool::new(true));
    let second_readiness = Arc::new(AtomicBool::new(false));
    let hot_router = HotRouter::new(router_with_authorizer_and_readiness(
        first_database,
        shared.clone(),
        1024,
        first_readiness,
    ));
    assert_eq!(
        hot_router
            .clone()
            .oneshot(metrics_request("router-old-key"))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let activate = || {
        let new = ApiKeys::parse("router-new-key=tenant-a|allow=metrics.read|policy_generation=12")
            .unwrap();
        controller.activate(new.authorizer()).unwrap();
    };
    let swap = || {
        hot_router
            .swap(router_with_authorizer_and_readiness(
                second_database.clone(),
                shared.clone(),
                1024,
                second_readiness.clone(),
            ))
            .unwrap();
    };
    if authorization_first {
        activate();
        swap();
    } else {
        swap();
        activate();
    }

    assert_eq!(
        hot_router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/health/ready")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    second_readiness.store(true, Ordering::Release);
    assert_eq!(
        hot_router
            .clone()
            .oneshot(metrics_request("router-old-key"))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        hot_router
            .oneshot(metrics_request("router-new-key"))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
}

#[tokio::test]
async fn router_and_authorization_switches_converge_in_both_orders() {
    exercise_router_and_authorization_switch_order(true).await;
    exercise_router_and_authorization_switch_order(false).await;
}
