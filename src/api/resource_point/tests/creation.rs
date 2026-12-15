use super::*;
use crate::engine::ObjectSecurityAnchorAuthority;
use tower::ServiceExt;

pub(super) fn activate_creation_policy(f: &Fixture) {
    let path = f.root.path().join("policy-create.json");
    let mut policy: serde_json::Value = serde_json::from_str(&policy(2, "allow", true)).unwrap();
    policy["create_defaults"] = serde_json::json!({
        "classification":"internal",
        "source":"tenant-config",
        "labels":{"review":"pending"}
    });
    policy["rules"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({
            "id":"create-writer",
            "effect":"allow",
            "actions":["resource.write"],
            "selector":{"subjects":["creator"],"workspaces":["space-a"],"purposes":["research"]},
            "fields":{"all":true,"names":[]}
        }));
    private(&path, policy.to_string());
    f.control
        .publish_policy_file(
            &f.db,
            "tenant-a",
            &path,
            ObjectPolicyFilePublishOptions {
                expected_generation: Some(1),
                idempotency_key: "policy-create",
                bootstrap: false,
            },
            &mut f.control.operation_budget(),
        )
        .unwrap();
    assert_eq!(
        f.control
            .refresh(&f.db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
}

pub(super) fn label_admin() -> ObjectLabelPrincipal {
    ObjectLabelPrincipal::bootstrap(
        "tenant-a",
        "admin",
        7,
        [37; 32],
        ObjectLabelRequestScope {
            context: ObjectPolicyRequestScope {
                agent: None,
                purpose: None,
                workspace: None,
            },
            constraints: ObjectLabelConstraints::default(),
            expires_at: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap()
}

fn refresh_source_receipt(f: &Fixture) {
    // Long stress loops exercise synchronous proof chaining, not stale-source
    // behavior. Refresh the independent read receipt without running the
    // controller/publisher or changing source HEAD.
    f.control
        .current_source()
        .unwrap()
        .refresh_tenant("tenant-a", &mut f.control.operation_budget())
        .unwrap();
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
async fn synchronous_neutral_candidate_is_removed_at_every_wal_error_and_panic_boundary() {
    use cognivium_wal::{FaultAction, FaultController, FaultPoint};

    for point in FaultPoint::APPEND {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let faults = FaultController::default();
            let configured = faults.clone();
            let f = fixture_with_config(move |config| config.wal_faults = Some(configured));
            activate_creation_policy(&f);
            let writer = ApiKeys::parse(
                "resource-writer=tenant-a|subject=creator|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
            )
            .unwrap();
            let app = router_with_runtime_security(
                f.db.clone(),
                writer.authorizer(),
                2 * 1024 * 1024,
                RouterRuntimeSecurity {
                    object_security: Some(f.control.clone()),
                    ..Default::default()
                },
            );
            let request = Request::builder()
                .method("POST")
                .uri("/v1/resources")
                .header("authorization", "Bearer resource-writer")
                .header("content-type", "application/json")
                .header(
                    "idempotency-key",
                    format!("neutral-fault-{point:?}-{action:?}"),
                )
                .header(PURPOSE_HEADER, "research")
                .header(WORKSPACE_HEADER, "space-a")
                .body(Body::from(
                    serde_json::json!({
                        "id":"neutral-fault-resource",
                        "payload":{"kind":"resource","iri":"urn:neutral-fault","scope":"test"}
                    })
                    .to_string(),
                ))
                .unwrap();
            faults.arm(point, 1, action).unwrap();
            match action {
                FaultAction::Error => {
                    assert_ne!(
                        app.oneshot(request).await.unwrap().status(),
                        StatusCode::CREATED,
                        "{point:?}"
                    );
                }
                FaultAction::Panic => {
                    let outcome = tokio::spawn(async move { app.oneshot(request).await }).await;
                    assert!(
                        match outcome {
                            Err(_) | Ok(Err(_)) => true,
                            Ok(Ok(response)) => response.status() != StatusCode::CREATED,
                        },
                        "{point:?}"
                    );
                }
                FaultAction::Exit => unreachable!(),
            }
            assert!(faults.was_triggered(), "{point:?} {action:?}");
            assert_eq!(
                f.control.test_neutral_proof_counts("tenant-a"),
                (0, 0),
                "{point:?} {action:?}"
            );
        }
    }
}

#[tokio::test]
async fn synchronous_neutral_proof_binds_separate_guard_recovery_and_database_instance() {
    let f = fixture();
    activate_creation_policy(&f);
    let writer = ApiKeys::parse(
        "resource-writer=tenant-a|subject=creator|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
    )
    .unwrap();
    let app = router_with_runtime_security(
        f.db.clone(),
        writer.authorizer(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    );
    let create = Request::builder()
        .method("POST")
        .uri("/v1/resources")
        .header("authorization", "Bearer resource-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", "neutral-separate-guard")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .body(Body::from(
            serde_json::json!({
                "id":"neutral-separate-guard",
                "payload":{"kind":"resource","iri":"urn:neutral-separate-guard","scope":"test"}
            })
            .to_string(),
        ))
        .unwrap();
    assert_eq!(
        app.oneshot(create).await.unwrap().status(),
        StatusCode::CREATED
    );
    f.control
        .check_data_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();

    let backup = f.root.path().join("foreign-db");
    f.db.backup(&backup).unwrap();
    let mut foreign_config = DatabaseConfig::new(&backup);
    foreign_config.access_mode = crate::DatabaseAccessMode::ReadOnlyReplica;
    let foreign = Database::open(foreign_config).unwrap();
    assert!(
        f.control
            .check_data_tenant(
                &foreign,
                "tenant-a",
                Deadline::after(Duration::from_secs(30))
            )
            .is_err()
    );

    let guard = f.control.current_source().unwrap();
    let source =
        f.db.open_object_security_anchor_source(
            &f.root.path().join("source"),
            &ObjectSecurityAnchorAuthority::trusted_host("http-resource-a").unwrap(),
            Duration::from_secs(30),
            &mut f.control.operation_budget(),
        )
        .unwrap();
    source
        .refresh_tenant("tenant-a", &mut f.control.operation_budget())
        .unwrap();
    f.control
        .test_install_source(&f.db, source.clone())
        .unwrap();
    assert!(
        f.control
            .check_data_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
    assert_eq!(
        f.control
            .refresh(&f.db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    f.control
        .check_data_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();

    let head = fs::read_dir(f.root.path().join("source"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap()
        .join("HEAD");
    let saved = head.with_extension("separate-guard-saved");
    fs::rename(&head, &saved).unwrap();
    assert!(
        guard
            .refresh_tenant("tenant-a", &mut f.control.operation_budget())
            .is_err()
    );
    fs::rename(&saved, &head).unwrap();
    source
        .refresh_tenant("tenant-a", &mut f.control.operation_budget())
        .unwrap();
    guard
        .refresh_tenant("tenant-a", &mut f.control.operation_budget())
        .unwrap();
    assert!(
        f.control
            .check_data_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
    assert_eq!(
        f.control
            .refresh(&f.db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    f.control
        .check_data_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();
}

#[tokio::test]
async fn neutral_first_create_replay_uses_background_proof_before_source_publication() {
    let f = fixture();
    activate_creation_policy(&f);
    let writer = ApiKeys::parse(
        "resource-writer=tenant-a|subject=creator|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7,http-reader-key=tenant-a|subject=reader|allow=resource.read|workspaces=space-a|purposes=research|resources=resource|policy_generation=7",
    )
    .unwrap();
    let app = router_with_runtime_security(
        f.db.clone(),
        writer.authorizer(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    );
    let make_request = || {
        Request::builder()
            .method("POST")
            .uri("/v1/resources")
            .header("authorization", "Bearer resource-writer")
            .header("content-type", "application/json")
            .header("idempotency-key", "neutral-immediate-replay")
            .header(PURPOSE_HEADER, "research")
            .header(WORKSPACE_HEADER, "space-a")
            .body(Body::from(
                serde_json::json!({
                    "id":"neutral-resource",
                    "payload":{"kind":"resource","iri":"urn:neutral-resource","scope":"test"}
                })
                .to_string(),
            ))
            .unwrap()
    };
    assert_eq!(
        app.clone().oneshot(make_request()).await.unwrap().status(),
        StatusCode::CREATED
    );
    assert_eq!(f.control.test_neutral_proof_counts("tenant-a"), (1, 0));
    let zero_refresh_resources = f.db.test_object_security_resources().unwrap();
    for _ in 0..64 {
        f.control
            .check_data_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
            .unwrap();
    }
    let after_zero_refresh = f.db.test_object_security_resources().unwrap();
    assert_eq!(
        after_zero_refresh.device_io,
        zero_refresh_resources.device_io
    );
    assert_eq!(
        after_zero_refresh.retained_memory,
        zero_refresh_resources.retained_memory
    );
    // The committing request must synchronously extend the trusted neutral
    // prefix. A same-key retry cannot depend on a later controller tick.
    let immediate = app.clone().oneshot(make_request()).await.unwrap();
    assert_eq!(immediate.status(), StatusCode::CREATED);
    let immediate: ManagedWriteResponse =
        serde_json::from_slice(&to_bytes(immediate.into_body(), 16 * 1024).await.unwrap()).unwrap();
    assert!(immediate.idempotent_replay);
    let source_head = fs::read_dir(f.root.path().join("source"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap()
        .join("HEAD");
    let original_source = fs::read(&source_head).unwrap();
    f.control
        .check_data_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let read = |id: &str| {
        Request::builder()
            .uri(format!("/v1/resources/{id}"))
            .header("authorization", "Bearer http-reader-key")
            .header(PURPOSE_HEADER, "research")
            .header(WORKSPACE_HEADER, "space-a")
            .body(Body::empty())
            .unwrap()
    };
    for id in ["resource", "neutral-resource"] {
        assert_eq!(
            app.clone().oneshot(read(id)).await.unwrap().status(),
            StatusCode::OK,
            "zero-refresh read {id}"
        );
    }
    let second = || {
        Request::builder()
            .method("POST")
            .uri("/v1/resources")
            .header("authorization", "Bearer resource-writer")
            .header("content-type", "application/json")
            .header("idempotency-key", "neutral-immediate-second")
            .header(PURPOSE_HEADER, "research")
            .header(WORKSPACE_HEADER, "space-a")
            .body(Body::from(
                serde_json::json!({
                    "id":"neutral-resource-2",
                    "payload":{"kind":"resource","iri":"urn:neutral-resource-2","scope":"test"}
                })
                .to_string(),
            ))
            .unwrap()
    };
    assert_eq!(
        app.clone().oneshot(second()).await.unwrap().status(),
        StatusCode::CREATED
    );
    let second_replay = app.clone().oneshot(second()).await.unwrap();
    assert_eq!(second_replay.status(), StatusCode::CREATED);
    let second_replay: ManagedWriteResponse = serde_json::from_slice(
        &to_bytes(second_replay.into_body(), 16 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(second_replay.idempotent_replay);
    assert_eq!(
        app.clone()
            .oneshot(read("neutral-resource-2"))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        f.control
            .refresh(&f.db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    assert_eq!(fs::read(&source_head).unwrap(), original_source);
    assert_eq!(
        f.control
            .refresh(&f.db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    assert_eq!(fs::read(&source_head).unwrap(), original_source);
    assert!(
        f.control
            .check_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
    f.control
        .check_data_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let before_resources = f.db.test_object_security_resources().unwrap();
    for _ in 0..64 {
        f.control
            .check_data_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
            .unwrap();
    }
    let after_resources = f.db.test_object_security_resources().unwrap();
    assert_eq!(after_resources.device_io, before_resources.device_io);
    assert_eq!(
        after_resources.retained_memory,
        before_resources.retained_memory
    );
    assert_eq!(
        app.clone()
            .oneshot(read("resource"))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        app.clone()
            .oneshot(read("neutral-resource"))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let replay = app.oneshot(make_request()).await.unwrap();
    assert_eq!(replay.status(), StatusCode::CREATED);
    let receipt: ManagedWriteResponse =
        serde_json::from_slice(&to_bytes(replay.into_body(), 16 * 1024).await.unwrap()).unwrap();
    assert!(receipt.idempotent_replay);

    let saved_head = source_head.with_extension("saved");
    fs::rename(&source_head, &saved_head).unwrap();
    assert_eq!(
        f.control
            .refresh(&f.db, &AtomicBool::new(false))
            .unwrap()
            .failed,
        1
    );
    assert!(
        f.control
            .check_data_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
    fs::rename(&saved_head, &source_head).unwrap();
    assert_eq!(
        f.control
            .refresh(&f.db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    assert_eq!(fs::read(&source_head).unwrap(), original_source);
    f.control
        .check_data_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();

    let target = ObjectLabelTarget {
        kind: ObjectKind::Resource,
        id: "neutral-resource".into(),
    };
    let labels =
        f.db.current_object_labels(&label_admin(), &target, 30_000)
            .unwrap();
    let current = labels.labels(&f.db).unwrap();
    let mut metadata = current.metadata.clone();
    metadata.denied = true;
    let update = ObjectLabelUpdateRequest {
        target,
        expected_object_version: 1,
        expected_object_commit: current.object_commit,
        expected_revision: Some(current.revision),
        metadata,
        deadline_ms: 30_000,
    };
    drop(labels);
    f.db.update_object_labels(&label_admin(), "neutral-revoke", &update)
        .unwrap();
    assert!(
        f.control
            .check_data_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
}

#[tokio::test]
async fn publisher_advances_real_neutral_prefix_before_succession_limit() {
    let f = fixture();
    activate_creation_policy(&f);
    let writer = ApiKeys::parse(
        "resource-writer=tenant-a|subject=creator|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
    )
    .unwrap();
    let app = router_with_runtime_security(
        f.db.clone(),
        writer.authorizer(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    );
    let source_head = fs::read_dir(f.root.path().join("source"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap()
        .join("HEAD");
    let original_source = fs::read(&source_head).unwrap();
    for i in 0..64 {
        let id = format!("neutral-prefix-{i}");
        let request = Request::builder()
            .method("POST")
            .uri("/v1/resources")
            .header("authorization", "Bearer resource-writer")
            .header("content-type", "application/json")
            .header("idempotency-key", id.as_str())
            .header(PURPOSE_HEADER, "research")
            .header(WORKSPACE_HEADER, "space-a")
            .body(Body::from(
                serde_json::json!({
                    "id":id,
                    "payload":{"kind":"resource","iri":format!("urn:neutral-prefix-{i}"),"scope":"test"}
                })
                .to_string(),
            ))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(request).await.unwrap().status(),
            StatusCode::CREATED,
            "first create {i}"
        );
        let report = f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
        assert_eq!((report.current, report.failed), (1, 0), "refresh {i}");
        if i < 63 {
            assert_eq!(report.activation_attempts, 0, "prefix step {i}");
            assert_eq!(fs::read(&source_head).unwrap(), original_source);
        } else {
            assert_eq!(report.activation_attempts, 1);
            assert_ne!(fs::read(&source_head).unwrap(), original_source);
        }
    }
    f.control
        .check_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();
}

#[tokio::test]
async fn staged_neutral_commit_excludes_background_source_publication() {
    let f = fixture();
    activate_creation_policy(&f);
    let writer = ApiKeys::parse(
        "resource-writer=tenant-a|subject=creator|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
    )
    .unwrap();
    let app = router_with_runtime_security(
        f.db.clone(),
        writer.authorizer(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    );
    let request = |i: usize| {
        let id = format!("neutral-race-{i}");
        Request::builder()
            .method("POST")
            .uri("/v1/resources")
            .header("authorization", "Bearer resource-writer")
            .header("content-type", "application/json")
            .header("idempotency-key", id.as_str())
            .header(PURPOSE_HEADER, "research")
            .header(WORKSPACE_HEADER, "space-a")
            .body(Body::from(
                serde_json::json!({
                    "id":id,
                    "payload":{"kind":"resource","iri":format!("urn:neutral-race-{i}"),"scope":"test"}
                })
                .to_string(),
            ))
            .unwrap()
    };
    for i in 0..64 {
        refresh_source_receipt(&f);
        assert_eq!(
            app.clone().oneshot(request(i)).await.unwrap().status(),
            StatusCode::CREATED
        );
    }
    let source_head = fs::read_dir(f.root.path().join("source"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap()
        .join("HEAD");
    let original_source = fs::read(&source_head).unwrap();
    let (entered, release) = f.db.arm_neutral_extension_staged_pause();
    let write_app = app.clone();
    let write = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(write_app.oneshot(request(64)))
            .unwrap()
    });
    entered.recv_timeout(Duration::from_secs(30)).unwrap();
    assert_eq!(f.control.test_neutral_proof_counts("tenant-a"), (1, 1));
    let report = f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    assert_eq!((report.current, report.failed), (0, 1));
    assert_eq!(report.activation_attempts, 0);
    assert_eq!(fs::read(&source_head).unwrap(), original_source);
    release.send(()).unwrap();
    assert_eq!(write.join().unwrap().status(), StatusCode::CREATED);
    assert_eq!(f.control.test_neutral_proof_counts("tenant-a"), (1, 0));
    assert_eq!(
        app.clone().oneshot(request(64)).await.unwrap().status(),
        StatusCode::CREATED
    );
    let report = f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    assert_eq!(
        (report.current, report.failed, report.activation_attempts),
        (1, 0, 1)
    );
    assert_ne!(fs::read(&source_head).unwrap(), original_source);
}

#[tokio::test]
async fn post_wal_neutral_confirmation_failure_fences_the_durable_commit() {
    let f = fixture();
    activate_creation_policy(&f);
    let writer = ApiKeys::parse(
        "resource-writer=tenant-a|subject=creator|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
    )
    .unwrap();
    let app = router_with_runtime_security(
        f.db.clone(),
        writer.authorizer(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    );
    let request = Request::builder()
        .method("POST")
        .uri("/v1/resources")
        .header("authorization", "Bearer resource-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", "neutral-confirm-failure")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .body(Body::from(
            serde_json::json!({
                "id":"neutral-confirm-failure",
                "payload":{"kind":"resource","iri":"urn:neutral-confirm-failure","scope":"test"}
            })
            .to_string(),
        ))
        .unwrap();
    let source_head = fs::read_dir(f.root.path().join("source"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap()
        .join("HEAD");
    let saved = source_head.with_extension("saved");
    let (entered, release) = f.db.arm_neutral_extension_committed_pause();
    let write = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(app.oneshot(request))
            .unwrap()
    });
    entered.recv_timeout(Duration::from_secs(30)).unwrap();
    assert_eq!(f.control.test_neutral_proof_counts("tenant-a"), (0, 1));
    assert_eq!(
        f.db.resource("tenant-a", "neutral-confirm-failure", None)
            .unwrap()
            .version,
        1
    );
    fs::rename(&source_head, &saved).unwrap();
    assert!(
        f.control
            .current_source()
            .unwrap()
            .refresh_tenant("tenant-a", &mut f.control.operation_budget())
            .is_err()
    );
    release.send(()).unwrap();
    let response = write.join().unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let error: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 16 * 1024).await.unwrap()).unwrap();
    assert_eq!(error["code"], "OBJECT_SECURITY_NEUTRAL_CONFIRM");
    assert!(!f.db.is_ready());
    assert_eq!(f.control.test_neutral_proof_counts("tenant-a"), (0, 0));
    assert_eq!(
        f.db.resource("tenant-a", "neutral-confirm-failure", None)
            .unwrap()
            .version,
        1
    );
}

#[tokio::test]
async fn real_513_synchronous_creates_remain_available_and_publish_governed_history() {
    let f = fixture();
    activate_creation_policy(&f);
    let writer = ApiKeys::parse(
        "resource-writer=tenant-a|subject=creator|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
    )
    .unwrap();
    let app = router_with_runtime_security(
        f.db.clone(),
        writer.authorizer(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    );
    let source_head = fs::read_dir(f.root.path().join("source"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap()
        .join("HEAD");
    let original_source = fs::read(&source_head).unwrap();
    for i in 0..513 {
        refresh_source_receipt(&f);
        let id = format!("neutral-long-{i}");
        let request = Request::builder()
            .method("POST")
            .uri("/v1/resources")
            .header("authorization", "Bearer resource-writer")
            .header("content-type", "application/json")
            .header("idempotency-key", id.as_str())
            .header(PURPOSE_HEADER, "research")
            .header(WORKSPACE_HEADER, "space-a")
            .body(Body::from(
                serde_json::json!({
                    "id":id,
                    "payload":{"kind":"resource","iri":format!("urn:neutral-long-{i}"),"scope":"test"}
                })
                .to_string(),
            ))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(request).await.unwrap().status(),
            StatusCode::CREATED,
            "create {i}"
        );
        assert_eq!(f.control.test_neutral_proof_counts("tenant-a"), (1, 0));
    }
    assert_eq!(fs::read(&source_head).unwrap(), original_source);
    f.control
        .check_data_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let report = f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    assert_eq!(
        (report.current, report.failed, report.activation_attempts),
        (1, 0, 1)
    );
    assert_ne!(fs::read(&source_head).unwrap(), original_source);
    f.control
        .check_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();
}

#[tokio::test]
async fn authenticated_first_create_commits_business_and_default_labels_once() {
    let f = fixture();
    activate_creation_policy(&f);
    let writer = ApiKeys::parse(
        "resource-writer=tenant-a|subject=creator|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
    )
    .unwrap();
    let app = router_with_runtime_security(
        f.db.clone(),
        writer.authorizer(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    );
    let before = f.db.metrics().unwrap().commit_seq;
    let body = serde_json::json!({
        "id":"new-resource",
        "payload":{"kind":"resource","iri":"urn:new-resource","scope":"test"},
        "attributes":{"owner":"attacker","classification":"public","source":"request"}
    })
    .to_string();
    let request = Request::builder()
        .method("POST")
        .uri("/v1/resources")
        .header("authorization", "Bearer resource-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", "first-labeled-resource")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .body(Body::from(body.clone()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let receipt: ManagedWriteResponse =
        serde_json::from_slice(&to_bytes(response.into_body(), 16 * 1024).await.unwrap()).unwrap();
    assert_eq!(receipt.commit_seq, before + 1);
    assert_eq!(f.db.metrics().unwrap().commit_seq, receipt.commit_seq);
    let replay = || {
        Request::builder()
            .method("POST")
            .uri("/v1/resources")
            .header("authorization", "Bearer resource-writer")
            .header("content-type", "application/json")
            .header("idempotency-key", "first-labeled-resource")
            .header(PURPOSE_HEADER, "research")
            .header(WORKSPACE_HEADER, "space-a")
            .body(Body::from(body.clone()))
            .unwrap()
    };
    let immediate = app.clone().oneshot(replay()).await.unwrap();
    assert_eq!(immediate.status(), StatusCode::CREATED);
    let immediate: ManagedWriteResponse =
        serde_json::from_slice(&to_bytes(immediate.into_body(), 16 * 1024).await.unwrap()).unwrap();
    assert!(immediate.idempotent_replay);
    assert_eq!(immediate.commit_seq, receipt.commit_seq);
    f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    let response = app.oneshot(replay()).await.unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let replay: ManagedWriteResponse =
        serde_json::from_slice(&to_bytes(response.into_body(), 16 * 1024).await.unwrap()).unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, receipt.commit_seq);
    assert_eq!(f.db.metrics().unwrap().commit_seq, receipt.commit_seq);
    let principal = label_admin();
    let target = ObjectLabelTarget {
        kind: ObjectKind::Resource,
        id: "new-resource".into(),
    };
    let label =
        f.db.current_object_labels(&principal, &target, 30_000)
            .unwrap();
    let value = label.labels(&f.db).unwrap();
    assert_eq!(value.commit_seq, receipt.commit_seq);
    assert_eq!(value.object_commit, receipt.commit_seq);
    assert_eq!(value.metadata.owner.as_deref(), Some("creator"));
    assert_eq!(value.metadata.workspace.as_deref(), Some("space-a"));
    assert_eq!(value.metadata.classification.as_deref(), Some("internal"));
    assert_eq!(value.metadata.source.as_deref(), Some("tenant-config"));
    assert_eq!(
        value.metadata.labels.get("review").map(String::as_str),
        Some("pending")
    );
    let events = f.db.outbox("tenant-a", before, 1).unwrap();
    assert_eq!(events.len(), 2);
    assert!(
        events
            .iter()
            .all(|event| event.commit_seq == receipt.commit_seq)
    );
    let backup = f.root.path().join("first-labeled-backup");
    f.db.backup(&backup).unwrap();
    let directory = f.root.path().join("db");
    drop(label);
    drop(f.control);
    drop(f.db);
    let reopened = Database::open(DatabaseConfig::new(&directory)).unwrap();
    assert_eq!(reopened.metrics().unwrap().commit_seq, receipt.commit_seq);
    let label = reopened
        .current_object_labels(&principal, &target, 30_000)
        .unwrap();
    assert_eq!(
        label.labels(&reopened).unwrap().metadata.owner.as_deref(),
        Some("creator")
    );
    let events = reopened.outbox("tenant-a", before, 1).unwrap();
    assert_eq!(events.len(), 2);
    assert!(reopened.verify().unwrap().security_labels_checked >= 1);
    reopened.checkpoint().unwrap();
    drop(label);
    drop(reopened);
    let checkpointed = Database::open(DatabaseConfig::new(&directory)).unwrap();
    let label = checkpointed
        .current_object_labels(&principal, &target, 30_000)
        .unwrap();
    assert_eq!(
        label.labels(&checkpointed).unwrap().object_commit,
        receipt.commit_seq
    );
    assert_eq!(checkpointed.outbox("tenant-a", before, 1).unwrap().len(), 2);
    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    let labels = restored
        .current_object_labels(&principal, &target, 30_000)
        .unwrap();
    assert_eq!(
        labels.labels(&restored).unwrap().object_commit,
        receipt.commit_seq
    );
    assert_eq!(restored.outbox("tenant-a", before, 1).unwrap().len(), 2);
}

#[tokio::test]
async fn authenticated_first_create_covers_entity_artifact_and_chunk() {
    for (id, kind, payload) in [
        (
            "new-entity",
            ObjectKind::Entity,
            serde_json::json!({"kind":"entity","canonical_id":"urn:new-entity","entity_type":"test","state":"active"}),
        ),
        (
            "new-artifact",
            ObjectKind::Artifact,
            serde_json::json!({"kind":"artifact","uri":"urn:new-artifact","content_digest":format!("sha256:{}", "cd".repeat(32)),"mime_type":"text/plain"}),
        ),
        (
            "new-chunk",
            ObjectKind::Chunk,
            serde_json::json!({"kind":"chunk","artifact_id":"artifact","locator":"line:2","text":"new chunk"}),
        ),
    ] {
        let f = fixture();
        activate_creation_policy(&f);
        let writer = ApiKeys::parse(
            "resource-writer=tenant-a|subject=creator|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
        )
        .unwrap();
        let app = router_with_runtime_security(
            f.db.clone(),
            writer.authorizer(),
            2 * 1024 * 1024,
            RouterRuntimeSecurity {
                object_security: Some(f.control.clone()),
                ..Default::default()
            },
        );
        let before = f.db.metrics().unwrap().commit_seq;
        let request = Request::builder()
            .method("POST")
            .uri("/v1/resources")
            .header("authorization", "Bearer resource-writer")
            .header("content-type", "application/json")
            .header("idempotency-key", format!("first-{id}"))
            .header(PURPOSE_HEADER, "research")
            .header(WORKSPACE_HEADER, "space-a")
            .body(Body::from(
                serde_json::json!({"id":id,"payload":payload}).to_string(),
            ))
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED, "{id}");
        let receipt: ManagedWriteResponse =
            serde_json::from_slice(&to_bytes(response.into_body(), 16 * 1024).await.unwrap())
                .unwrap();
        assert_eq!(receipt.commit_seq, before + 1);
        let label =
            f.db.current_object_labels(
                &label_admin(),
                &ObjectLabelTarget {
                    kind,
                    id: id.into(),
                },
                30_000,
            )
            .unwrap();
        assert_eq!(
            label.labels(&f.db).unwrap().object_commit,
            receipt.commit_seq
        );
        assert_eq!(
            label.labels(&f.db).unwrap().metadata.owner.as_deref(),
            Some("creator")
        );
        assert_eq!(f.db.outbox("tenant-a", before, 1).unwrap().len(), 2);
    }
}
