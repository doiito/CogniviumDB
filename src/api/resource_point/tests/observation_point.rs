//! Exercise the real router, identity provider, authority and owned response body.
use super::*;
use crate::model::{Observation, ObservationInput};

const TEXT: &str = "review-only-observation-<script>untrusted()</script>";

fn observation_identity() -> SharedAuthorizer {
    ApiKeys::parse("http-reader-key=tenant-a|subject=reader|allow=knowledge.read+resource.read|workspaces=space-a|purposes=research|resources=knowledge+resource|policy_generation=7,http-knowledge-only-key=tenant-a|subject=reader|allow=knowledge.read|policy_generation=7,http-resource-only-key=tenant-a|subject=reader|allow=resource.read|policy_generation=7,http-foreign-key=tenant-b|subject=reader|allow=knowledge.read+resource.read|policy_generation=7")
        .unwrap().authorizer()
}

fn observation_fixture() -> (Fixture, String, String) {
    let mut labeled = String::new();
    let mut unlabeled = String::new();
    let mut f = fixture_with_pre_anchor(|db| {
        for label in [true, false] {
            let key = if label {
                "review-labeled"
            } else {
                "review-unlabeled"
            };
            let input: ObservationInput = serde_json::from_value(serde_json::json!({
                "subject":format!("entity:{key}"),"predicate":"state",
                "object":{"type":"string","value":"pending"},"confidence":0.7,
                "text":TEXT,"evidence":{"artifact_uri":format!("urn:{key}"),
                "content_hash":format!("sha256:{key}"),"locator":"line:1","trust":0.99}
            }))
            .unwrap();
            let written = db.ingest("tenant-a", key, input).unwrap();
            let id = written.external_observation_id;
            if !label {
                unlabeled = id;
                continue;
            }
            let principal = ObjectLabelPrincipal::bootstrap(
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
            .unwrap();
            db.update_object_labels(
                &principal,
                "label-review-observation",
                &ObjectLabelUpdateRequest {
                    target: ObjectLabelTarget {
                        kind: ObjectKind::Observation,
                        id: id.clone(),
                    },
                    expected_object_version: written.commit_seq,
                    expected_object_commit: written.commit_seq,
                    expected_revision: None,
                    metadata: ObjectLabelMetadata {
                        workspace: Some("space-a".into()),
                        owner: Some("reader".into()),
                        classification: Some("private".into()),
                        source: Some("fixture".into()),
                        labels: BTreeMap::new(),
                        denied: false,
                    },
                    deadline_ms: 30_000,
                },
            )
            .unwrap();
            labeled = id;
        }
    });
    f.identity = Arc::new(ReloadableAuthorizer::new(observation_identity()).unwrap());
    (f, labeled, unlabeled)
}

fn point_path(id: &str) -> String {
    format!("/v1/knowledge/observations/{id}")
}

#[tokio::test]
async fn observation_actual_route_returns_owned_current_object_with_no_store_and_exact_length() {
    let (f, id, _) = observation_fixture();
    let head = f.db.metrics().unwrap().commit_seq;
    let response = app(&f).oneshot(request(&point_path(&id))).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
    assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
    let length: usize = response.headers()[CONTENT_LENGTH]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    let bytes = to_bytes(response.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(bytes.len(), length);
    let value: Observation = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value.id, id);
    assert_eq!(value.tenant_id, "tenant-a");
    assert_eq!(value.input.text, TEXT);
    assert!(value.commit_seq > 0);
    assert_eq!(f.db.metrics().unwrap().commit_seq, head);
    drop(bytes);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[tokio::test]
async fn observation_actual_route_requires_both_capabilities_labels_and_original_scope() {
    let (f, id, unlabeled) = observation_fixture();
    for key in [
        "http-knowledge-only-key",
        "http-resource-only-key",
        "http-foreign-key",
    ] {
        let mut req = request(&point_path(&id));
        req.headers_mut().insert(
            "authorization",
            HeaderValue::from_str(&format!("Bearer {key}")).unwrap(),
        );
        let response = app(&f).oneshot(req).await.unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{key}");
    }
    for denied in [unlabeled.as_str(), "absent-observation"] {
        let response = app(&f).oneshot(request(&point_path(denied))).await.unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
        assert!(!String::from_utf8_lossy(&bytes).contains(TEXT));
    }
    for (header, value) in [
        (PURPOSE_HEADER, "unapproved"),
        (WORKSPACE_HEADER, "foreign"),
    ] {
        let mut req = request(&point_path(&id));
        req.headers_mut()
            .insert(header, HeaderValue::from_static(value));
        assert_eq!(
            app(&f).oneshot(req).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[tokio::test]
async fn observation_actual_route_has_no_legacy_fallback_or_partial_field_release() {
    let (f, id, _) = observation_fixture();
    let legacy = router_with_authorizer(f.db.clone(), f.identity.clone(), 2 * 1024 * 1024);
    assert_eq!(
        legacy
            .oneshot(request(&point_path(&id)))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    publish(&f, "allow", false);
    assert_eq!(
        app(&f)
            .oneshot(request(&point_path(&id)))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

struct NeverPoll;
impl Stream for NeverPoll {
    type Item = Result<bytes::Bytes, std::io::Error>;
    fn poll_next(
        self: Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        panic!("Observation GET must never read request body");
    }
}

#[tokio::test]
async fn observation_authentication_precedes_query_rejection_and_body_is_never_polled() {
    let (f, id, _) = observation_fixture();
    for (key, suffix, expected) in [
        ("unknown", "?snapshot_seq=bad", StatusCode::UNAUTHORIZED),
        (
            "http-resource-only-key",
            "?snapshot_seq=bad",
            StatusCode::FORBIDDEN,
        ),
        (
            "http-reader-key",
            "?snapshot_seq=1",
            StatusCode::BAD_REQUEST,
        ),
        ("http-reader-key", "?unknown=1", StatusCode::BAD_REQUEST),
        ("http-reader-key", "", StatusCode::OK),
    ] {
        let req = Request::builder()
            .uri(format!("{}{suffix}", point_path(&id)))
            .header("authorization", format!("Bearer {key}"))
            .header(PURPOSE_HEADER, "research")
            .header(WORKSPACE_HEADER, "space-a")
            .body(Body::from_stream(NeverPoll))
            .unwrap();
        let response = app(&f).oneshot(req).await.unwrap();
        assert_eq!(response.status(), expected);
        drop(response);
        assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
    }
}

#[tokio::test]
async fn observation_response_cancellation_and_cloned_frame_keep_and_release_the_same_owner() {
    let (f, id, _) = observation_fixture();
    let response = app(&f).oneshot(request(&point_path(&id))).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(f.db.metrics().unwrap().query_result_memory.used > 0);
    drop(response);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
    let response = app(&f).oneshot(request(&point_path(&id))).await.unwrap();
    let mut stream = response.into_body().into_data_stream();
    let bytes = std::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx))
        .await
        .unwrap()
        .unwrap();
    let copy = bytes.clone();
    drop(bytes);
    drop(stream);
    assert!(f.db.metrics().unwrap().query_result_memory.used > 0);
    drop(copy);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[tokio::test]
async fn observation_encoding_rechecks_actual_identity_after_same_snapshot_recovery() {
    let (f, id, _) = observation_fixture();
    let identity = f.identity.clone();
    Database::set_observation_encode_hook(Box::new(move |_| {
        assert!(identity.mark_unavailable());
        assert!(identity.recover_same_snapshot());
    }));
    let response = app(&f).oneshot(request(&point_path(&id))).await.unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert!(!String::from_utf8_lossy(&bytes).contains(TEXT));
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[tokio::test]
async fn observation_first_frame_rechecks_identity_control_and_current_policy() {
    for change in 0..3 {
        let (f, id, _) = observation_fixture();
        let response = app(&f).oneshot(request(&point_path(&id))).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        match change {
            0 => {
                assert!(f.identity.mark_unavailable());
                assert!(f.identity.recover_same_snapshot());
            }
            1 => {
                f.control.invalidate();
                assert_eq!(
                    f.control
                        .refresh(&f.db, &AtomicBool::new(false))
                        .unwrap()
                        .current,
                    1
                );
            }
            _ => publish(&f, "deny", true),
        }
        let mut stream = response.into_body().into_data_stream();
        assert!(matches!(
            std::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await,
            Some(Err(_))
        ));
        assert!(
            std::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx))
                .await
                .is_none()
        );
        drop(stream);
        assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
    }
}

#[tokio::test]
async fn observation_readiness_is_required_before_response_and_first_frame() {
    let (f, id, _) = observation_fixture();
    let gate = Arc::new(AtomicBool::new(false));
    let app = router_with_runtime_security(
        f.db.clone(),
        f.identity.clone(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            readiness: Some(gate.clone()),
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    );
    assert_eq!(
        app.clone()
            .oneshot(request(&point_path(&id)))
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    gate.store(true, Ordering::Release);
    let response = app.oneshot(request(&point_path(&id))).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    gate.store(false, Ordering::Release);
    assert!(
        to_bytes(response.into_body(), 2 * 1024 * 1024)
            .await
            .is_err()
    );
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[tokio::test]
async fn observation_original_pre_coarse_identity_fence_is_preserved() {
    let (f, id, _) = observation_fixture();
    let authorizer = Arc::new(super::races::RecoverDuringCoarse {
        inner: f.identity.clone(),
        armed: AtomicBool::new(true),
    });
    let app = router_with_runtime_security(
        f.db.clone(),
        authorizer,
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    );
    assert_eq!(
        app.oneshot(request(&point_path(&id)))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[tokio::test]
async fn observation_tls_requires_original_server_session_and_fences_same_config_recovery() {
    use cognivium_transport_tls::TransportSession;
    let (f, id, _) = observation_fixture();
    let tls = super::transport::tls();
    let app = router_with_runtime_security(
        f.db.clone(),
        f.identity.clone(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            transport: Some(tls.clone()),
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    );
    assert_eq!(
        app.clone()
            .oneshot(request(&point_path(&id)))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let mut req = request(&point_path(&id));
    req.extensions_mut()
        .insert(TransportSession::server_authenticated(1));
    let response = app.oneshot(req).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(tls.mark_unavailable());
    assert!(tls.recover_same_snapshot(&[1; 32]));
    assert!(
        to_bytes(response.into_body(), 2 * 1024 * 1024)
            .await
            .is_err()
    );
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[tokio::test]
async fn observation_source_floor_failure_and_same_head_recovery_cannot_revive_body() {
    let (f, id, _) = observation_fixture();
    let response = app(&f).oneshot(request(&point_path(&id))).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let head = fs::read_dir(f.root.path().join("source"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap()
        .join("HEAD");
    let saved = head.with_extension("saved");
    let original = fs::read(&head).unwrap();
    fs::rename(&head, &saved).unwrap();
    assert_eq!(
        f.control
            .refresh(&f.db, &AtomicBool::new(false))
            .unwrap()
            .failed,
        1
    );
    fs::rename(&saved, &head).unwrap();
    assert_eq!(
        f.control
            .refresh(&f.db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    assert_eq!(fs::read(&head).unwrap(), original);
    assert!(
        to_bytes(response.into_body(), 2 * 1024 * 1024)
            .await
            .is_err()
    );
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
    let fresh = app(&f).oneshot(request(&point_path(&id))).await.unwrap();
    assert_eq!(fresh.status(), StatusCode::OK);
}

#[tokio::test]
async fn observation_actual_credential_expiry_before_first_frame_never_releases_encoded_data() {
    let (f, id, _) = observation_fixture();
    let expiry = u64::try_from(crate::engine::now_millis()).unwrap() + 10_000;
    let keys = ApiKeys::parse(&format!("http-reader-key=tenant-a|subject=reader|allow=knowledge.read+resource.read|workspaces=space-a|purposes=research|policy_generation=7|expires_at_ms={expiry}")).unwrap();
    let app = router_with_runtime_security(
        f.db.clone(),
        keys.authorizer(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    );
    let response = app.oneshot(request(&point_path(&id))).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let remaining = expiry.saturating_sub(u64::try_from(crate::engine::now_millis()).unwrap());
    tokio::time::sleep(Duration::from_millis(remaining + 10)).await;
    assert!(
        to_bytes(response.into_body(), 2 * 1024 * 1024)
            .await
            .is_err()
    );
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}
