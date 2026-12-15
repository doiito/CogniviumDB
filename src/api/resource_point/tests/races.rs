use super::*;

#[tokio::test]
async fn actual_policy_revocation_after_encoding_cannot_publish_response_data() {
    let f = fixture();
    let control = f.control.clone();
    let path = f.root.path().join("encoded-deny.json");
    Database::set_resource_encode_hook(Box::new(move |db| {
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    private(&path, policy(2, "deny", true));
                    control
                        .publish_policy_file(
                            db,
                            "tenant-a",
                            &path,
                            ObjectPolicyFilePublishOptions {
                                expected_generation: Some(1),
                                idempotency_key: "encode-deny",
                                bootstrap: false,
                            },
                            &mut control.operation_budget(),
                        )
                        .unwrap();
                    assert_eq!(
                        control
                            .refresh(db, &AtomicBool::new(false))
                            .unwrap()
                            .current,
                        1
                    );
                })
                .join()
                .unwrap()
        });
    }));
    let response = app(&f)
        .oneshot(request("/v1/resources/resource"))
        .await
        .unwrap();
    assert_ne!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert!(!String::from_utf8_lossy(&bytes).contains("urn:protected-resource"));
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[tokio::test]
async fn response_body_checks_identity_recovery_controller_recovery_and_native_revoke() {
    for change in 0..3 {
        let f = fixture();
        let response = app(&f)
            .oneshot(request("/v1/resources/chunk"))
            .await
            .unwrap();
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
        let first = std::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await;
        assert!(matches!(first, Some(Err(_))));
        let next = std::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await;
        assert!(next.is_none());
        drop(stream);
        assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
    }
}

#[derive(Debug)]
pub(super) struct RecoverDuringCoarse {
    pub(super) inner: Arc<ReloadableAuthorizer>,
    pub(super) armed: AtomicBool,
}
impl AuthorizationProvider for RecoverDuringCoarse {
    fn policy_generation(&self) -> u64 {
        self.inner.policy_generation()
    }
    fn query_identity_epoch(&self) -> Option<[u8; 32]> {
        self.inner.query_identity_epoch()
    }
    fn authorize(
        &self,
        credential: &[u8],
        context: &RequestSecurityContext,
        now: u64,
    ) -> Result<AuthorizedPrincipal, AuthorizationDenial> {
        let principal = self.inner.authorize(credential, context, now)?;
        if self.armed.swap(false, Ordering::AcqRel) {
            assert!(self.inner.mark_unavailable());
            assert!(self.inner.recover_same_snapshot());
        }
        Ok(principal)
    }
}
#[tokio::test]
async fn original_pre_coarse_identity_receipt_prevents_reissuing_after_hidden_recovery() {
    let f = fixture();
    let authorizer = Arc::new(RecoverDuringCoarse {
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
    let response = app
        .oneshot(request("/v1/resources/resource"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[tokio::test]
async fn readiness_cannot_be_overridden_by_healthy_policy_before_or_after_response() {
    let f = fixture();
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
            .oneshot(request("/v1/resources/resource"))
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    gate.store(true, Ordering::Release);
    let response = app
        .oneshot(request("/v1/resources/resource"))
        .await
        .unwrap();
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
async fn body_retains_original_floor_failure_epoch_after_actual_same_head_recovery() {
    let f = fixture();
    let response = app(&f)
        .oneshot(request("/v1/resources/resource"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let head = fs::read_dir(f.root.path().join("source"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.is_dir())
        .unwrap()
        .join("HEAD");
    let original = fs::read(&head).unwrap();
    let saved = head.with_extension("saved");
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
}

#[tokio::test]
async fn uniform_pre_query_errors_are_preserved_for_invalid_credentials_and_context() {
    let f = fixture();
    for credential in [None, Some("Bearer unknown-http-key")] {
        let mut request = request("/v1/resources/resource?snapshot_seq=not-a-number");
        request.headers_mut().remove("authorization");
        if let Some(value) = credential {
            request
                .headers_mut()
                .insert("authorization", HeaderValue::from_static(value));
        }
        request
            .headers_mut()
            .append(WORKSPACE_HEADER, HeaderValue::from_static("duplicate"));
        let response = app(&f).oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert!(response.headers().contains_key("www-authenticate"));
    }
}

#[tokio::test]
async fn actual_credential_expiry_before_first_frame_never_sends_preencoded_bytes() {
    let f = fixture();
    let expiry = u64::try_from(crate::engine::now_millis()).unwrap() + 10_000;
    let keys=ApiKeys::parse(&format!("http-reader-key=tenant-a|subject=reader|allow=resource.read|workspaces=space-a|purposes=research|policy_generation=7|expires_at_ms={expiry}")).unwrap();
    let app = router_with_runtime_security(
        f.db.clone(),
        keys.authorizer(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    );
    let response = app
        .oneshot(request("/v1/resources/resource"))
        .await
        .unwrap();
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
