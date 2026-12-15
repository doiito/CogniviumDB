use super::*;

#[tokio::test]
async fn encrypted_http_switch_authorization_precedes_strict_input_and_cas_errors_refund_bounded_diagnostics()
 {
    let _physical = physical();
    let f = Fixture::new(true, None, false);
    let router = app(&f);
    let io = f.db.resources.resource_governor.device_io();
    let before = io.snapshot().unwrap();
    for suffix in ["activate", "rollback"] {
        let path = format!("/v1/retention/generations/not-a-number/{suffix}");
        for token in ["wrong-key", "read-only-key", "tenant-admin"] {
            let response = router
                .clone()
                .oneshot(post(&path, token, "bad key", "{"))
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                if token == "wrong-key" {
                    StatusCode::UNAUTHORIZED
                } else {
                    StatusCode::FORBIDDEN
                }
            );
            drop(response);
        }
        let path = format!("/v1/retention/generations/1/{suffix}");
        for body in [
            "{}",
            r#"{"expected_active":null,"generation":1}"#,
            r#"{"expected_active":null,"expected_active":2}"#,
            r#"{"expected_active":-1}"#,
            r#"{"expected_active":"2"}"#,
            r#"{"expected_active":null,"limits":{"deadline_ms":1,"deadline_ms":2}}"#,
        ] {
            assert_eq!(
                send(&router, &path, "strict-switch", body).await.status(),
                StatusCode::BAD_REQUEST,
                "{path} {body}"
            );
        }
        for path in [
            format!("/v1/retention/generations/0/{suffix}"),
            format!("/v1/retention/generations/1/{suffix}?hidden=true"),
        ] {
            assert_eq!(
                send(&router, &path, "strict-switch", r#"{"expected_active":2}"#)
                    .await
                    .status(),
                StatusCode::BAD_REQUEST
            );
        }
        let mut duplicate = post(
            &path,
            "retention-admin",
            "strict-switch",
            r#"{"expected_active":2}"#,
        );
        duplicate
            .headers_mut()
            .append("idempotency-key", "duplicate".parse().unwrap());
        assert_eq!(
            router.clone().oneshot(duplicate).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
        let mut wrong_type = post(&path, "retention-admin", "strict-switch", "{}");
        wrong_type
            .headers_mut()
            .insert("content-type", "text/plain".parse().unwrap());
        assert_eq!(
            router.clone().oneshot(wrong_type).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
        let response = send(&router, &path, "stale-switch", r#"{"expected_active":99}"#).await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_eq!(response.headers()["cache-control"], "no-store");
        let length: usize = response.headers()["content-length"]
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
        assert_eq!(bytes.len(), length);
        assert!(f.db.resources.retention_control_memory.usage().used > 0);
        let error: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(error["details"], serde_json::json!({}));
        assert_eq!(
            error["message"],
            "retention switch did not return a receipt; recover using the original key and request"
        );
        drop(bytes);
        assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
    }
    assert_eq!(io.snapshot().unwrap(), before);
    assert_eq!(f.db.commit_seq().unwrap(), f.head);
    f.db.ready().unwrap();
}
