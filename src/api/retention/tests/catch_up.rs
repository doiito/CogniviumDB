use super::*;

#[tokio::test]
async fn seven_http_catch_up_routes_have_real_closed_request_admission() {
    let (_root, db) = fixture(0);
    let app = app(db);
    let mut observed = Vec::new();
    for (suffix, body) in [
        ("", r#"{"generation":0}"#),
        ("/status", r#"{"session":"invalid"}"#),
        ("/advance", r#"{"session":"invalid"}"#),
        ("/refresh", r#"{"session":"invalid"}"#),
        ("/cancel", r#"{"session":"invalid"}"#),
        (
            "/activate",
            r#"{"session":"invalid","expected_active":null}"#,
        ),
        ("/rollback", r#"{"session":"invalid","expected_active":2}"#),
    ] {
        let mut request = super::write::post(
            &format!("/v1/retention/catch-up{suffix}"),
            "owner-key",
            "closed-surface",
            body,
        );
        if !matches!(suffix, "/activate" | "/rollback") {
            request.headers_mut().remove("idempotency-key");
        }
        let status = app.clone().oneshot(request).await.unwrap().status();
        println!("CATCH_UP_SURFACE suffix={suffix:?} status={status}");
        observed.push(status);
    }
    assert_eq!(observed, vec![StatusCode::BAD_REQUEST; 7]);
}
