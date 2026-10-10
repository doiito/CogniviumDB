use super::*;
use crate::engine::retention_control::tests::io_snapshot;

const SCRUB: &str = "/v1/retention/generations/1/scrub";

fn post(uri: &str, credential: &str, body: impl Into<Body>) -> Request<Body> {
    let mut request = super::write::post(uri, credential, "unused", body);
    request.headers_mut().remove("idempotency-key");
    request
}

struct UnreadBody;
impl futures_core::Stream for UnreadBody {
    type Item = std::result::Result<bytes::Bytes, std::io::Error>;
    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        panic!("unauthorized scrub must not poll the request body");
    }
}

#[tokio::test]
async fn scrub_authorizes_true_system_manage_before_path_headers_query_or_body_poll() {
    let (_root, db) = fixture(0);
    let keys = format!(
        "{KEYS},deny-scrub=system|roles=owner|deny=retention.manage,other-scrub=tenant-a|allow=retention.manage"
    );
    let app = router(db.clone(), ApiKeys::parse(&keys).unwrap(), 4096);
    let before = io_snapshot(&db);
    for credential in [
        "legacy-key",
        "reader-key",
        "writer-key",
        "index-key",
        "operator-key",
        "replica-key",
        "read-key",
        "tenant-owner",
        "tenant-read",
        "deny-scrub",
        "other-scrub",
    ] {
        let request = post(
            "/v1/retention/generations/not-u64/scrub?tenant=system",
            credential,
            Body::from_stream(UnreadBody),
        );
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{credential}");
        assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
    }
    let mut request = post(SCRUB, "owner-key", Body::from_stream(UnreadBody));
    request.headers_mut().remove("authorization");
    assert_eq!(
        app.oneshot(request).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(io_snapshot(&db), before);
    assert_eq!(memory(&db).usage().used, 0);
}
