use super::*;

const PLAN: &str = "/v1/retention/reclamation-plan";
const RECLAIM: &str = "/v1/retention/reclaim";
const DISCARD: &str = "/v1/retention/discard-failed";

fn post(uri: &str, credential: &str, body: impl Into<Body>) -> Request<Body> {
    let mut request = super::write::post(uri, credential, "terminal-http", body);
    if uri.starts_with(PLAN) {
        request.headers_mut().remove("idempotency-key");
    }
    request
}

#[tokio::test]
async fn three_public_lifecycle_routes_reach_strict_contract_instead_of_not_found() {
    let (_root, db) = fixture(0);
    let app = app(db);
    let mut statuses = Vec::new();
    for path in [PLAN, RECLAIM, DISCARD] {
        statuses.push(
            app.clone()
                .oneshot(post(path, "owner-key", "{}"))
                .await
                .unwrap()
                .status(),
        );
    }
    assert_eq!(statuses, [StatusCode::BAD_REQUEST; 3]);
}
