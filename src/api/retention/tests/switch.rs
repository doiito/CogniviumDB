use super::write::{REGISTER, post};
use super::*;
use crate::engine::retention_control::tests::io_snapshot;

#[tokio::test]
async fn switch_routes_authorize_true_system_manage_before_any_untrusted_input() {
    let (_root, db) = fixture(0);
    let keys = format!(
        "{KEYS},manage-key=system|subject=http-switch-admin|allow=retention.manage,deny-manage=system|roles=owner|deny=retention.manage,other-manage=tenant-a|allow=retention.manage"
    );
    let app = router(db.clone(), ApiKeys::parse(&keys).unwrap(), 4096);
    let before = io_snapshot(&db);
    for action in ["activate", "rollback"] {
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
            "deny-manage",
            "other-manage",
        ] {
            let response = app
                .clone()
                .oneshot(post(
                    &format!("/v1/retention/generations/not-u64/{action}?tenant=system"),
                    credential,
                    "",
                    "x".repeat(8192),
                ))
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::FORBIDDEN,
                "{credential} {action}"
            );
            assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
        }
        let mut missing = post(
            &format!("/v1/retention/generations/1/{action}"),
            "owner-key",
            "key",
            "{}",
        );
        missing.headers_mut().remove("authorization");
        assert_eq!(
            app.clone().oneshot(missing).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            app.clone()
                .oneshot(post(
                    &format!("/v1/retention/generations/1/{action}?unknown=1"),
                    "manage-key",
                    "key",
                    "{}",
                ))
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(io_snapshot(&db), before);
    assert_eq!(memory(&db).usage().used, 0);
    assert_eq!(db.metrics().unwrap().commit_seq, 1);
}
