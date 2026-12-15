//! Real encrypted cold-switch routes using the existing wire contract.
use super::*;
mod admissions;
mod authorization;

const ACTIVATE: &str = "/v1/retention/generations/1/activate";
const ROLLBACK: &str = "/v1/retention/generations/1/rollback";

fn operations() -> [(&'static str, &'static str, &'static str); 3] {
    [
        (ACTIVATE, "http-first-active", r#"{"expected_active":null}"#),
        (
            "/v1/retention/generations/2/activate",
            "http-second-active",
            r#"{"expected_active":1}"#,
        ),
        (ROLLBACK, "http-rollback", r#"{"expected_active":2}"#),
    ]
}

#[tokio::test]
async fn encrypted_http_first_some_and_rollback_preserve_wire_body_ownership_and_reopen_replay() {
    let _physical = physical();
    for empty in [true, false] {
        let f = Fixture::new(empty, None, false);
        let router = app(&f);
        registered(&router).await;
        parsed(
            send(
                &router,
                BUILD,
                "http-first-ready",
                r#"{"deadline_ms":30000}"#,
            )
            .await,
            StatusCode::OK,
        )
        .await;
        let mut receipts = Vec::new();
        for (index, (path, key, body)) in operations().into_iter().enumerate() {
            if index == 1 {
                parsed(
                    send(&router, REGISTER, "http-second-register", REGISTER_BODY).await,
                    StatusCode::OK,
                )
                .await;
                parsed(
                    send(
                        &router,
                        "/v1/retention/generations/2/build",
                        "http-second-ready",
                        r#"{"deadline_ms":30000}"#,
                    )
                    .await,
                    StatusCode::OK,
                )
                .await;
            }
            let head = f.db.commit_seq().unwrap();
            let outputs = f.provider.outputs.load(Ordering::Relaxed);
            let response = send(&router, path, key, body).await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()["cache-control"], "private, no-store");
            assert_eq!(response.headers()["content-type"], "application/json");
            let length: usize = response.headers()["content-length"]
                .to_str()
                .unwrap()
                .parse()
                .unwrap();
            let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
            assert_eq!(bytes.len(), length);
            let clone = bytes.clone();
            let receipt: Value = serde_json::from_slice(&bytes).unwrap();
            drop(bytes);
            assert!(f.db.resources.retention_control_memory.usage().used > 0);
            drop(clone);
            assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
            assert_eq!(receipt["commit_seq"], head + 1);
            assert_eq!(receipt["state"], "active");
            assert_eq!(receipt["idempotent_replay"], false);
            assert_eq!(actual_subject(&f.db, head + 1), "http-retention-admin");
            assert_eq!(f.provider.outputs.load(Ordering::Relaxed), outputs);
            receipts.push(receipt);
        }
        let written =
            f.db.ingest("tenant", "after-http-switch", crate::engine::tests::input())
                .unwrap();
        let head = written.commit_seq;
        drop(router);
        drop(f.db);
        let db = Arc::new(EncryptedDatabase::open(f.config.clone(), f.runtime.clone()).unwrap());
        let router = encrypted_database_router(db.clone(), keys(), 128 * 1024);
        let outputs = f.provider.outputs.load(Ordering::Relaxed);
        f.provider.deny_outputs.store(true, Ordering::Relaxed);
        for ((path, key, body), mut expected) in operations().into_iter().zip(receipts) {
            expected["idempotent_replay"] = true.into();
            assert_eq!(
                parsed(send(&router, path, key, body).await, StatusCode::OK).await,
                expected
            );
        }
        assert_eq!(db.commit_seq().unwrap(), head);
        db.ready().unwrap();
        assert_eq!(f.provider.outputs.load(Ordering::Relaxed), outputs);
        assert_eq!(db.resources.retention_control_memory.usage().used, 0);
    }
}
