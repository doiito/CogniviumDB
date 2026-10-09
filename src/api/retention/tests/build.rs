use super::write::{REGISTER, post};
use super::*;

const BUILD: &str = "/v1/retention/generations/1/build";

#[tokio::test]
async fn actual_http_registered_generation_builds_ready_and_replays_original_receipt() {
    let (_root, db) = fixture(0);
    let app = app(db.clone());
    let registered = json(
        app.clone()
            .oneshot(post(
                "/v1/retention/generations",
                "owner-key",
                "register",
                REGISTER,
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(registered["commit_seq"], 2);
    let ready = json(
        app.clone()
            .oneshot(post(BUILD, "owner-key", "build", "{}"))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(ready["state"], "ready");
    assert_eq!(ready["generation"], 1);
    assert_eq!(ready["commit_seq"], 3);
    let metadata = db
        .retention_generation("system", 1, Deadline::unbounded())
        .unwrap();
    assert_eq!(metadata.base_seq, 1);
    assert_eq!(metadata.delta_seq, 1);
    assert!(metadata.artifact_bytes.unwrap() > 0);
    let mut expected = ready;
    expected["idempotent_replay"] = true.into();
    assert_eq!(
        json(
            app.oneshot(post(BUILD, "owner-key", "build", "{}"))
                .await
                .unwrap()
        )
        .await,
        expected
    );
    assert_eq!(db.metrics().unwrap().commit_seq, 3);
    assert_eq!(memory(&db).usage().used, 0);
}
