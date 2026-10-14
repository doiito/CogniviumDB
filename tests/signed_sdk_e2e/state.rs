use cognivium_credentials::BearerCredential;
use cognivium_testkit::signed_token::unix_seconds;
use reqwest::StatusCode;
use serde_json::{Value, json};

use super::http::{Http, HttpResponse};

pub(crate) async fn initialize_retention(http: &Http, retention_manager: &BearerCredential) {
    let registered = expect(
        http.post(
            "/v1/retention/generations",
            retention_manager,
            Some("signed-sdk-retention-register"),
            &json!({"provider":"retention.paged", "options":{"version":1}}),
        )
        .await,
        StatusCode::OK,
    );
    assert_eq!(registered["generation"], 1);
    let built = expect(
        http.post(
            "/v1/retention/generations/1/build",
            retention_manager,
            Some("signed-sdk-retention-build"),
            &json!({}),
        )
        .await,
        StatusCode::OK,
    );
    assert_eq!(built["state"], "ready");
    let activated = expect(
        http.post(
            "/v1/retention/generations/1/activate",
            retention_manager,
            Some("signed-sdk-retention-activate"),
            &json!({"expected_active": null}),
        )
        .await,
        StatusCode::OK,
    );
    assert_eq!(activated["state"], "active");
}

pub(crate) async fn create_expired_artifact(
    http: &Http,
    writer: &BearerCredential,
    ordinal: usize,
) {
    let artifact_id = format!("signed-sdk-artifact-{ordinal}");
    let retention_until = i64::try_from(unix_seconds())
        .expect("current Unix seconds fit i64")
        .saturating_mul(1_000)
        .saturating_sub(5_000);
    expect(
        http.post(
            "/v1/resources",
            writer,
            Some(&format!("signed-sdk-artifact-create-{ordinal}")),
            &json!({
                "id": artifact_id,
                "payload": {
                    "kind": "artifact",
                    "uri": format!("urn:cognivium:signed-sdk:{ordinal}"),
                    "content_digest": format!("sha256:{ordinal:064x}"),
                    "mime_type": "text/plain",
                    "retention_class": "signed-sdk-e2e",
                    "retention_until": retention_until,
                    "legal_hold": false
                }
            }),
        )
        .await,
        StatusCode::CREATED,
    );
}

pub(crate) async fn reap_deletions(
    http: &Http,
    resource_manager: &BearerCredential,
    count: usize,
) -> Vec<String> {
    assert!((1..=64).contains(&count));
    let cutoff = i64::try_from(unix_seconds())
        .expect("current Unix seconds fit i64")
        .saturating_mul(1_000);
    let reaped = expect(
        http.post(
            "/v1/resources/maintenance/reap-retained",
            resource_manager,
            None,
            &json!({
                "cutoff": cutoff,
                "max_artifacts": count,
                "max_dependencies_per_artifact": 16,
                "deadline_ms": 5_000
            }),
        )
        .await,
        StatusCode::OK,
    );
    assert_eq!(reaped["reaped"], count);
    let ids = reaped["deletion_ids"]
        .as_array()
        .expect("deletion IDs are an array");
    assert_eq!(ids.len(), count);
    let mut ids = ids
        .iter()
        .map(|value| value.as_str().expect("deletion ID is a string").to_owned())
        .collect::<Vec<_>>();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), count, "deletion IDs must be unique");
    ids
}

pub(crate) async fn deletion_record(
    http: &Http,
    resource_manager: &BearerCredential,
    deletion_id: &str,
) -> Value {
    let encoded = deletion_id.replace(':', "%3A");
    expect(
        http.get(
            &format!("/v1/resources/deletions/{encoded}"),
            resource_manager,
        )
        .await,
        StatusCode::OK,
    )
}

pub(crate) async fn audit(http: &Http, audit_reader: &BearerCredential) -> Value {
    expect(http.get("/v1/audit", audit_reader).await, StatusCode::OK)
}

pub(crate) fn revision(record: &Value) -> (u64, u64) {
    (
        record["revision"].as_u64().expect("deletion revision"),
        record["revision_commit_seq"]
            .as_u64()
            .expect("deletion revision commit sequence"),
    )
}

fn expect(response: HttpResponse, status: StatusCode) -> Value {
    assert_eq!(
        response.status, status,
        "unexpected response status with bounded JSON error"
    );
    response.value
}
