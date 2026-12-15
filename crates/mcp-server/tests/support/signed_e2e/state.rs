use cognivium_credentials::BearerCredential;
use reqwest::StatusCode;
use serde_json::{Value, json};

use super::http::{Http, HttpResponse};
use super::token::unix_millis;

const ARTIFACT_ID: &str = "signed-governance-artifact";

pub(crate) async fn create_deletion(
    http: &Http,
    writer: &BearerCredential,
    retention_manager: &BearerCredential,
    resource_manager: &BearerCredential,
) -> String {
    let retention_until = unix_millis().saturating_sub(5_000);
    expect(
        http.post(
            "/v1/resources",
            writer,
            Some("signed-e2e-artifact-create"),
            &json!({
                "id": ARTIFACT_ID,
                "payload": {
                    "kind": "artifact",
                    "uri": "urn:cognivium:signed-governance-e2e",
                    "content_digest": format!("sha256:{}", "a".repeat(64)),
                    "mime_type": "text/plain",
                    "retention_class": "signed-e2e",
                    "retention_until": retention_until,
                    "legal_hold": false
                }
            }),
        )
        .await,
        StatusCode::CREATED,
    );
    let registered = expect(
        http.post(
            "/v1/retention/generations",
            retention_manager,
            Some("signed-e2e-retention-register"),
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
            Some("signed-e2e-retention-build"),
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
            Some("signed-e2e-retention-activate"),
            &json!({"expected_active": null}),
        )
        .await,
        StatusCode::OK,
    );
    assert_eq!(activated["state"], "active");
    let reaped = expect(
        http.post(
            "/v1/resources/maintenance/reap-retained",
            resource_manager,
            None,
            &json!({
                "cutoff": unix_millis(),
                "max_artifacts": 1,
                "max_dependencies_per_artifact": 16,
                "deadline_ms": 5_000
            }),
        )
        .await,
        StatusCode::OK,
    );
    assert_eq!(reaped["reaped"], 1);
    let ids = reaped["deletion_ids"]
        .as_array()
        .expect("deletion IDs are an array");
    assert_eq!(ids.len(), 1);
    ids[0].as_str().expect("deletion ID is a string").to_owned()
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
        "unexpected body: {}",
        response.value
    );
    response.value
}
