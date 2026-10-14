use std::net::TcpListener;
use std::time::{Duration, Instant};

use cognivium_credentials::BearerCredential;
use cognivium_mcp::approval::{DELETION_HOLD_ESTABLISH_TOOL, DELETION_HOLD_RELEASE_TOOL};
use reqwest::StatusCode;
use serde_json::{Value, json};

#[path = "support/signed_e2e/mod.rs"]
mod support;

use support::http::Http;
use support::process::{Daemon, McpOutput, Programs, run_mcp};
use support::state::{audit, create_deletion, deletion_record, revision};
use support::token::TestIssuer;
use support::{
    PRIVATE_REASON, PersistentFixture, assert_no_secret, assert_private_regular,
    governance_arguments, write_grant,
};

const TENANT: &str = "tenant-signed-governance";
const INITIATOR: &str = "governor-alice";
const APPROVER: &str = "governor-bob";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires source-bound production daemon and MCP artifacts"]
async fn actual_production_daemon_and_mcp_enforce_signed_dual_approval_reload_and_restart() {
    let programs = Programs::from_environment();
    let fixture = PersistentFixture::new();
    let issuer = TestIssuer::random(41);
    let trust = issuer.trust();
    let trust_file = fixture.publish_json("signed-trust.json", &trust);
    assert_private_regular(&trust_file);

    let writer = issuer.token(
        "artifact-writer",
        TENANT,
        &["resource.write"],
        &["resource"],
    );
    let retention_manager = issuer.token(
        "retention-manager",
        "system",
        &["retention.manage"],
        &["retention"],
    );
    let resource_manager = issuer.token(
        "resource-manager",
        TENANT,
        &["resource.manage"],
        &["resource"],
    );
    let audit_reader = issuer.token("audit-reader", TENANT, &["audit.read"], &["audit"]);
    let initiator = issuer.token(INITIATOR, TENANT, &["deletion.govern"], &["deletion"]);
    let approver = issuer.token(APPROVER, TENANT, &["deletion.govern"], &["deletion"]);

    let listener = TcpListener::bind("127.0.0.1:0").expect("reserve E2E port");
    let address = listener.local_addr().expect("E2E address");
    drop(listener);
    let http = Http::new(format!("http://{address}"));
    let mut public_outputs = Vec::new();
    let mut private_references = Vec::new();

    let mut daemon = Daemon::start(
        &programs.daemon,
        &fixture.data_dir(),
        &trust_file,
        address,
        fixture.path("daemon-1.log"),
    );
    daemon.ready(&http).await;
    let deletion_id = create_deletion(&http, &writer, &retention_manager, &resource_manager).await;
    let original = deletion_record(&http, &resource_manager, &deletion_id).await;
    assert_eq!(original["hold"], Value::Null);

    signed_negative_matrix(
        &programs,
        &fixture,
        &http,
        &issuer,
        &initiator,
        &resource_manager,
        &deletion_id,
        &original,
        &mut public_outputs,
        &mut private_references,
    )
    .await;

    let (original_revision, original_commit) = revision(&original);
    let establish_request = json!({
        "source": "legal.case.v1",
        "reason": PRIVATE_REASON,
        "expected_revision": original_revision,
        "expected_revision_commit_seq": original_commit
    });
    let (grant_file, establish_reference) = write_grant(
        &fixture,
        DELETION_HOLD_ESTABLISH_TOOL,
        &deletion_id,
        &establish_request,
        &approver,
    );
    assert_private_regular(&grant_file);
    private_references.push(establish_reference.clone());
    let establish_arguments =
        governance_arguments(&deletion_id, &establish_request, &establish_reference);
    let established = run_mcp(
        &programs.mcp,
        http.base_url(),
        DELETION_HOLD_ESTABLISH_TOOL,
        &grant_file,
        &initiator,
        establish_arguments.clone(),
    );
    assert_mcp_success(&established);
    public_outputs.push(established.public_output);
    let held = deletion_record(&http, &resource_manager, &deletion_id).await;
    assert_eq!(
        revision(&held),
        (original_revision + 1, original_commit + 1)
    );
    assert_eq!(held["hold"]["source"], "legal.case.v1");
    assert_eq!(
        held["hold"]["reason_digest"]["value"],
        blake3::hash(PRIVATE_REASON.as_bytes()).to_hex().to_string()
    );
    assert!(!held.to_string().contains(PRIVATE_REASON));

    let establish_retry = run_mcp(
        &programs.mcp,
        http.base_url(),
        DELETION_HOLD_ESTABLISH_TOOL,
        &grant_file,
        &initiator,
        establish_arguments,
    );
    assert_mcp_success(&establish_retry);
    assert_eq!(
        establish_retry.response["result"]["structuredContent"]["idempotent_replay"],
        true
    );
    public_outputs.push(establish_retry.public_output);
    assert_eq!(
        deletion_record(&http, &resource_manager, &deletion_id).await,
        held
    );
    let events = audit(&http, &audit_reader).await;
    assert!(
        events
            .to_string()
            .contains(&format!("{INITIATOR}+{APPROVER}"))
    );
    assert!(!events.to_string().contains(PRIVATE_REASON));

    public_outputs.push(daemon.stop().await);
    daemon = Daemon::start(
        &programs.daemon,
        &fixture.data_dir(),
        &trust_file,
        address,
        fixture.path("daemon-2.log"),
    );
    daemon.ready(&http).await;
    assert_eq!(
        deletion_record(&http, &resource_manager, &deletion_id).await,
        held
    );

    let (held_revision, held_commit) = revision(&held);
    let release_request = json!({
        "expected_revision": held_revision,
        "expected_revision_commit_seq": held_commit
    });
    let release_approver = issuer.token(APPROVER, TENANT, &["deletion.govern"], &["deletion"]);
    let (grant_file, release_reference) = write_grant(
        &fixture,
        DELETION_HOLD_RELEASE_TOOL,
        &deletion_id,
        &release_request,
        &release_approver,
    );
    private_references.push(release_reference.clone());
    let release_arguments =
        governance_arguments(&deletion_id, &release_request, &release_reference);
    let released = run_mcp(
        &programs.mcp,
        http.base_url(),
        DELETION_HOLD_RELEASE_TOOL,
        &grant_file,
        &initiator,
        release_arguments.clone(),
    );
    assert_mcp_success(&released);
    public_outputs.push(released.public_output);
    let final_record = deletion_record(&http, &resource_manager, &deletion_id).await;
    assert_eq!(
        revision(&final_record),
        (held_revision + 1, held_commit + 1)
    );
    assert_eq!(final_record["hold"], Value::Null);

    public_outputs.push(daemon.stop().await);
    daemon = Daemon::start(
        &programs.daemon,
        &fixture.data_dir(),
        &trust_file,
        address,
        fixture.path("daemon-3.log"),
    );
    daemon.ready(&http).await;
    let release_retry = run_mcp(
        &programs.mcp,
        http.base_url(),
        DELETION_HOLD_RELEASE_TOOL,
        &grant_file,
        &initiator,
        release_arguments,
    );
    assert_mcp_success(&release_retry);
    assert_eq!(
        release_retry.response["result"]["structuredContent"]["idempotent_replay"],
        true
    );
    public_outputs.push(release_retry.public_output);
    assert_eq!(
        deletion_record(&http, &resource_manager, &deletion_id).await,
        final_record
    );

    let rotated_resource_manager = signed_reload_matrix(
        &fixture,
        &http,
        &trust,
        &issuer,
        &resource_manager,
        &deletion_id,
        &final_record,
    )
    .await;
    public_outputs.push(daemon.stop().await);

    let public = public_outputs.join("\n");
    let mut secrets = vec![
        writer.expose(),
        retention_manager.expose(),
        resource_manager.expose(),
        audit_reader.expose(),
        initiator.expose(),
        approver.expose(),
        release_approver.expose(),
        rotated_resource_manager.expose(),
        PRIVATE_REASON,
        trust_file.to_str().expect("UTF-8 trust path"),
        grant_file.to_str().expect("UTF-8 grant path"),
    ];
    secrets.extend(private_references.iter().map(String::as_str));
    assert_no_secret(&public, &secrets);
}

#[allow(clippy::too_many_arguments)]
async fn signed_negative_matrix(
    programs: &Programs,
    fixture: &PersistentFixture,
    http: &Http,
    issuer: &TestIssuer,
    initiator: &BearerCredential,
    resource_manager: &BearerCredential,
    deletion_id: &str,
    original: &Value,
    public_outputs: &mut Vec<String>,
    private_references: &mut Vec<String>,
) {
    let (expected_revision, expected_commit) = revision(original);
    let request = json!({
        "source": "legal.case.v1",
        "reason": PRIVATE_REASON,
        "expected_revision": expected_revision,
        "expected_revision_commit_seq": expected_commit
    });
    let same_subject = issuer.token(INITIATOR, TENANT, &["deletion.govern"], &["deletion"]);
    let wrong_tenant = issuer.token(
        APPROVER,
        "tenant-other",
        &["deletion.govern"],
        &["deletion"],
    );
    let missing_capability = issuer.token(APPROVER, TENANT, &["resource.manage"], &["resource"]);
    let expired = issuer.expired_token(APPROVER, TENANT, &["deletion.govern"], &["deletion"]);
    let valid = issuer.token(APPROVER, TENANT, &["deletion.govern"], &["deletion"]);
    let invalid_signature = flipped_signature(&valid);
    for (approval, expected_code) in [
        (&same_subject, "FORBIDDEN"),
        (&wrong_tenant, "FORBIDDEN"),
        (&missing_capability, "FORBIDDEN"),
        (&expired, "FORBIDDEN"),
        (&invalid_signature, "UNAUTHORIZED"),
    ] {
        let (grant, reference) = write_grant(
            fixture,
            DELETION_HOLD_ESTABLISH_TOOL,
            deletion_id,
            &request,
            approval,
        );
        private_references.push(reference.clone());
        let output = run_mcp(
            &programs.mcp,
            http.base_url(),
            DELETION_HOLD_ESTABLISH_TOOL,
            &grant,
            initiator,
            governance_arguments(deletion_id, &request, &reference),
        );
        assert_mcp_error(&output, expected_code);
        assert_no_secret(
            &output.public_output,
            &[
                initiator.expose(),
                approval.expose(),
                &reference,
                PRIVATE_REASON,
                grant.to_str().expect("UTF-8 grant path"),
            ],
        );
        public_outputs.push(output.public_output);
        assert_eq!(
            deletion_record(http, resource_manager, deletion_id).await,
            *original
        );
    }

    let (grant, reference) = write_grant(
        fixture,
        DELETION_HOLD_ESTABLISH_TOOL,
        deletion_id,
        &request,
        &valid,
    );
    private_references.push(reference.clone());
    let mut changed = request.clone();
    changed["expected_revision"] = (expected_revision + 1).into();
    let output = run_mcp(
        &programs.mcp,
        http.base_url(),
        DELETION_HOLD_ESTABLISH_TOOL,
        &grant,
        initiator,
        governance_arguments(deletion_id, &changed, &reference),
    );
    assert_mcp_error(&output, "APPROVAL_DENIED");
    assert_no_secret(
        &output.public_output,
        &[
            initiator.expose(),
            valid.expose(),
            &reference,
            PRIVATE_REASON,
            grant.to_str().expect("UTF-8 grant path"),
        ],
    );
    public_outputs.push(output.public_output);
    assert_eq!(
        deletion_record(http, resource_manager, deletion_id).await,
        *original
    );
}

async fn signed_reload_matrix(
    fixture: &PersistentFixture,
    http: &Http,
    original_trust: &Value,
    original_issuer: &TestIssuer,
    original_resource_manager: &BearerCredential,
    deletion_id: &str,
    final_record: &Value,
) -> BearerCredential {
    fixture.publish_bytes("signed-trust.json", b"{broken signed trust");
    wait_health(http, StatusCode::SERVICE_UNAVAILABLE).await;
    fixture.publish_json("signed-trust.json", original_trust);
    wait_health(http, StatusCode::OK).await;
    assert_eq!(
        deletion_record(http, original_resource_manager, deletion_id).await,
        *final_record
    );

    let next = TestIssuer::random(original_issuer.generation() + 1);
    let next_trust = next.trust();
    fixture.publish_json("signed-trust.json", &next_trust);
    let next_manager = next.token(
        "resource-manager-next",
        TENANT,
        &["resource.manage"],
        &["resource"],
    );
    wait_deletion_status(http, &next_manager, deletion_id, StatusCode::OK).await;
    wait_deletion_status(
        http,
        original_resource_manager,
        deletion_id,
        StatusCode::UNAUTHORIZED,
    )
    .await;
    assert_eq!(
        deletion_record(http, &next_manager, deletion_id).await,
        *final_record
    );

    let same_generation = TestIssuer::random(next.generation());
    fixture.publish_json("signed-trust.json", &same_generation.trust());
    wait_health(http, StatusCode::SERVICE_UNAVAILABLE).await;
    fixture.publish_json("signed-trust.json", &next_trust);
    wait_health(http, StatusCode::OK).await;
    assert_eq!(
        deletion_record(http, &next_manager, deletion_id).await,
        *final_record
    );
    next_manager
}

async fn wait_health(http: &Http, expected: StatusCode) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if http.health_status().await == Some(expected) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "authorization reload health deadline"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_deletion_status(
    http: &Http,
    token: &BearerCredential,
    deletion_id: &str,
    expected: StatusCode,
) {
    let encoded = deletion_id.replace(':', "%3A");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let response = http
            .get(&format!("/v1/resources/deletions/{encoded}"), token)
            .await;
        if response.status == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "authorization reload request deadline"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn assert_mcp_success(output: &McpOutput) {
    assert!(
        output.response["result"]["structuredContent"]
            .as_object()
            .is_some()
    );
    assert!(output.response["result"]["structuredContent"]["error"].is_null());
}

fn assert_mcp_error(output: &McpOutput, code: &str) {
    assert_eq!(
        output.response["result"]["structuredContent"]["error"]["code"],
        code
    );
}

fn flipped_signature(token: &BearerCredential) -> BearerCredential {
    let mut altered = token.expose().as_bytes().to_vec();
    let last = altered.last_mut().expect("non-empty signed token");
    *last = if *last == b'A' { b'B' } else { b'A' };
    BearerCredential::from_owned(String::from_utf8(altered).expect("ASCII signed token"))
        .expect("signature mutation remains a legal bearer")
}
