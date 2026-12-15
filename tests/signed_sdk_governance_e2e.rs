use std::net::TcpListener;

use cognivium_testkit::signed_token::TestIssuer;
use serde_json::Value;
use uuid::Uuid;

#[path = "signed_sdk_e2e/mod.rs"]
mod support;

use support::http::Http;
use support::process::{Daemon, Programs};
use support::state::{
    audit, create_expired_artifact, deletion_record, initialize_retention, reap_deletions, revision,
};
use support::{
    Lane, PersistentFixture, Scenario, assert_no_secret, credential_secrets, run_external, run_rust,
};

const TENANT: &str = "tenant-signed-sdk-governance";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires source-bound production daemon and built five-language SDK candidates"]
async fn five_sdk_candidates_execute_signed_dual_approval_against_production_daemon() {
    let programs = Programs::from_environment();
    let fixture = PersistentFixture::new();
    let issuer = TestIssuer::random(51);
    let trust_file = fixture.publish_json("signed-trust.json", &issuer.trust());

    let writer = issuer.token(
        "signed-sdk-artifact-writer",
        TENANT,
        &["resource.write"],
        &["resource"],
    );
    let retention_manager = issuer.token(
        "signed-sdk-retention-manager",
        "system",
        &["retention.manage"],
        &["retention"],
    );
    let resource_manager = issuer.token(
        "signed-sdk-resource-manager",
        TENANT,
        &["resource.manage"],
        &["resource"],
    );
    let audit_reader = issuer.token(
        "signed-sdk-audit-reader",
        TENANT,
        &["audit.read"],
        &["audit"],
    );
    let governance = Lane::ALL
        .iter()
        .map(|lane| {
            (
                issuer.token(
                    &format!("{}-initiator", lane.name()),
                    TENANT,
                    &["deletion.govern"],
                    &["deletion"],
                ),
                issuer.token(
                    &format!("{}-approver", lane.name()),
                    TENANT,
                    &["deletion.govern"],
                    &["deletion"],
                ),
                issuer.token(
                    &format!("{}-reader", lane.name()),
                    TENANT,
                    &["resource.manage"],
                    &["resource"],
                ),
            )
        })
        .collect::<Vec<_>>();

    let listener = TcpListener::bind("127.0.0.1:0").expect("reserve signed SDK E2E port");
    let address = listener.local_addr().expect("signed SDK E2E address");
    drop(listener);
    let http = Http::new(format!("http://{address}"));
    let mut daemon = Daemon::start(
        &programs.daemon,
        &fixture.data_dir(),
        &trust_file,
        address,
        fixture.path("daemon-1.log"),
    );
    daemon.ready(&http).await;
    for ordinal in 1..=Lane::ALL.len() {
        create_expired_artifact(&http, &writer, ordinal).await;
    }
    initialize_retention(&http, &retention_manager).await;
    let deletion_ids = reap_deletions(&http, &resource_manager, Lane::ALL.len()).await;
    let mut initial_records = Vec::with_capacity(deletion_ids.len());
    for deletion_id in &deletion_ids {
        initial_records.push(deletion_record(&http, &resource_manager, deletion_id).await);
    }
    let mut governance_head = initial_records
        .iter()
        .map(revision)
        .map(|(_, commit)| commit)
        .max()
        .expect("at least one deletion record");

    let mut public_outputs = Vec::new();
    let mut completed_records: Vec<(String, Value)> = Vec::new();
    let mut reasons = Vec::new();
    let mut scenario_paths = Vec::new();

    for (index, lane) in Lane::ALL.iter().copied().enumerate() {
        let deletion_id = deletion_ids[index].clone();
        assert!(
            deletion_id.contains(':'),
            "real deletion ID must exercise SDK path encoding"
        );
        let before = initial_records[index].clone();
        assert_eq!(before["hold"], Value::Null);
        let (initial_revision, initial_commit) = revision(&before);
        let source = format!("sdk.{}.v1", lane.name());
        let reason = format!("private-{}-{}", lane.name(), Uuid::new_v4());
        reasons.push(reason);
        let reason = reasons.last().expect("new private reason");
        let (initiator, approver, reader) = &governance[index];
        let scenario = Scenario {
            format: "cognivium.signed-sdk-governance-e2e.v1",
            base_url: http.base_url(),
            deletion_id: &deletion_id,
            initial_revision,
            initial_revision_commit_seq: initial_commit,
            source: &source,
            reason,
            initiator_bearer_token: initiator.expose(),
            approval_bearer_token: approver.expose(),
            reader_bearer_token: reader.expose(),
        };

        if lane == Lane::Rust {
            run_rust(&scenario).await;
        } else {
            let scenario_path =
                fixture.publish_json(&format!("scenario-{}.json", lane.name()), &scenario);
            let output = run_external(&programs, lane, &scenario_path);
            let public = format!("{}\n{}", output.stdout, output.stderr);
            assert_no_secret(
                &public,
                &[
                    initiator.expose(),
                    approver.expose(),
                    reader.expose(),
                    reason,
                    scenario_path.to_str().expect("UTF-8 scenario path"),
                ],
            );
            assert!(
                output.status.success(),
                "{} SDK runner failed after secret scan:\n{public}",
                lane.name()
            );
            public_outputs.push(public);
            scenario_paths.push(scenario_path);
        }

        let after = deletion_record(&http, &resource_manager, &deletion_id).await;
        governance_head += 2;
        assert_eq!(revision(&after), (initial_revision + 2, governance_head));
        assert_eq!(after["hold"], Value::Null);
        assert!(!after.to_string().contains(reason));
        completed_records.push((deletion_id, after));

        if index == 2 {
            public_outputs.push(daemon.stop().await);
            daemon = Daemon::start(
                &programs.daemon,
                &fixture.data_dir(),
                &trust_file,
                address,
                fixture.path("daemon-2.log"),
            );
            daemon.ready(&http).await;
            for (id, expected) in &completed_records {
                assert_eq!(
                    deletion_record(&http, &resource_manager, id).await,
                    *expected,
                    "completed SDK record changed across daemon restart"
                );
            }
        }
    }

    let events = audit(&http, &audit_reader).await;
    let events_text = events.to_string();
    for lane in Lane::ALL {
        assert!(
            events_text.contains(&format!(
                "{}-initiator+{}-approver",
                lane.name(),
                lane.name()
            )),
            "audit omitted {} dual-subject identity",
            lane.name()
        );
    }
    public_outputs.push(daemon.stop().await);

    let records_text = completed_records
        .iter()
        .map(|(_, value)| value.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    let public = format!(
        "{}\n{events_text}\n{records_text}",
        public_outputs.join("\n")
    );
    let bootstrap = [
        &writer,
        &retention_manager,
        &resource_manager,
        &audit_reader,
    ];
    let mut secrets = credential_secrets(&bootstrap, &governance);
    secrets.extend(reasons.iter().map(String::as_str));
    secrets.push(trust_file.to_str().expect("UTF-8 trust path"));
    secrets.extend(
        scenario_paths
            .iter()
            .map(|path| path.to_str().expect("UTF-8 scenario path")),
    );
    assert_no_secret(&public, &secrets);
}
