use cognivium_client::{Client, ClientError};
use cognivium_index_api::IndexIntegrityDepth;
use cogniviumdb::config::LearnedSparseConfigDocument;
use cogniviumdb::model::{
    ClaimStatus, ClaimTransitionRequest, EvidenceBundle, IndexActivationRequest, IndexBuildRequest,
    IndexRollbackRequest, IngestResponse, ManagedWriteResponse, ManagementResponse,
};
use serde_json::{Value, json};

use super::assets::Fixture;
use super::fixture_config::{configured, input, request};
use super::http_process::{self as process, Daemon, OWNER_A, OWNER_B, SYSTEM};

struct FailureRetainedFixture(Option<Fixture>);

impl Drop for FailureRetainedFixture {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(fixture) = self.0.take()
        {
            eprintln!(
                "preserved real HTTP failure: {}",
                fixture.directory.keep().display()
            );
        }
    }
}

pub fn verify() {
    let owner = FailureRetainedFixture(Some(Fixture::prepare()));
    let fixture = owner.0.as_ref().unwrap();
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(lifecycle(fixture));
}

async fn assert_view(
    client: &Client,
    tenant: &str,
    expected: &[&str],
    absent: &[&str],
    generation: u64,
) {
    let result: EvidenceBundle = client.graph_rag(&request()).await.unwrap();
    assert_eq!(result.trace.sparse_index_generation, Some(generation));
    assert_eq!(
        result.trace.sparse_index_watermark,
        Some(result.snapshot_seq)
    );
    assert!(result.trace.sparse_candidates > 0);
    assert!(result.trace.index_degradation_reason.is_none());
    assert!(result.degradation.is_empty());
    assert!(!result.truncated);
    assert!(
        result
            .facts
            .iter()
            .all(|fact| fact.claim.tenant_id == tenant)
    );
    for expected in expected {
        let fact = result
            .facts
            .iter()
            .find(|fact| fact.claim.id == *expected)
            .unwrap_or_else(|| panic!("missing HTTP real-model witness {expected}"));
        assert!(
            fact.channels
                .iter()
                .any(|channel| channel == "learned_sparse")
        );
    }
    for absent in absent {
        assert!(!result.facts.iter().any(|fact| fact.claim.id == *absent));
    }
}

async fn build(daemon: &Daemon, key: &str, config: &Value) -> u64 {
    let request = IndexBuildRequest {
        index_id: "claim-sparse".into(),
        provider: "builtin.sparse.paged".into(),
        config: config.clone(),
    };
    let first: ManagedWriteResponse = serde_json::from_value(
        daemon
            .post("/v1/indexes/generations", SYSTEM, key, &request, 201)
            .await,
    )
    .unwrap();
    let replay: ManagedWriteResponse = serde_json::from_value(
        daemon
            .post("/v1/indexes/generations", SYSTEM, key, &request, 201)
            .await,
    )
    .unwrap();
    assert!(!first.idempotent_replay);
    assert!(replay.idempotent_replay);
    assert_eq!(first.version, replay.version);
    assert_eq!(first.commit_seq, replay.commit_seq);
    first.version
}

async fn activate(daemon: &Daemon, key: &str, generation: u64, previous: Option<u64>) {
    let request = IndexActivationRequest {
        generation,
        expected_active_generation: previous,
    };
    let path = "/v1/indexes/claim-sparse/activate";
    let first: ManagedWriteResponse =
        serde_json::from_value(daemon.post(path, SYSTEM, key, &request, 200).await).unwrap();
    let replay: ManagedWriteResponse =
        serde_json::from_value(daemon.post(path, SYSTEM, key, &request, 200).await).unwrap();
    assert!(!first.idempotent_replay);
    assert!(replay.idempotent_replay);
    assert_eq!(first.commit_seq, replay.commit_seq);
}

fn assert_full_artifact(report: &Value) {
    let sparse = report["index_scrubs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|scrub| scrub["index_id"] == "claim-sparse")
        .unwrap();
    assert_eq!(
        sparse["integrity"]["depth"],
        serde_json::to_value(IndexIntegrityDepth::FullArtifact).unwrap()
    );
}

async fn lifecycle(fixture: &Fixture) {
    let root = fixture.directory.path();
    let database = root.join("http-database");
    let configuration = root.join("real runtime with spaces.json");
    let config = configured(&database, fixture);
    let runtime = config.learned_sparse.unwrap();
    let provider: Value = serde_json::from_slice(&runtime.provider_config).unwrap();
    let document = LearnedSparseConfigDocument::new(runtime, &config.resources).unwrap();
    process::write_configuration(&configuration, document.canonical_json());
    let daemon = Daemon::start(root, &database, &configuration, "initial", false).await;
    let a = daemon.sdk(OWNER_A);
    let b = daemon.sdk(OWNER_B);
    let catalog_path = "/v1/indexes/claim-sparse/generations";
    let catalog_before = daemon.get(catalog_path, SYSTEM).await;
    assert!(catalog_before.as_array().unwrap().is_empty());
    let wrong = daemon
        .sdk("incorrect-test-token")
        .graph_rag::<_, Value>(&request())
        .await
        .unwrap_err();
    let ClientError::Server(wrong) = wrong else {
        panic!("expected unauthorized server response")
    };
    assert_eq!(wrong.status, 401);
    assert_eq!(wrong.code, "UNAUTHORIZED");
    let forbidden = daemon
        .post(
            "/v1/indexes/generations",
            OWNER_A,
            "forbidden-build",
            &json!({
                "index_id": "claim-sparse", "provider": "builtin.sparse.paged", "config": provider,
            }),
            403,
        )
        .await;
    assert_eq!(forbidden["code"], "FORBIDDEN");
    assert_eq!(
        daemon.get(catalog_path, SYSTEM).await,
        catalog_before,
        "authorization rejection must not publish a generation"
    );

    let observation = input(
        "vehicle-a",
        "An automobile is a motor vehicle used for road transportation.",
    );
    let base: IngestResponse = a.ingest("http-base", &observation).await.unwrap();
    let replay: IngestResponse = a.ingest("http-base", &observation).await.unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(base.commit_seq, replay.commit_seq);
    assert_eq!(base.claim_ids, replay.claim_ids);
    let foreign: IngestResponse = b
        .ingest(
            "http-foreign",
            &input("vehicle-b", "A car is a road vehicle with four wheels."),
        )
        .await
        .unwrap();
    let base_id = &base.claim_ids[0];
    let foreign_id = &foreign.claim_ids[0];
    let generation = build(&daemon, "http-build-one", &provider).await;
    let catalog_after = daemon.get(catalog_path, SYSTEM).await;
    let records = catalog_after.as_array().unwrap();
    assert_eq!(records.len(), catalog_before.as_array().unwrap().len() + 1);
    assert_eq!(records[0]["descriptor"]["generation"], generation);
    activate(&daemon, "http-activate-one", generation, None).await;
    assert_view(&a, "tenant-a", &[base_id], &[foreign_id], generation).await;
    assert_view(&b, "tenant-b", &[foreign_id], &[base_id], generation).await;

    let delta: IngestResponse = a
        .ingest(
            "http-delta",
            &input(
                "vehicle-c",
                "A motorcar carries passengers along the highway.",
            ),
        )
        .await
        .unwrap();
    let delta_id = &delta.claim_ids[0];
    assert_view(
        &a,
        "tenant-a",
        &[base_id, delta_id],
        &[foreign_id],
        generation,
    )
    .await;
    let path = format!("/v1/knowledge/claims/{base_id}/transitions");
    let mut transition = ClaimTransitionRequest {
        expected_system_from: base.commit_seq,
        new_status: ClaimStatus::Contested,
        superseded_by: None,
        actor: "http-reviewer".into(),
        reason: "real sparse HTTP upsert witness".into(),
    };
    let contested: ManagementResponse = serde_json::from_value(
        daemon
            .post(&path, OWNER_A, "http-contest", &transition, 200)
            .await,
    )
    .unwrap();
    assert_view(
        &a,
        "tenant-a",
        &[base_id, delta_id],
        &[foreign_id],
        generation,
    )
    .await;
    transition.expected_system_from = contested.commit_seq;
    transition.new_status = ClaimStatus::Rejected;
    daemon
        .post(&path, OWNER_A, "http-reject", &transition, 200)
        .await;
    assert_view(
        &a,
        "tenant-a",
        &[delta_id],
        &[base_id, foreign_id],
        generation,
    )
    .await;

    let replacement = build(&daemon, "http-build-two", &provider).await;
    assert!(replacement > generation);
    activate(&daemon, "http-activate-two", replacement, Some(generation)).await;
    assert_view(
        &a,
        "tenant-a",
        &[delta_id],
        &[base_id, foreign_id],
        replacement,
    )
    .await;
    daemon
        .post(
            "/v1/indexes/claim-sparse/rollback",
            SYSTEM,
            "http-rollback",
            &IndexRollbackRequest {
                target_generation: generation,
                expected_active_generation: replacement,
            },
            200,
        )
        .await;
    assert_view(
        &a,
        "tenant-a",
        &[delta_id],
        &[base_id, foreign_id],
        generation,
    )
    .await;
    drop(a);
    drop(b);
    daemon.stop();

    let report = process::maintenance(
        process::configured_command("verify", &database, &configuration),
        root,
        "verify",
    );
    assert_full_artifact(&report);
    let backup = root.join("http-backup");
    let mut backup_command = process::configured_command("backup", &database, &configuration);
    backup_command.arg("--output").arg(&backup);
    let manifest = process::maintenance(backup_command, root, "backup");
    assert!(
        manifest["files"]
            .as_object()
            .unwrap()
            .keys()
            .any(|name| name.starts_with("index-artifacts/generations/"))
    );
    let mut verify_backup = process::command("verify-backup");
    verify_backup.arg("--directory").arg(&backup);
    process::maintenance(verify_backup, root, "verify-backup");

    let restarted = Daemon::start(root, &database, &configuration, "restarted", true).await;
    assert_view(
        &restarted.sdk(OWNER_A),
        "tenant-a",
        &[delta_id],
        &[base_id, foreign_id],
        generation,
    )
    .await;
    let replay: IngestResponse = restarted
        .sdk(OWNER_A)
        .ingest("http-base", &observation)
        .await
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, base.commit_seq);
    assert_view(
        &restarted.sdk(OWNER_A),
        "tenant-a",
        &[delta_id],
        &[base_id, foreign_id],
        generation,
    )
    .await;
    restarted.stop();
    let restored = root.join("http-restored");
    cognivium_backup_local::seed_verified_snapshot(&backup, &restored, &Default::default())
        .unwrap();
    let recovered = Daemon::start(root, &restored, &configuration, "restored", true).await;
    assert_view(
        &recovered.sdk(OWNER_A),
        "tenant-a",
        &[delta_id],
        &[base_id, foreign_id],
        generation,
    )
    .await;
    assert_view(
        &recovered.sdk(OWNER_B),
        "tenant-b",
        &[foreign_id],
        &[base_id, delta_id],
        generation,
    )
    .await;
    recovered.stop();
    assert_full_artifact(&process::maintenance(
        process::configured_command("verify", &restored, &configuration),
        root,
        "verify-restored",
    ));
    eprintln!(
        "real HTTP: authenticated SDK/daemon build, activation/replay, tenant isolation, delta/upsert/delete, replacement/rollback, FullArtifact, restart and backup/restore passed"
    );
}
