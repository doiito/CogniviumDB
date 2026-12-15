use super::*;
use std::{
    path::PathBuf,
    process::{Child, Command},
    time::Instant,
};

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        if self.0.try_wait().unwrap().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}
async fn wait_status(client: &reqwest::Client, url: &str, key: &str, status: StatusCode) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(response) = client.get(url).bearer_auth(key).send().await
            && response.status() == status
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "actual daemon did not reach expected status"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
#[tokio::test]
#[ignore = "requires sealed actual cogniviumd and localhost sockets"]
async fn actual_daemon_resource_read_write_consumes_labels_and_source_failure_recovery() {
    let program = PathBuf::from(
        std::env::var_os("COGNIVIUM_RESOURCE_DAEMON").expect("sealed actual daemon required"),
    );
    let out = PathBuf::from(
        std::env::var_os("COGNIVIUM_RESOURCE_EVIDENCE")
            .expect("persistent evidence directory required"),
    );
    fs::create_dir_all(&out).unwrap();
    let f = fixture();
    super::creation::activate_creation_policy(&f);
    let Fixture {
        root,
        db,
        control,
        identity: _,
    } = f;
    drop(control);
    drop(db);
    let root = root.keep();
    fs::write(
        out.join("fixture.json"),
        serde_json::to_vec_pretty(&serde_json::json!({"root":root,"program":program})).unwrap(),
    )
    .unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let log = fs::File::create(out.join("daemon.log")).unwrap();
    let keys = "http-reader-key=tenant-a|subject=reader|allow=resource.read|workspaces=space-a|purposes=research|resources=resource|policy_generation=7,http-health-key=tenant-a|subject=ops|allow=metrics.read|policy_generation=7,creator-key=tenant-a|subject=creator|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7";
    let mut child = ChildGuard(
        Command::new(&program)
            .arg("serve")
            .arg("--data-dir")
            .arg(root.join("db"))
            .arg("--listen")
            .arg(address.to_string())
            .arg("--api-keys")
            .arg(keys)
            .arg("--security-anchor-control-file")
            .arg(root.join("control.json"))
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    let base = format!("http://{address}");
    wait_status(
        &client,
        &format!("{base}/health/security"),
        "http-health-key",
        StatusCode::OK,
    )
    .await;
    let mut cases = Vec::new();
    for id in ["resource", "entity", "artifact", "chunk", "unlabeled"] {
        let response = client
            .get(format!("{base}/v1/resources/{id}"))
            .bearer_auth("http-reader-key")
            .header(PURPOSE_HEADER, "research")
            .header(WORKSPACE_HEADER, "space-a")
            .send()
            .await
            .unwrap();
        let status = response.status();
        assert_eq!(
            status,
            if id == "unlabeled" {
                StatusCode::FORBIDDEN
            } else {
                StatusCode::OK
            }
        );
        let bytes = response.bytes().await.unwrap();
        if id != "unlabeled" {
            let object: ResourceObject = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(object.id, id);
        }
        cases.push(serde_json::json!({"id":id,"status":status.as_u16(),"bodyBlake3":blake3::hash(&bytes).to_hex().to_string()}));
    }
    let head = fs::read_dir(root.join("source"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.is_dir())
        .unwrap()
        .join("HEAD");
    let original = fs::read(&head).unwrap();
    let create = serde_json::json!({
        "id":"daemon-neutral-create",
        "payload":{"kind":"resource","iri":"urn:daemon-neutral-create","scope":"test"}
    });
    let created = client
        .post(format!("{base}/v1/resources"))
        .bearer_auth("creator-key")
        .header("idempotency-key", "daemon-neutral-create")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .json(&create)
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::CREATED);
    let created: ManagedWriteResponse = created.json().await.unwrap();
    assert!(!created.idempotent_replay);
    let replay = client
        .post(format!("{base}/v1/resources"))
        .bearer_auth("creator-key")
        .header("idempotency-key", "daemon-neutral-create")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .json(&create)
        .send()
        .await
        .unwrap();
    assert_eq!(replay.status(), StatusCode::CREATED);
    let immediate: ManagedWriteResponse = replay.json().await.unwrap();
    assert!(immediate.idempotent_replay);
    assert_eq!(immediate.commit_seq, created.commit_seq);
    let immediate_read = client
        .get(format!("{base}/v1/resources/daemon-neutral-create"))
        .bearer_auth("http-reader-key")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .send()
        .await
        .unwrap();
    assert_eq!(immediate_read.status(), StatusCode::OK);
    let _: ResourceObject = immediate_read.json().await.unwrap();
    assert_eq!(fs::read(&head).unwrap(), original);
    let update = serde_json::json!({
        "id":"resource",
        "expected_version":1,
        "payload":{"kind":"resource","iri":"urn:daemon-updated","scope":"test"}
    });
    let first = client
        .post(format!("{base}/v1/resources"))
        .bearer_auth("creator-key")
        .header("idempotency-key", "daemon-labeled-update")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .json(&update)
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::CREATED);
    let receipt: ManagedWriteResponse = first.json().await.unwrap();
    assert_eq!(receipt.version, 2);
    assert!(!receipt.idempotent_replay);
    let saved = head.with_extension("saved");
    fs::rename(&head, &saved).unwrap();
    wait_status(
        &client,
        &format!("{base}/health/security"),
        "http-health-key",
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    let response = client
        .get(format!("{base}/v1/resources/resource"))
        .bearer_auth("http-reader-key")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let blocked = client
        .post(format!("{base}/v1/resources"))
        .bearer_auth("creator-key")
        .header("idempotency-key", "daemon-labeled-update")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .json(&update)
        .send()
        .await
        .unwrap();
    assert_eq!(blocked.status(), StatusCode::SERVICE_UNAVAILABLE);
    fs::rename(&saved, &head).unwrap();
    assert_eq!(fs::read(&head).unwrap(), original);
    wait_status(
        &client,
        &format!("{base}/health/security"),
        "http-health-key",
        StatusCode::OK,
    )
    .await;
    let response = client
        .get(format!("{base}/v1/resources/resource"))
        .bearer_auth("http-reader-key")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let _: ResourceObject = response.json().await.unwrap();
    let replay = client
        .post(format!("{base}/v1/resources"))
        .bearer_auth("creator-key")
        .header("idempotency-key", "daemon-labeled-update")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .json(&update)
        .send()
        .await
        .unwrap();
    assert_eq!(replay.status(), StatusCode::CREATED);
    let replay: ManagedWriteResponse = replay.json().await.unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, receipt.commit_seq);
    assert!(child.0.try_wait().unwrap().is_none());
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    let reopened = Database::open(fixture_database_config(&root.join("db"))).unwrap();
    let durable = reopened
        .test_integration_record(receipt.commit_seq)
        .unwrap();
    assert_eq!(durable.format_version, 2);
    assert!(matches!(
        &durable.operation,
        IntegrationOperation::WriteAuthorizedResource { .. }
    ));
    reopened.verify().unwrap();
    fs::write(out.join("terminal.json"),serde_json::to_vec_pretty(&serde_json::json!({"passed":true,"contracts":1,"cases":cases,"writeVersion":2,"writeCommitSeq":receipt.commit_seq,"writeFormatVersion":durable.format_version,"writeOperation":"write_authorized_resource","sourceFailureStatus":503,"blockedReplayStatus":503,"sameHeadRecoveryStatus":200,"replayCommitSeq":replay.commit_seq,"fixture":root})).unwrap()).unwrap();
}
