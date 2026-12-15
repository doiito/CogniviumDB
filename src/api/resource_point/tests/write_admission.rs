use super::*;
use crate::{
    DatabaseAccessMode, ManagedReplicaInstallRequest, ManagedReplicaSeedRequest,
    ReplicationExportRequest, ReplicationSourceEnableRequest, SharedMemoryBudget,
    engine::ReplicationExportEncoding, model::DurableRecord, wal::Wal,
};
use cognivium_replication_api::{LineageId, SourceId};
use cognivium_replication_local::LocalPackageStore;
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_testkit::process::copy_tree;
use tower::ServiceExt;

fn writer_app(f: &Fixture) -> axum::Router {
    let writer = ApiKeys::parse(
        "writer-key=tenant-a|subject=writer|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
    )
    .unwrap();
    router_with_runtime_security(
        f.db.clone(),
        writer.authorizer(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    )
}

fn creator_app(f: &Fixture) -> axum::Router {
    let writer = ApiKeys::parse(
        "creator-key=tenant-a|subject=creator|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
    )
    .unwrap();
    router_with_runtime_security(
        f.db.clone(),
        writer.authorizer(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    )
}

fn write_request(method: &str, path: &str, key: &str, body: serde_json::Value) -> Request<Body> {
    request_for("writer-key", method, path, key, body)
}

fn request_for(
    token: &str,
    method: &str,
    path: &str,
    key: &str,
    body: serde_json::Value,
) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .body(Body::from(body.to_string()))
        .unwrap()
}

#[tokio::test]
async fn active_controller_denies_resource_update_without_current_label_write_rule() {
    let f = fixture();
    let before = f.db.metrics().unwrap().commit_seq;
    let request = write_request(
        "POST",
        "/v1/resources",
        "denied-update",
        serde_json::json!({
            "id":"resource",
            "expected_version":1,
            "payload":{"kind":"resource","iri":"urn:unauthorized-update","scope":"test"}
        }),
    );
    let response = writer_app(&f).oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(f.db.metrics().unwrap().commit_seq, before);
    assert_eq!(
        f.db.resource("tenant-a", "resource", None).unwrap().version,
        1
    );
}

#[tokio::test]
async fn active_controller_denies_resource_delete_without_current_label_write_rule() {
    let f = fixture();
    let before = f.db.metrics().unwrap().commit_seq;
    let request = write_request(
        "DELETE",
        "/v1/resources/resource",
        "denied-delete",
        serde_json::json!({"expected_version":1,"reason":"unauthorized"}),
    );
    let response = writer_app(&f).oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(f.db.metrics().unwrap().commit_seq, before);
    assert_eq!(
        f.db.resource("tenant-a", "resource", None).unwrap().version,
        1
    );
}

#[tokio::test]
async fn denied_target_is_checked_before_reference_and_version_errors() {
    let f = fixture();
    let app = writer_app(&f);
    let before = f.db.metrics().unwrap().commit_seq;
    let update = write_request(
        "POST",
        "/v1/resources",
        "denied-before-reference",
        serde_json::json!({
            "id":"chunk",
            "expected_version":1,
            "payload":{"kind":"chunk","artifact_id":"missing-artifact","locator":"line:1","text":"cannot inspect"}
        }),
    );
    assert_eq!(
        app.clone().oneshot(update).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    let delete = write_request(
        "DELETE",
        "/v1/resources/resource",
        "denied-before-version",
        serde_json::json!({"expected_version":42,"reason":"cannot inspect"}),
    );
    assert_eq!(
        app.oneshot(delete).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(f.db.metrics().unwrap().commit_seq, before);
}

#[tokio::test]
async fn committed_create_replay_rechecks_current_policy_before_returning_receipt() {
    let f = fixture();
    super::creation::activate_creation_policy(&f);
    let app = creator_app(&f);
    let request = || {
        Request::builder()
            .method("POST")
            .uri("/v1/resources")
            .header("authorization", "Bearer creator-key")
            .header("content-type", "application/json")
            .header("idempotency-key", "replay-after-policy-revoke")
            .header(PURPOSE_HEADER, "research")
            .header(WORKSPACE_HEADER, "space-a")
            .body(Body::from(
                serde_json::json!({"id":"replay-target","payload":{"kind":"resource","iri":"urn:replay-target","scope":"test"}}).to_string(),
            ))
            .unwrap()
    };
    assert_eq!(
        app.clone().oneshot(request()).await.unwrap().status(),
        StatusCode::CREATED
    );
    f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    let policy_path = f.root.path().join("policy-revoke-write.json");
    private(&policy_path, policy(3, "allow", true));
    f.control
        .publish_policy_file(
            &f.db,
            "tenant-a",
            &policy_path,
            ObjectPolicyFilePublishOptions {
                expected_generation: Some(2),
                idempotency_key: "policy-revoke-write",
                bootstrap: false,
            },
            &mut f.control.operation_budget(),
        )
        .unwrap();
    f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    let before = f.db.metrics().unwrap().commit_seq;
    assert_eq!(
        app.oneshot(request()).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(f.db.metrics().unwrap().commit_seq, before);
}

#[tokio::test]
async fn current_label_write_rule_allows_update_delete_and_exact_replay_without_security_change() {
    let f = fixture();
    super::creation::activate_creation_policy(&f);
    let app = creator_app(&f);
    let before = f.db.metrics().unwrap().commit_seq;
    let update = request_for(
        "creator-key",
        "POST",
        "/v1/resources",
        "allowed-update",
        serde_json::json!({
            "id":"resource",
            "expected_version":1,
            "payload":{"kind":"resource","iri":"urn:allowed-update","scope":"test"}
        }),
    );
    let response = app.clone().oneshot(update).await.unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let updated: ManagedWriteResponse =
        serde_json::from_slice(&to_bytes(response.into_body(), 16 * 1024).await.unwrap()).unwrap();
    assert_eq!((updated.version, updated.commit_seq), (2, before + 1));
    let durable = f.db.test_integration_record(updated.commit_seq).unwrap();
    assert_eq!(durable.format_version, 2);
    assert_eq!(
        serde_json::to_value(&durable.operation).unwrap()["type"],
        "write_authorized_resource"
    );
    let deleted = || {
        request_for(
            "creator-key",
            "DELETE",
            "/v1/resources/resource",
            "allowed-delete",
            serde_json::json!({"expected_version":2,"reason":"done"}),
        )
    };
    let response = app.clone().oneshot(deleted()).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let receipt: ManagedWriteResponse =
        serde_json::from_slice(&to_bytes(response.into_body(), 16 * 1024).await.unwrap()).unwrap();
    assert_eq!((receipt.version, receipt.commit_seq), (3, before + 2));
    let durable = f.db.test_integration_record(receipt.commit_seq).unwrap();
    assert_eq!(durable.format_version, 2);
    assert_eq!(
        serde_json::to_value(&durable.operation).unwrap()["type"],
        "write_authorized_resource"
    );
    assert!(matches!(
        f.db.resource("tenant-a", "resource", None),
        Err(crate::Error::NotFound)
    ));
    let response = app.oneshot(deleted()).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let replay: ManagedWriteResponse =
        serde_json::from_slice(&to_bytes(response.into_body(), 16 * 1024).await.unwrap()).unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, receipt.commit_seq);
    assert_eq!(f.db.metrics().unwrap().commit_seq, before + 2);
    f.db.verify().unwrap();
    f.db.checkpoint().unwrap();
    let backup = f.root.path().join("authorized-delete-backup");
    f.db.backup(&backup).unwrap();
    let restored = Database::open(fixture_database_config(&backup)).unwrap();
    assert!(matches!(
        restored.resource("tenant-a", "resource", None),
        Err(crate::Error::NotFound)
    ));
    restored.verify().unwrap();
}

#[tokio::test]
async fn authorized_resource_tail_recovery_rejects_tampering_before_storage_publication() {
    let f = fixture();
    super::creation::activate_creation_policy(&f);
    f.db.checkpoint().unwrap();
    let baseline = f.root.path().join("authorized-write-baseline");
    f.db.backup(&baseline).unwrap();

    let response = creator_app(&f)
        .oneshot(request_for(
            "creator-key",
            "POST",
            "/v1/resources",
            "authorized-recovery-update",
            serde_json::json!({
                "id":"resource",
                "expected_version":1,
                "payload":{"kind":"resource","iri":"urn:authorized-recovery","scope":"test"}
            }),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let receipt: ManagedWriteResponse =
        serde_json::from_slice(&to_bytes(response.into_body(), 16 * 1024).await.unwrap()).unwrap();
    let valid = f.db.test_integration_record(receipt.commit_seq).unwrap();
    let memory_before =
        f.db.metrics()
            .unwrap()
            .resource_governor
            .retained_memory
            .used;
    assert!(
        f.db.test_prepare_resource_write_without_capacity(&valid)
            .is_err()
    );
    assert_eq!(
        f.db.metrics()
            .unwrap()
            .resource_governor
            .retained_memory
            .used,
        memory_before
    );

    let durable = DurableRecord::Integration(Box::new(valid.clone()));
    let payload = serde_json::to_vec(&durable).unwrap();
    let plan = crate::security_wire::preflight(&payload).unwrap();
    let required = plan.owned_bytes.unwrap();
    let parent = SharedMemoryBudget::new(required);
    let decoded =
        crate::security_wire::decode_with(&payload, |bytes| parent.reserve(bytes)).unwrap();
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), payload);
    assert_eq!(parent.usage().used, required);
    drop(decoded);
    assert_eq!(parent.usage().used, 0);
    let mut wrong_pair = serde_json::to_value(&durable).unwrap();
    wrong_pair["format_version"] = serde_json::json!(1);
    assert!(crate::security_wire::preflight(&serde_json::to_vec(&wrong_pair).unwrap()).is_err());
    let mut oversized_proof = serde_json::to_value(&durable).unwrap();
    oversized_proof["operation"]["authorization"]["proof"] = serde_json::json!(vec![""; 258]);
    let oversized_proof = serde_json::to_vec(&oversized_proof).unwrap();
    let required = crate::security_wire::preflight(&oversized_proof)
        .unwrap()
        .owned_bytes
        .unwrap();
    let parent = SharedMemoryBudget::new(required);
    assert!(
        crate::security_wire::decode_with(&oversized_proof, |bytes| parent.reserve(bytes)).is_err()
    );
    assert_eq!(parent.usage().used, 0);

    let valid_root = tempfile::tempdir().unwrap();
    copy_tree(&baseline, valid_root.path()).unwrap();
    let (mut wal, _) = Wal::open(valid_root.path()).unwrap();
    wal.append(&DurableRecord::Integration(Box::new(valid.clone())))
        .unwrap();
    drop(wal);
    let recovered = Database::open(fixture_database_config(valid_root.path())).unwrap();
    assert_eq!(
        recovered
            .resource("tenant-a", "resource", None)
            .unwrap()
            .version,
        2
    );
    assert!(
        f.db.test_transfer_resource_write_admission(&recovered, &valid)
            .is_err()
    );
    recovered.verify().unwrap();
    drop(recovered);

    let faults = [
        "proof",
        "policy",
        "identity",
        "business-predecessor",
        "label-predecessor",
        "request-digest",
        "audit-subject",
    ];
    for (fault, name) in faults.into_iter().enumerate() {
        let root = tempfile::tempdir().unwrap();
        copy_tree(&baseline, root.path()).unwrap();
        let manifest = root.path().join("base/MANIFEST.json");
        let before = fs::read(&manifest).unwrap();
        let mut record = valid.clone();
        let IntegrationOperation::WriteAuthorizedResource { authorization, .. } =
            &mut record.operation
        else {
            panic!("authorized resource fixture")
        };
        match fault {
            0 => authorization.proof.push("YmFk".into()),
            1 => authorization.policy_digest[0] ^= 1,
            2 => authorization.identity_generation += 1,
            3 => authorization.expected_object_commit += 1,
            4 => authorization.expected_label_revision += 1,
            5 => record.request_digest = Some("00".repeat(32)),
            6 => record.audit.subject = "forged-subject".into(),
            _ => unreachable!(),
        }
        let (mut wal, _) = Wal::open(root.path()).unwrap();
        wal.append(&DurableRecord::Integration(Box::new(record)))
            .unwrap();
        drop(wal);
        assert!(
            Database::open(fixture_database_config(root.path())).is_err(),
            "fault {name}"
        );
        assert_eq!(fs::read(&manifest).unwrap(), before, "fault {name}");
    }
}

#[tokio::test]
async fn authorized_resource_write_installs_as_one_managed_replica_tail() {
    let f = fixture();
    super::creation::activate_creation_policy(&f);
    f.db.checkpoint().unwrap();
    let backup = f.root.path().join("authorized-replica-seed");
    let seed_head = f.db.backup(&backup).unwrap().commit_seq;
    let lineage = LineageId::parse("authorized-resource-lineage").unwrap();
    let source_id = SourceId::parse("authorized-resource-source").unwrap();
    f.db.enable_replication_source(ReplicationSourceEnableRequest {
        backup_directory: backup.clone(),
        lineage_id: lineage.clone(),
        source_id: source_id.clone(),
        term: 1,
    })
    .unwrap();
    let mut replica_config = fixture_database_config(&f.root.path().join("authorized-replica"));
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let seed = Database::initialize_managed_replica(
        replica_config.clone(),
        ManagedReplicaSeedRequest {
            backup_directory: backup,
            lineage_id: lineage,
            source_id,
            term: 1,
        },
    )
    .unwrap();
    assert_eq!(seed.installed_head, seed_head);

    let response = creator_app(&f)
        .oneshot(request_for(
            "creator-key",
            "POST",
            "/v1/resources",
            "authorized-replica-update",
            serde_json::json!({
                "id":"resource",
                "expected_version":1,
                "payload":{"kind":"resource","iri":"urn:authorized-replica","scope":"test"}
            }),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let receipt: ManagedWriteResponse =
        serde_json::from_slice(&to_bytes(response.into_body(), 16 * 1024).await.unwrap()).unwrap();
    assert_eq!(receipt.commit_seq, seed_head + 1);
    let package =
        f.db.export_replication_package(
            ReplicationExportRequest {
                last_commit_seq: None,
                target_page_bytes: 16 * 1024,
                maximum_pages: 32,
                maximum_payload_bytes: 1024 * 1024,
                encoding: ReplicationExportEncoding::raw(),
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        (package.first_commit_seq, package.last_commit_seq),
        (receipt.commit_seq, receipt.commit_seq)
    );
    let packages = LocalPackageStore::open(
        f.root.path().join("db/replication"),
        DeviceIoGovernor::new(replica_config.resources.io.clone()).unwrap(),
        replica_config.replication,
    )
    .unwrap();
    let installed = Database::install_managed_replica(
        replica_config.clone(),
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: receipt.commit_seq,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    assert_eq!(
        (installed.installed_head, installed.records),
        (receipt.commit_seq, 1)
    );
    let replica = Database::open_managed_replica(replica_config).unwrap();
    assert_eq!(
        replica
            .resource("tenant-a", "resource", None)
            .unwrap()
            .version,
        2
    );
    replica.verify().unwrap();
}

#[tokio::test]
async fn current_label_write_rule_authorizes_each_other_resource_kind() {
    let f = fixture();
    super::creation::activate_creation_policy(&f);
    let app = creator_app(&f);
    let before = f.db.metrics().unwrap().commit_seq;
    for (offset, id, payload) in [
        (
            1,
            "entity",
            serde_json::json!({"kind":"entity","canonical_id":"urn:entity","entity_type":"test","state":"updated"}),
        ),
        (
            2,
            "artifact",
            serde_json::json!({"kind":"artifact","uri":"urn:artifact","content_digest":format!("sha256:{}", "ab".repeat(32)),"mime_type":"application/json"}),
        ),
        (
            3,
            "chunk",
            serde_json::json!({"kind":"chunk","artifact_id":"artifact","locator":"line:1","text":"updated text"}),
        ),
    ] {
        let response = app
            .clone()
            .oneshot(request_for(
                "creator-key",
                "POST",
                "/v1/resources",
                &format!("update-{id}"),
                serde_json::json!({"id":id,"expected_version":1,"payload":payload}),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED, "{id}");
        let receipt: ManagedWriteResponse =
            serde_json::from_slice(&to_bytes(response.into_body(), 16 * 1024).await.unwrap())
                .unwrap();
        assert_eq!((receipt.version, receipt.commit_seq), (2, before + offset));
        assert_eq!(f.db.resource("tenant-a", id, None).unwrap().version, 2);
    }
    f.db.verify().unwrap();
}

#[tokio::test]
async fn authenticated_workspace_cannot_write_another_workspace_label() {
    let f = fixture();
    super::creation::activate_creation_policy(&f);
    let path = f.root.path().join("policy-cross-workspace.json");
    let mut document: serde_json::Value = serde_json::from_str(&policy(3, "allow", true)).unwrap();
    document["rules"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({
            "id":"creator-any-workspace",
            "effect":"allow",
            "actions":["resource.write"],
            "selector":{"subjects":["creator"],"purposes":["research"]},
            "fields":{"all":true,"names":[]}
        }));
    private(&path, document.to_string());
    f.control
        .publish_policy_file(
            &f.db,
            "tenant-a",
            &path,
            ObjectPolicyFilePublishOptions {
                expected_generation: Some(2),
                idempotency_key: "cross-workspace-policy",
                bootstrap: false,
            },
            &mut f.control.operation_budget(),
        )
        .unwrap();
    f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    let keys = ApiKeys::parse(
        "creator-key=tenant-a|subject=creator|allow=resource.write|workspaces=space-a+space-b|purposes=research|policy_generation=7",
    )
    .unwrap();
    let app = router_with_runtime_security(
        f.db.clone(),
        keys.authorizer(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(f.control.clone()),
            ..Default::default()
        },
    );
    let before = f.db.metrics().unwrap().commit_seq;
    let mut request = request_for(
        "creator-key",
        "POST",
        "/v1/resources",
        "cross-workspace-update",
        serde_json::json!({
            "id":"resource",
            "expected_version":1,
            "payload":{"kind":"resource","iri":"urn:cross-workspace","scope":"test"}
        }),
    );
    request
        .headers_mut()
        .insert(WORKSPACE_HEADER, "space-b".parse().unwrap());
    assert_eq!(
        app.oneshot(request).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(f.db.metrics().unwrap().commit_seq, before);
}

#[tokio::test]
async fn active_controller_rejects_update_of_legacy_unlabeled_resource() {
    let f = fixture();
    super::creation::activate_creation_policy(&f);
    let before = f.db.metrics().unwrap().commit_seq;
    let response = creator_app(&f)
        .oneshot(request_for(
            "creator-key",
            "POST",
            "/v1/resources",
            "unlabeled-update",
            serde_json::json!({
                "id":"unlabeled",
                "expected_version":1,
                "payload":{"kind":"resource","iri":"urn:unlabeled-update","scope":"test"}
            }),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(f.db.metrics().unwrap().commit_seq, before);
}

#[tokio::test]
async fn current_denied_label_rejects_update_and_existing_receipt_replay() {
    let f = fixture();
    super::creation::activate_creation_policy(&f);
    let app = creator_app(&f);
    let update = || {
        request_for(
            "creator-key",
            "POST",
            "/v1/resources",
            "before-label-denial",
            serde_json::json!({
                "id":"resource",
                "expected_version":1,
                "payload":{"kind":"resource","iri":"urn:before-label-denial","scope":"test"}
            }),
        )
    };
    assert_eq!(
        app.clone().oneshot(update()).await.unwrap().status(),
        StatusCode::CREATED
    );
    let target = ObjectLabelTarget {
        kind: ObjectKind::Resource,
        id: "resource".into(),
    };
    let principal = super::creation::label_admin();
    let lease =
        f.db.current_object_labels(&principal, &target, 30_000)
            .unwrap();
    let old = lease.labels(&f.db).unwrap().clone();
    drop(lease);
    let mut metadata = old.metadata;
    metadata.denied = true;
    f.db.update_object_labels(
        &principal,
        "deny-resource-write",
        &ObjectLabelUpdateRequest {
            target,
            expected_object_version: 2,
            expected_object_commit: f
                .db
                .resource("tenant-a", "resource", None)
                .unwrap()
                .system_from,
            expected_revision: Some(old.revision),
            metadata,
            deadline_ms: 30_000,
        },
    )
    .unwrap();
    f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    let before = f.db.metrics().unwrap().commit_seq;
    assert_eq!(
        app.clone().oneshot(update()).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        app.oneshot(request_for(
            "creator-key",
            "DELETE",
            "/v1/resources/resource",
            "after-label-denial-delete",
            serde_json::json!({"expected_version":2,"reason":"denied"}),
        ))
        .await
        .unwrap()
        .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(f.db.metrics().unwrap().commit_seq, before);
}

#[tokio::test]
async fn current_label_kind_cannot_be_reinterpreted_by_update_payload() {
    let f = fixture();
    super::creation::activate_creation_policy(&f);
    let before = f.db.metrics().unwrap().commit_seq;
    let response = creator_app(&f)
        .oneshot(request_for(
            "creator-key",
            "POST",
            "/v1/resources",
            "kind-switch",
            serde_json::json!({
                "id":"resource",
                "expected_version":1,
                "payload":{"kind":"entity","canonical_id":"urn:kind-switch","entity_type":"test","state":"active"}
            }),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(f.db.metrics().unwrap().commit_seq, before);
}

#[tokio::test]
async fn source_failure_before_update_preserves_head_and_original_key_for_retry() {
    let f = fixture();
    super::creation::activate_creation_policy(&f);
    let app = creator_app(&f);
    let head = fs::read_dir(f.root.path().join("source"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap()
        .join("HEAD");
    let saved = head.with_extension("saved");
    let request = || {
        request_for(
            "creator-key",
            "POST",
            "/v1/resources",
            "source-failed-update",
            serde_json::json!({
                "id":"resource",
                "expected_version":1,
                "payload":{"kind":"resource","iri":"urn:source-retry","scope":"test"}
            }),
        )
    };
    let before = f.db.metrics().unwrap().commit_seq;
    fs::rename(&head, &saved).unwrap();
    assert_eq!(
        f.control
            .refresh(&f.db, &AtomicBool::new(false))
            .unwrap()
            .failed,
        1
    );
    fs::rename(&saved, &head).unwrap();
    let response = app.clone().oneshot(request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(f.db.metrics().unwrap().commit_seq, before);
    f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    let response = app.oneshot(request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let receipt: ManagedWriteResponse =
        serde_json::from_slice(&to_bytes(response.into_body(), 16 * 1024).await.unwrap()).unwrap();
    assert!(!receipt.idempotent_replay);
    assert_eq!(receipt.commit_seq, before + 1);
}

#[tokio::test]
async fn source_failure_after_storage_prepare_rejects_authorized_update_before_wal() {
    let f = fixture();
    super::creation::activate_creation_policy(&f);
    let app = creator_app(&f);
    let head = fs::read_dir(f.root.path().join("source"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap()
        .join("HEAD");
    let saved = head.with_extension("prepared-saved");
    let request = || {
        request_for(
            "creator-key",
            "POST",
            "/v1/resources",
            "prepared-source-failed-update",
            serde_json::json!({
                "id":"resource",
                "expected_version":1,
                "payload":{"kind":"resource","iri":"urn:prepared-source-retry","scope":"test"}
            }),
        )
    };
    let before = f.db.metrics().unwrap().commit_seq;
    let (entered, release) = f.db.arm_integration_storage_prepared_pause();
    let pending_app = app.clone();
    let write = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(pending_app.oneshot(request()))
            .unwrap()
    });
    entered.recv_timeout(Duration::from_secs(30)).unwrap();
    fs::rename(&head, &saved).unwrap();
    assert!(
        f.control
            .current_source()
            .unwrap()
            .refresh_tenant("tenant-a", &mut f.control.operation_budget())
            .is_err()
    );
    fs::rename(&saved, &head).unwrap();
    release.send(()).unwrap();
    assert_eq!(
        write.join().unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(f.db.metrics().unwrap().commit_seq, before);
    assert!(f.db.is_ready());
    assert_eq!(
        f.db.resource("tenant-a", "resource", None).unwrap().version,
        1
    );
    assert_eq!(
        f.control
            .refresh(&f.db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    let response = app.oneshot(request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let receipt: ManagedWriteResponse =
        serde_json::from_slice(&to_bytes(response.into_body(), 16 * 1024).await.unwrap()).unwrap();
    assert!(!receipt.idempotent_replay);
    assert_eq!(receipt.commit_seq, before + 1);
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
async fn authorized_resource_update_recovers_at_every_wal_process_exit_boundary() {
    use cognivium_wal::{FaultAction, FaultController, FaultPoint};

    const ROOT: &str = "COGNIVIUM_AUTHORIZED_WRITE_FAULT_ROOT";
    const INDEX: &str = "COGNIVIUM_AUTHORIZED_WRITE_FAULT_INDEX";
    if let Some(root) = std::env::var_os(ROOT) {
        let root = std::path::PathBuf::from(root);
        let index = std::env::var(INDEX).unwrap().parse::<usize>().unwrap();
        let faults = FaultController::default();
        let mut config = fixture_database_config(&root.join("db"));
        config.wal_faults = Some(faults.clone());
        let db = Arc::new(Database::open(config).unwrap());
        let control = db
            .prepare_object_security_anchor_control(
                &root.join("control.json"),
                &mut ObjectSecurityAnchorControl::startup_budget(),
            )
            .unwrap();
        assert_eq!(
            control
                .refresh(&db, &AtomicBool::new(false))
                .unwrap()
                .current,
            1
        );
        let writer = ApiKeys::parse(
            "creator-key=tenant-a|subject=creator|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
        )
        .unwrap();
        let app = router_with_runtime_security(
            db,
            writer.authorizer(),
            2 * 1024 * 1024,
            RouterRuntimeSecurity {
                object_security: Some(control),
                ..Default::default()
            },
        );
        faults
            .arm(FaultPoint::APPEND[index], 1, FaultAction::Exit)
            .unwrap();
        let _ = app
            .oneshot(request_for(
                "creator-key",
                "POST",
                "/v1/resources",
                "authorized-exit-update",
                serde_json::json!({
                    "id":"resource",
                    "expected_version":1,
                    "payload":{"kind":"resource","iri":"urn:authorized-exit","scope":"test"}
                }),
            ))
            .await;
        std::process::exit(91);
    }

    for (index, point) in FaultPoint::APPEND.into_iter().enumerate() {
        let f = fixture();
        super::creation::activate_creation_policy(&f);
        let before = f.db.metrics().unwrap().commit_seq;
        let Fixture {
            root,
            db,
            control,
            identity,
        } = f;
        drop(control);
        drop(identity);
        drop(db);
        let status = cognivium_testkit::process::run(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "api::resource_point::tests::write_admission::authorized_resource_update_recovers_at_every_wal_process_exit_boundary",
                    "--nocapture",
                ])
                .env(ROOT, root.path())
                .env(INDEX, index.to_string()),
        )
        .unwrap();
        assert_eq!(status.code(), Some(86), "{point:?}");
        let recovered = Database::open(fixture_database_config(&root.path().join("db"))).unwrap();
        let committed = matches!(
            point,
            FaultPoint::FrameWritten
                | FaultPoint::BeforeDataSync
                | FaultPoint::DataSynced
                | FaultPoint::BeforeInstall
                | FaultPoint::Installed
        );
        assert_eq!(
            recovered.metrics().unwrap().commit_seq,
            before + u64::from(committed),
            "{point:?}"
        );
        assert_eq!(
            recovered
                .resource("tenant-a", "resource", None)
                .unwrap()
                .version,
            1 + u64::from(committed),
            "{point:?}"
        );
        if committed {
            assert!(matches!(
                recovered
                    .test_integration_record(before + 1)
                    .unwrap()
                    .operation,
                IntegrationOperation::WriteAuthorizedResource { .. }
            ));
        }
        recovered.verify().unwrap();
    }
}
