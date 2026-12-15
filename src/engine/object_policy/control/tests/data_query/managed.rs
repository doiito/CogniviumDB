use super::*;
use cognivium_replication_api::{LineageId, SourceId};
use cognivium_replication_local::LocalPackageStore;
use cognivium_resource_governor::DeviceIoGovernor;
use tower::ServiceExt;

#[tokio::test]
async fn actual_managed_business_only_switch_invalidates_old_result_on_unchanged_security_head() {
    let (root, writer, publisher) = data_fixture();
    let backup = root.path().join("seed");
    writer.checkpoint().unwrap();
    writer.backup(&backup).unwrap();
    writer
        .enable_replication_source(ReplicationSourceEnableRequest {
            backup_directory: backup.clone(),
            lineage_id: LineageId::parse("data-lineage").unwrap(),
            source_id: SourceId::parse("data-writer").unwrap(),
            term: 1,
        })
        .unwrap();
    let mut config = test_config::bounded_database_fixture(&root.path().join("managed"));
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    Database::initialize_managed_replica(
        config.clone(),
        ManagedReplicaSeedRequest {
            backup_directory: backup,
            lineage_id: LineageId::parse("data-lineage").unwrap(),
            source_id: SourceId::parse("data-writer").unwrap(),
            term: 1,
        },
    )
    .unwrap();
    let service = ManagedReplicaService::open(config.clone()).unwrap();
    let before = service.acquire().unwrap();
    let update:ResourceWriteRequest=serde_json::from_value(serde_json::json!({"id":"guarded","expected_version":1,"payload":{"kind":"resource","iri":"urn:guarded-updated","scope":"test"}})).unwrap();
    let keys = ApiKeys::parse(
        "governed-writer=tenant-a|subject=writer|allow=resource.write|policy_generation=7",
    )
    .unwrap();
    let app = crate::api::router_with_runtime_security(
        writer.clone(),
        keys.authorizer(),
        1024 * 1024,
        crate::api::RouterRuntimeSecurity {
            readiness: None,
            transport: None,
            object_security: Some(publisher.clone()),
        },
    );
    assert_eq!(
        publisher
            .refresh(&writer, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    publisher
        .check_data_tenant(
            &writer,
            "tenant-a",
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let response = app
        .oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri("/v1/resources")
                .header("authorization", "Bearer governed-writer")
                .header("idempotency-key", "business-update")
                .header("content-type", "application/json")
                .body(axum::body::Body::from(serde_json::to_vec(&update).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    if status != axum::http::StatusCode::CREATED {
        let body = axum::body::to_bytes(response.into_body(), 8 * 1024)
            .await
            .unwrap();
        panic!(
            "managed business-only update returned {status}: {}",
            String::from_utf8_lossy(&body)
        );
    }
    assert_eq!(
        publisher
            .refresh(&writer, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    check(&publisher, &writer).unwrap();
    writer
        .export_replication_package(
            ReplicationExportRequest {
                target_page_bytes: 16 * 1024,
                maximum_pages: 32,
                maximum_payload_bytes: 1024 * 1024,
                ..Default::default()
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap()
        .unwrap();
    let packages = LocalPackageStore::open(
        writer.config.data_dir.join("replication"),
        DeviceIoGovernor::new(config.resources.io.clone()).unwrap(),
        config.replication,
    )
    .unwrap();
    let head = writer.metrics().unwrap().commit_seq;
    Database::install_managed_replica(
        config.clone(),
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: head,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    assert!(service.refresh().unwrap().switched);
    let current = service.acquire().unwrap();
    // Bulk seed/install/open precede the bounded data request. Both actual
    // managed instances coexist; the controller still binds the old instance.
    let path = root.path().join("observe.json");
    private(&path, document(root.path(), "observe").to_string());
    let control = before
        .database()
        .prepare_object_security_anchor_control(
            &path,
            &mut ObjectSecurityAnchorControl::startup_budget(),
        )
        .unwrap();
    assert_eq!(
        control
            .refresh(before.database(), &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    let original_source = control.current_source().unwrap();
    let admin = ObjectPolicyPrincipal::authenticated(
        "tenant-a",
        "admin",
        7,
        [17; 32],
        ObjectPolicyRequestScope {
            agent: None,
            purpose: None,
            workspace: None,
        },
    )
    .unwrap();
    let policy_lease = before
        .database()
        .current_object_policy(&admin, 30_000)
        .unwrap();
    let label_admin = ObjectLabelPrincipal::authenticated(
        "tenant-a",
        "admin",
        7,
        [18; 32],
        ObjectLabelCapabilities {
            read: true,
            manage: false,
        },
        ObjectLabelRequestScope {
            context: ObjectPolicyRequestScope {
                agent: None,
                purpose: None,
                workspace: None,
            },
            constraints: ObjectLabelConstraints::default(),
            expires_at: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    let label_lease = before
        .database()
        .current_object_labels(&label_admin, &target(), 30_000)
        .unwrap();
    let bootstrap = before.database().trusted_host_security_anchor_bootstrap();
    let maintenance = before
        .database()
        .trusted_host_security_history_maintenance();
    let mut ctx = reader(before.database(), control.clone(), None).unwrap();
    let result = before
        .database()
        .resource_with_security_context(&mut ctx, &target())
        .unwrap();
    let original = original_source
        .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
        .unwrap();
    assert!(
        before
            .database()
            .resource_governor
            .retained_memory()
            .shares_account(current.database().resource_governor.retained_memory())
    );
    let current_policy = current
        .database()
        .current_object_policy(&admin, 30_000)
        .unwrap();
    assert_eq!(
        policy_lease.security_state(before.database()).unwrap(),
        current_policy.security_state(current.database()).unwrap()
    );
    assert!(
        matches!(policy_lease.security_state(current.database()),Err(Error::CodedConflict {code,..}) if code=="OBJECT_POLICY_DATABASE_MISMATCH")
    );
    assert!(label_lease.labels(before.database()).is_ok());
    assert!(
        matches!(label_lease.labels(current.database()),Err(Error::Conflict(message)) if message.contains("another database"))
    );
    assert!(
        matches!(current.database().initialize_object_security_anchor_source(&bootstrap,&root.path().join("foreign-source"),&ObjectSecurityAnchorAuthority::trusted_host("control-a").unwrap(),Duration::from_secs(30),&mut control.operation_budget()),Err(Error::CodedConflict {code,..}) if code=="OBJECT_SECURITY_ANCHOR_REJECTED")
    );
    assert!(!root.path().join("foreign-source").exists());
    assert!(
        matches!(current.database().backfill_object_security_history(&maintenance,&admin,&mut control.operation_budget()),Err(Error::CodedConflict {code,..}) if code=="OBJECT_SECURITY_HISTORY_DATABASE_MISMATCH")
    );
    assert_eq!(
        control
            .refresh(current.database(), &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    original_source
        .verify_current(
            "tenant-a",
            &original,
            Instant::now() + Duration::from_secs(30),
        )
        .unwrap();
    assert!(result.value(before.database()).is_err());
    let mut fresh = reader(current.database(), control, None).unwrap();
    let fresh_result = current
        .database()
        .resource_with_security_context(&mut fresh, &target())
        .unwrap();
    assert_eq!(fresh_result.value(current.database()).unwrap().version, 2);
}
