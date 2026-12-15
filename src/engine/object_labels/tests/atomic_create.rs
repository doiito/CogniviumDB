use super::*;
use cognivium_policy_floor::{
    PolicyFloor, SecurityStateFloor,
    directory::{AnchorState, CachedAnchorState},
};
use cognivium_replication_api::{LineageId, SourceId};

pub(super) fn published_first_create() -> (Database, tempfile::TempDir, IntegrationRecord) {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(
        &root.path().join("source"),
    ))
    .unwrap();
    let principal =
        ObjectPolicyPrincipal::bootstrap("tenant-a", "operator", 7, [0x51; 32], scope(None))
            .unwrap();
    let document = json!({
        "format":"cognivium.object-policy.v1",
        "tenant":"tenant-a",
        "generation":1,
        "rules":[{"id":"label-admin","effect":"allow","actions":["security.labels.read","security.labels.manage"],"selector":{"subjects":["label-admin"]},"fields":{"all":true,"names":[]}}],
        "create_defaults":{
            "classification":"internal",
            "source":"tenant-config",
            "labels":{"review":"pending"}
        }
    })
    .to_string();
    db.publish_object_policy(
        &principal,
        "defaults",
        &ObjectPolicyPublishRequest {
            document,
            expected_generation: None,
            deadline_ms: 30_000,
        },
    )
    .unwrap();
    let mut record = wire::atomic_fixture();
    let state = db.state.read().unwrap();
    let security = state
        .object_policies
        .security_state("tenant-a")
        .unwrap()
        .unwrap();
    drop(state);
    let policy = db
        .load_current_object_policy("tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap()
        .unwrap();
    record.commit_seq = 2;
    record.audit.commit_seq = 2;
    record.outbox.as_mut().unwrap().commit_seq = 2;
    let IntegrationOperation::CreateLabeledResource {
        object,
        application,
        security_outbox,
    } = &mut record.operation
    else {
        panic!("atomic fixture")
    };
    object.system_from = 2;
    application.value.object_commit = 2;
    application.value.commit_seq = 2;
    application.predecessor = security.predecessor();
    application.policy_generation = policy.generation();
    application.policy_digest = policy.digest();
    security_outbox.commit_seq = 2;
    (db, root, record)
}

pub(in crate::engine) fn try_commit_created(
    db: &Database,
    record: IntegrationRecord,
) -> Result<ManagedWriteResponse> {
    let guard = db.lock_commit()?;
    let receipt = db
        .commit_integration_with_resources(
            "tenant-a",
            &record.idempotency_key,
            record.operation,
            "resource.create_labeled",
            "resource.changed",
            "r",
            1,
            "writer-a",
            record.request_digest,
            Some(Deadline::after(Duration::from_secs(30))),
            None,
            None,
            None,
            None,
        )
        .map(|pair| pair.0);
    drop(guard);
    receipt
}

fn commit_created(db: &Database, record: IntegrationRecord) -> ManagedWriteResponse {
    try_commit_created(db, record).unwrap()
}

#[test]
fn atomic_first_create_advances_full_chain_but_preserves_decision_epoch() {
    let (db, root, record) = published_first_create();
    let (before, epoch) = {
        let state = db.state.read().unwrap();
        (
            state
                .object_policies
                .security_state("tenant-a")
                .unwrap()
                .unwrap(),
            state
                .object_policies
                .decision_epoch("tenant-a")
                .unwrap()
                .unwrap(),
        )
    };
    assert_eq!(before, epoch);
    commit_created(&db, record);
    let state = db.state.read().unwrap();
    let after = state
        .object_policies
        .security_state("tenant-a")
        .unwrap()
        .unwrap();
    assert_eq!(after.generation(), before.generation() + 1);
    assert_ne!(after.digest(), before.digest());
    assert_eq!(
        state.object_policies.decision_epoch("tenant-a").unwrap(),
        Some(epoch)
    );
    drop(state);
    db.checkpoint().unwrap();
    let backup_root = tempfile::tempdir().unwrap();
    let backup = backup_root.path().join("backup");
    db.backup(&backup).unwrap();
    let parent = db.resource_governor.retained_memory().clone();
    drop(db);
    assert_eq!(parent.usage().used, 0);
    for directory in [root.path().join("source"), backup] {
        let reopened = Database::open(test_config::bounded_database_fixture(&directory)).unwrap();
        let state = reopened.state.read().unwrap();
        assert_eq!(
            state.object_policies.decision_epoch("tenant-a").unwrap(),
            Some(epoch)
        );
        assert_eq!(
            state
                .object_policies
                .security_state("tenant-a")
                .unwrap()
                .unwrap()
                .generation(),
            after.generation()
        );
        drop(state);
        reopened.verify().unwrap();
    }
}

#[test]
fn canonical_neutral_history_inspection_checks_actual_create_and_complete_base() {
    let (db, _root, record) = published_first_create();
    let before = db
        .state
        .read()
        .unwrap()
        .object_policies
        .security_state("tenant-a")
        .unwrap()
        .unwrap();
    let policy = db
        .load_current_object_policy("tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap()
        .unwrap();
    let observed = CachedAnchorState {
        floor: PolicyFloor {
            catalog_generation: 1,
            catalog_digest: [1; 32],
            policy_generation: policy.generation(),
            policy_digest: policy.digest(),
            security: Some(SecurityStateFloor {
                generation: before.generation(),
                digest: before.digest(),
            }),
            invalidation_epoch: 1,
            valid_until: Instant::now() + Duration::from_secs(20),
        },
        state: AnchorState {
            policy_generation: policy.generation(),
            policy_digest: policy.digest(),
            security: before.chain_state(),
        },
    };
    drop(policy);
    commit_created(&db, record);
    let work = || {
        ResourceBudget::new(
            10_000,
            128 * 1024 * 1024,
            Deadline::after(Duration::from_secs(20)),
        )
    };
    let inspected = db
        .inspect_neutral_security_history("tenant-a", observed, &mut work())
        .unwrap();
    assert_eq!(inspected.source, before.chain_state());
    assert_eq!(inspected.decision_epoch, before.chain_state());
    assert_eq!(inspected.native.generation, before.generation() + 1);
    let mut exhausted = ResourceBudget::new(
        1,
        128 * 1024 * 1024,
        Deadline::after(Duration::from_secs(20)),
    );
    let original_io = exhausted.remaining_io_bytes();
    assert!(
        db.inspect_neutral_security_history("tenant-a", observed, &mut exhausted)
            .is_err()
    );
    assert_eq!(exhausted.remaining_io_bytes(), original_io);

    let mut forged = observed;
    forged.state.security.labels_root[0] ^= 1;
    assert!(
        db.inspect_neutral_security_history("tenant-a", forged, &mut work())
            .is_err()
    );
    db.update_object_labels(
        &admin(),
        "after-create-restriction",
        &request(1, 2, Some(1), true),
    )
    .unwrap();
    assert!(
        db.inspect_neutral_security_history("tenant-a", observed, &mut work())
            .is_err()
    );
}

#[test]
fn first_create_prepares_one_policy_bound_security_root_and_authority_batch() {
    let (db, _root, record) = published_first_create();
    let parent = db.resource_governor.retained_memory();
    let before = parent.usage().used;
    let state = db.state.read().unwrap();
    let admission = state.object_policies.prepare_security(&record).unwrap();
    let link = admission.history_link("tenant-a").unwrap();
    assert_eq!(link.current.commit_seq, 2);
    drop(state);
    let authority = authority::AuthorityRepository::capture_authority(&db.storage, 1, 1).unwrap();
    let mut mutations = Vec::new();
    let review = authority::append_projection(
        &DurableRecord::Integration(Box::new(record.clone())),
        authority.as_ref(),
        &mut mutations,
        None,
        None,
        Some(parent),
        None,
    )
    .unwrap();
    let _review_owner = review.map(|review| review.finish(&mut mutations).unwrap());
    assert!(
        mutations.len() >= 3,
        "business, identity and label nodes must share a batch"
    );
    drop(admission);
    drop(mutations);
    assert_eq!(parent.usage().used, before);
    let mut state = db.state.write().unwrap();
    let admission = state.object_policies.prepare_security(&record).unwrap();
    persistence::apply_integration_record_with_admissions(
        &mut state,
        record,
        persistence::IntegrationApplyAdmissions {
            policy: Some(admission),
            ..persistence::IntegrationApplyAdmissions::default()
        },
    )
    .unwrap();
    assert_eq!(state.commit_seq, 2);
    assert_eq!(state.resource.resources["r"].version, 1);
    assert_eq!(state.delivery.outbox.len(), 3);
    assert_eq!(state.delivery.outbox[1].commit_seq, 2);
    assert_eq!(state.delivery.outbox[2].commit_seq, 2);
}

#[test]
fn first_create_rejects_unpublished_defaults_and_existing_identity() {
    let (db, _root, record) = published_first_create();
    let mut forged = record.clone();
    let IntegrationOperation::CreateLabeledResource { application, .. } = &mut forged.operation
    else {
        panic!("atomic fixture")
    };
    application.value.metadata.classification = Some("public".into());
    assert!(
        db.state
            .read()
            .unwrap()
            .object_policies
            .prepare_security(&forged)
            .is_err()
    );

    let request = ResourceWriteRequest {
        id: Some("r".into()),
        payload: match &record.operation {
            IntegrationOperation::CreateLabeledResource { object, .. } => object.payload.clone(),
            _ => unreachable!(),
        },
        attributes: match &record.operation {
            IntegrationOperation::CreateLabeledResource { object, .. } => object.attributes.clone(),
            _ => unreachable!(),
        },
        expected_version: None,
    };
    db.upsert_resource("tenant-a", "legacy-first", &request)
        .unwrap();
    let current = db.state.read().unwrap();
    let mut stale = record.clone();
    stale.commit_seq = 3;
    stale.audit.commit_seq = 3;
    stale.outbox.as_mut().unwrap().commit_seq = 3;
    let IntegrationOperation::CreateLabeledResource {
        object,
        application,
        security_outbox,
    } = &mut stale.operation
    else {
        panic!("atomic fixture")
    };
    object.system_from = 3;
    application.value.object_commit = 3;
    application.value.commit_seq = 3;
    application.predecessor = current
        .object_policies
        .security_state("tenant-a")
        .unwrap()
        .unwrap()
        .predecessor();
    security_outbox.commit_seq = 3;
    drop(current);
    let authority = authority::AuthorityRepository::capture_authority(&db.storage, 2, 2).unwrap();
    let mut mutations = Vec::new();
    assert!(
        append_created_nodes(
            &stale,
            authority.as_ref(),
            db.resource_governor.retained_memory(),
            &mut mutations
        )
        .is_err()
    );
    assert!(mutations.is_empty());
}

#[test]
fn first_create_uses_one_real_wal_record_and_replays_without_checkpoint() {
    let (db, root, record) = published_first_create();
    let receipt = commit_created(&db, record);
    assert_eq!((receipt.version, receipt.commit_seq), (1, 2));
    assert_eq!(db.outbox("tenant-a", 1, 1).unwrap().len(), 2);
    assert_eq!(db.verify().unwrap().security_labels_checked, 1);
    drop(db);
    let reopened = Database::open(test_config::bounded_database_fixture(
        &root.path().join("source"),
    ))
    .unwrap();
    assert_eq!(reopened.metrics().unwrap().commit_seq, 2);
    let label = reopened
        .current_object_labels(
            &admin(),
            &ObjectLabelTarget {
                kind: ObjectKind::Resource,
                id: "r".into(),
            },
            30_000,
        )
        .unwrap();
    assert_eq!(label.labels(&reopened).unwrap().object_commit, 2);
}

#[test]
fn format_two_atomic_create_installs_as_one_managed_replica_tail() {
    let (source, root, record) = published_first_create();
    let backup = root.path().join("backup");
    source.backup(&backup).unwrap();
    let lineage = LineageId::parse("atomic-create-lineage").unwrap();
    let source_id = SourceId::parse("atomic-create-source").unwrap();
    source
        .enable_replication_source(ReplicationSourceEnableRequest {
            backup_directory: backup.clone(),
            lineage_id: lineage.clone(),
            source_id: source_id.clone(),
            term: 1,
        })
        .unwrap();
    let mut config = test_config::bounded_database_fixture(&root.path().join("replica"));
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let seed = Database::initialize_managed_replica(
        config.clone(),
        ManagedReplicaSeedRequest {
            backup_directory: backup,
            lineage_id: lineage,
            source_id,
            term: 1,
        },
    )
    .unwrap();
    assert_eq!(seed.installed_head, 1);
    assert_eq!(commit_created(&source, record).commit_seq, 2);
    let batch = source
        .export_replication_package(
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
    assert_eq!((batch.first_commit_seq, batch.last_commit_seq), (2, 2));
    let io = cognivium_resource_governor::DeviceIoGovernor::new(
        cognivium_resource_governor::IoGovernorConfig::default(),
    )
    .unwrap();
    let packages = cognivium_replication_local::LocalPackageStore::open(
        root.path().join("source/replication"),
        io,
        config.replication,
    )
    .unwrap();
    let installed = Database::install_managed_replica(
        config.clone(),
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: 2,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    assert_eq!((installed.installed_head, installed.records), (2, 1));
    let replica = Database::open_managed_replica(config).unwrap();
    let label = replica
        .current_object_labels(
            &admin(),
            &ObjectLabelTarget {
                kind: ObjectKind::Resource,
                id: "r".into(),
            },
            30_000,
        )
        .unwrap();
    assert_eq!(label.labels(&replica).unwrap().object_commit, 2);
    assert_eq!(replica.outbox("tenant-a", 1, 1).unwrap().len(), 2);
    assert_eq!(replica.verify().unwrap().security_labels_checked, 1);
}

#[test]
fn malformed_format_two_tail_never_publishes_a_partial_resource_or_label() {
    for fault in 0..6 {
        let (db, root, mut record) = published_first_create();
        drop(db);
        let path = root.path().join("source");
        let mut storage_config = LocalStorageConfig::default();
        test_config::bounded_storage_fixture(&mut storage_config);
        let initial_head = LocalStorage::open_with_config(&path, storage_config.clone())
            .unwrap()
            .head()
            .unwrap();
        match fault {
            0 => {
                let IntegrationOperation::CreateLabeledResource { application, .. } =
                    &mut record.operation
                else {
                    unreachable!()
                };
                application.value.metadata.owner = Some("attacker".into());
            }
            1 => {
                let IntegrationOperation::CreateLabeledResource { application, .. } =
                    &mut record.operation
                else {
                    unreachable!()
                };
                application.value.metadata.classification = Some("public".into());
            }
            2 => {
                let IntegrationOperation::CreateLabeledResource { object, .. } =
                    &mut record.operation
                else {
                    unreachable!()
                };
                object.version = 2;
            }
            3 => {
                let IntegrationOperation::CreateLabeledResource {
                    security_outbox, ..
                } = &mut record.operation
                else {
                    unreachable!()
                };
                security_outbox.commit_seq = 3;
            }
            4 => {
                let IntegrationOperation::CreateLabeledResource { application, .. } =
                    &mut record.operation
                else {
                    unreachable!()
                };
                application.proof.push("YmFk".into());
            }
            5 => record.request_digest = Some("b".repeat(64)),
            _ => unreachable!(),
        }
        let (mut wal, _) = Wal::open(&path).unwrap();
        wal.append(&DurableRecord::Integration(Box::new(record)))
            .unwrap();
        drop(wal);
        assert!(
            Database::open(test_config::bounded_database_fixture(&path)).is_err(),
            "fault {fault}"
        );
        let storage = LocalStorage::open_with_config(&path, storage_config).unwrap();
        assert_eq!(storage.head().unwrap(), initial_head, "fault {fault}");
    }
}
