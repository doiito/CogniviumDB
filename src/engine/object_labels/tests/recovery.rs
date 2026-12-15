use super::*;
use cognivium_testkit::process::copy_tree;

pub(super) fn fixture() -> (tempfile::TempDir, Vec<DurableRecord>, DurableRecord) {
    let source = tempfile::tempdir().unwrap();
    let config = test_config::bounded_database_fixture(source.path());
    let db = Database::open(config.clone()).unwrap();
    policy(&db, 1, None, true);
    let object = resource(&db, None);
    db.checkpoint().unwrap();
    let prefix = load_checkpoint_records(&db.storage, 2).unwrap();
    drop(db);
    let baseline = tempfile::tempdir().unwrap();
    copy_tree(source.path(), baseline.path()).unwrap();
    let db = Database::open(config).unwrap();
    db.update_object_labels(
        &admin(),
        "label",
        &request(1, object.commit_seq, None, false),
    )
    .unwrap();
    drop(db);
    let (_, tail) = Wal::open(source.path()).unwrap();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].commit_seq(), 3);
    (baseline, prefix, tail.into_iter().next().unwrap())
}
fn rewrite_digest(record: &mut IntegrationRecord) {
    let IntegrationOperation::UpdateObjectLabels { application: app } = &record.operation else {
        panic!("label fixture");
    };
    record.request_digest = Some(
        transition::request_digest(
            &record.tenant_id,
            &record.audit.subject,
            &transition::request(app),
            app.identity_generation,
            app.context_digest,
            (
                &app.request_agent,
                &app.request_purpose,
                &app.request_workspace,
            ),
            app.bootstrap_authority,
            &app.constraints,
        )
        .unwrap(),
    );
}

#[test]
fn malformed_complete_label_frames_never_publish_storage_or_security_state() {
    let (baseline, _, valid) = fixture();
    for fault in 0..5 {
        let root = tempfile::tempdir().unwrap();
        copy_tree(baseline.path(), root.path()).unwrap();
        let mut record = valid.clone();
        let DurableRecord::Integration(record) = &mut record else {
            panic!("label fixture");
        };
        let IntegrationOperation::UpdateObjectLabels { application: app } = &mut record.operation
        else {
            panic!("label fixture");
        };
        match fault {
            0 => app.value.object_version = 2,
            1 => app.value.revision = 99,
            2 => app.predecessor.digest[0] ^= 1,
            3 => app.proof.push("YmFk".into()),
            4 => {
                app.value.target.id = "missing".into();
                let id = identity(&record.tenant_id, &app.value.target).unwrap();
                record.audit.object_ids = vec![id.clone()];
                record.outbox.as_mut().unwrap().aggregate_id = id;
            }
            _ => unreachable!(),
        }
        rewrite_digest(record);
        let path = root.path().join("storage/MANIFEST.json");
        let before = path.exists().then(|| fs::read(&path).unwrap());
        let (mut wal, _) = Wal::open(root.path()).unwrap();
        wal.append(&DurableRecord::Integration(record.clone()))
            .unwrap();
        drop(wal);
        assert!(
            Database::open(test_config::bounded_database_fixture(root.path())).is_err(),
            "fault {fault}"
        );
        let mut config = LocalStorageConfig::default();
        test_config::bounded_storage_fixture(&mut config);
        let storage = LocalStorage::open_with_config(root.path(), config).unwrap();
        assert_eq!(storage.head().unwrap().0, 2, "fault {fault}");
        assert!(
            storage
                .snapshot(CommitSeq(2))
                .unwrap()
                .scan_type(cognivium_authenticated_map_storage::NODE_TYPE_URL)
                .unwrap()
                .is_empty()
        );
        if let Some(before) = before {
            assert_eq!(fs::read(&path).unwrap(), before);
        }
    }
}

fn legacy_prefix(root: &Path, prefix: &[DurableRecord]) {
    drop(Database::open(test_config::bounded_database_fixture(root)).unwrap());
    let (mut wal, _) = Wal::open(root).unwrap();
    let mut config = LocalStorageConfig::default();
    test_config::bounded_storage_fixture(&mut config);
    let storage = LocalStorage::open_with_config(root, config).unwrap();
    for record in prefix {
        let seq = record.commit_seq();
        let authority =
            authority::LocalAuthoritySnapshot::capture(&storage, seq - 1, seq - 1).unwrap();
        let mut batch = storage_record_batch(record, true, &authority).unwrap();
        batch
            .mutations
            .retain(|m| !m.type_url.starts_with("cognivium.object.security_identity"));
        wal.append(record).unwrap();
        let prepared = storage.prepare(&batch).unwrap();
        storage
            .publish(
                prepared,
                CommitReceipt {
                    commit_seq: CommitSeq(seq),
                    durable_lsn: seq,
                },
            )
            .unwrap();
    }
    storage.checkpoint(CommitSeq(2)).unwrap();
}

#[test]
fn missing_legacy_identity_prefix_is_validated_before_new_label_tail_recovery() {
    let (_, prefix, label) = fixture();
    let root = tempfile::tempdir().unwrap();
    legacy_prefix(root.path(), &prefix);
    let (mut wal, _) = Wal::open(root.path()).unwrap();
    wal.append(&label).unwrap();
    drop(wal);
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    assert_eq!(db.recovery_stats.identity_prefix_migrated_head, Some(2));
    assert_eq!(db.recovery_stats.identity_prefix_scan_passes, 3);
    let target = ObjectLabelTarget {
        kind: ObjectKind::Resource,
        id: "r".into(),
    };
    assert_eq!(
        db.current_object_labels(&admin(), &target, 30_000)
            .unwrap()
            .labels(&db)
            .unwrap()
            .revision,
        1
    );
    assert_eq!(db.verify().unwrap().security_labels_checked, 1);
}

#[test]
fn mixed_prefix_bad_target_is_rejected_before_prefix_manifest_publication() {
    let (_, prefix, label) = fixture();
    let root = tempfile::tempdir().unwrap();
    legacy_prefix(root.path(), &prefix);
    let DurableRecord::Integration(mut label) = label else {
        panic!("label fixture");
    };
    let IntegrationOperation::UpdateObjectLabels { application: app } = &mut label.operation else {
        panic!("label fixture");
    };
    app.value.object_version = 2;
    rewrite_digest(&mut label);
    let (mut wal, _) = Wal::open(root.path()).unwrap();
    wal.append(&DurableRecord::Integration(label)).unwrap();
    drop(wal);
    let mut config = LocalStorageConfig::default();
    test_config::bounded_storage_fixture(&mut config);
    let storage = LocalStorage::open_with_config(root.path(), config.clone()).unwrap();
    let manifest = storage
        .snapshot(CommitSeq(2))
        .unwrap()
        .get_row(
            &ResourceId::parse("system:security-identity:1:coverage:00000000000000000002").unwrap(),
        )
        .unwrap();
    assert!(manifest.is_none());
    drop(storage);
    let before = fs::read(root.path().join("storage/MANIFEST.json")).ok();
    assert!(Database::open(test_config::bounded_database_fixture(root.path())).is_err());
    let storage = LocalStorage::open_with_config(root.path(), config).unwrap();
    assert_eq!(storage.head().unwrap().0, 2);
    let manifest = storage
        .snapshot(CommitSeq(2))
        .unwrap()
        .get_row(
            &ResourceId::parse("system:security-identity:1:coverage:00000000000000000002").unwrap(),
        )
        .unwrap();
    assert!(manifest.is_none());
    if let Some(before) = before {
        assert_eq!(
            fs::read(root.path().join("storage/MANIFEST.json")).unwrap(),
            before
        );
    }
}

#[test]
fn missing_authenticated_nodes_never_fall_back_to_business_attributes_or_pass_full_verify() {
    let (baseline, _, label) = fixture();
    let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
    let (mut wal, _) = Wal::open(baseline.path()).unwrap();
    let mut config = LocalStorageConfig::default();
    test_config::bounded_storage_fixture(&mut config);
    let storage = LocalStorage::open_with_config(baseline.path(), config).unwrap();
    let authority = authority::LocalAuthoritySnapshot::capture(&storage, 2, 2).unwrap();
    let mut batch = owned_storage_record_batch(&label, true, &authority, &memory).unwrap();
    let original = batch.batch_mut().unwrap().mutations.len();
    batch
        .batch_mut()
        .unwrap()
        .mutations
        .retain(|m| m.type_url != cognivium_authenticated_map_storage::NODE_TYPE_URL);
    assert!(batch.batch_mut().unwrap().mutations.len() < original);
    wal.append(&label).unwrap();
    let prepared = storage.prepare(batch.batch().unwrap()).unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(3),
                durable_lsn: 3,
            },
        )
        .unwrap();
    storage.checkpoint(CommitSeq(3)).unwrap();
    drop(authority);
    drop(storage);
    drop(wal);
    let db = Database::open(test_config::bounded_database_fixture(baseline.path())).unwrap();
    assert!(
        db.current_object_labels(&admin(), &request(1, 2, None, false).target, 30_000)
            .is_err()
    );
    assert!(db.verify().is_err());
    // Existing business attributes remain readable through the legacy API;
    // they cannot repair or authorize a missing trusted label tree.
    assert_eq!(
        db.resource("tenant-a", "r", None).unwrap().attributes["owner"],
        "attacker"
    );
}
