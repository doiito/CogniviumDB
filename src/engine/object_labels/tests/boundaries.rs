use super::*;

fn canonical_query_label() -> (StoredObjectLabels, Vec<u8>) {
    let request = request(1, 2, None, false);
    let value = StoredObjectLabels {
        format_version: 1,
        tenant: "tenant-a".into(),
        target: request.target,
        object_version: 1,
        object_commit: 2,
        revision: 1,
        commit_seq: 3,
        metadata: request.metadata,
    };
    let encoded = body::canonical(&value).unwrap();
    (value, encoded)
}

#[test]
fn batch_query_label_decode_owns_exact_upper_and_releases_on_drop() {
    let (expected, encoded) = canonical_query_label();
    let required = query_label_decode_owned_bytes(encoded.len()).unwrap();
    assert!(required < OWNED_BYTES);
    let exact = SharedMemoryBudget::new(required);
    let decoded = decode_query_label(&encoded, "tenant-a", &expected.target, &exact).unwrap();
    assert!(decoded.value == expected);
    assert_eq!(exact.usage().used, required);
    drop(decoded);
    assert_eq!(exact.usage().used, 0);

    let short = SharedMemoryBudget::new(required - 1);
    assert!(matches!(
        decode_query_label(&encoded, "tenant-a", &expected.target, &short),
        Err(Error::Backpressure { code, .. }) if code == "OBJECT_LABEL_MEMORY"
    ));
    assert_eq!(short.usage().used, 0);
}

#[test]
fn batch_query_label_decode_invalid_and_overflow_release_without_parsing() {
    let target = ObjectLabelTarget {
        kind: ObjectKind::Resource,
        id: "r".into(),
    };
    let invalid = b"{";
    let required = query_label_decode_owned_bytes(invalid.len()).unwrap();
    let memory = SharedMemoryBudget::new(required);
    assert!(matches!(
        decode_query_label(invalid, "tenant-a", &target, &memory),
        Err(Error::Corruption { .. })
    ));
    assert_eq!(memory.usage().used, 0);
    assert!(matches!(
        query_label_decode_owned_bytes(usize::MAX),
        Err(Error::Backpressure { code, .. }) if code == "OBJECT_LABEL_MEMORY"
    ));
    assert_eq!(
        query_label_decode_owned_bytes(cognivium_authenticated_map::MAXIMUM_VALUE_BYTES).unwrap(),
        cognivium_authenticated_map::MAXIMUM_VALUE_BYTES * LABEL_DECODE_WIRE_MULTIPLIER
            + std::mem::size_of::<StoredObjectLabels>()
            + ALLOCATION_OVERHEAD_BYTES
    );
}

#[test]
fn batch_query_key_owner_precedes_allocation_and_has_exact_boundary() {
    let count = cognivium_authenticated_map::MAXIMUM_BATCH_KEYS;
    let required = batch_key_owned_bytes(count).unwrap();
    let exact = SharedMemoryBudget::new(required);
    let owner = reserve_batch_keys(&exact, count).unwrap();
    assert_eq!(owner.bytes(), required);
    assert_eq!(exact.usage().used, required);
    drop(owner);
    assert_eq!(exact.usage().used, 0);

    let short = SharedMemoryBudget::new(required - 1);
    assert!(matches!(
        reserve_batch_keys(&short, count),
        Err(Error::Backpressure { code, .. }) if code == "OBJECT_LABEL_MEMORY"
    ));
    assert_eq!(short.usage().used, 0);
    assert!(matches!(
        batch_key_owned_bytes(usize::MAX),
        Err(Error::Backpressure { code, .. }) if code == "OBJECT_LABEL_MEMORY"
    ));
}

#[test]
fn same_commit_label_encoding_is_exclusive_to_first_creation_shape() {
    let (_, _, record) = recovery::fixture();
    let DurableRecord::Integration(record) = record else {
        panic!("label fixture")
    };
    let IntegrationOperation::UpdateObjectLabels { application } = record.operation else {
        panic!("label fixture")
    };
    let mut value = application.value.clone();
    value.object_commit = value.commit_seq;
    assert!(body::canonical(&value).is_err());
    let encoded = body::canonical_created(&value).unwrap();
    assert_eq!(
        body::decode(&encoded, &value.tenant, &value.target)
            .unwrap()
            .object_commit,
        value.commit_seq
    );
    value.revision = 2;
    assert!(body::canonical_created(&value).is_err());
    value.revision = 1;
    value.object_version = 2;
    assert!(body::canonical_created(&value).is_err());
}

#[test]
fn shared_parent_pressure_rejects_before_wal_and_same_key_retries_after_release() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    policy(&db, 1, None, true);
    let object = resource(&db, None);
    let request = request(1, object.commit_seq, None, false);
    let parent = db.resource_governor.retained_memory();
    let usage = parent.usage();
    let free = usage.limit - usage.used;
    let pressure = parent.reserve(free - OWNED_BYTES + 1).unwrap();
    assert!(matches!(
        db.update_object_labels(&admin(), "same", &request),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(db.state.read().unwrap().commit_seq, 2);
    assert_eq!(db.storage.head().unwrap().0, 2);
    drop(pressure);
    assert!(
        !db.update_object_labels(&admin(), "same", &request)
            .unwrap()
            .result
            .idempotent_replay
    );
}

#[test]
fn kind_changes_and_tombstones_preserve_historical_label_revisions() {
    let root = tempfile::tempdir().unwrap();
    let config = test_config::bounded_database_fixture(root.path());
    let db = Database::open(config.clone()).unwrap();
    policy(&db, 1, None, true);
    let object = resource(&db, None);
    let original = request(1, object.commit_seq, None, false);
    db.update_object_labels(&admin(), "resource-label", &original)
        .unwrap();
    let entity=db.upsert_resource("tenant-a","to-entity",&serde_json::from_value(json!({"id":"r","expected_version":1,"payload":{"kind":"entity","canonical_id":"urn:changed:r","entity_type":"thing","state":"active"}})).unwrap()).unwrap();
    let mut entity_label = request(2, entity.commit_seq, None, false);
    entity_label.target.kind = ObjectKind::Entity;
    db.update_object_labels(&admin(), "entity-label", &entity_label)
        .unwrap();
    let historical = request(1, object.commit_seq, Some(1), true);
    db.update_object_labels(&admin(), "revoke-old-kind", &historical)
        .unwrap();
    let deleted = db
        .delete_resource(
            "tenant-a",
            "r",
            "delete",
            &DeleteRequest {
                expected_version: 2,
                reason: "history".into(),
            },
        )
        .unwrap();
    let mut tombstone = request(3, deleted.commit_seq, Some(1), true);
    tombstone.target.kind = ObjectKind::Entity;
    db.update_object_labels(&admin(), "revoke-deleted", &tombstone)
        .unwrap();
    db.checkpoint().unwrap();
    drop(db);
    let db = Database::open(config).unwrap();
    for target in [&original.target, &entity_label.target] {
        let lease = db.current_object_labels(&admin(), target, 30_000).unwrap();
        assert_eq!(lease.labels(&db).unwrap().revision, 2);
        assert!(lease.labels(&db).unwrap().metadata.denied);
    }
    assert_eq!(db.verify().unwrap().security_labels_checked, 2);
}

#[test]
fn expired_management_lease_and_foreign_database_are_rejected() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    policy(&db, 1, None, true);
    let object = resource(&db, None);
    let request = request(1, object.commit_seq, None, false);
    db.update_object_labels(&admin(), "label", &request)
        .unwrap();
    let lease = db
        .current_object_labels(&admin(), &request.target, 30_000)
        .unwrap();
    let other = tempfile::tempdir().unwrap();
    let other = Database::open(test_config::bounded_database_fixture(other.path())).unwrap();
    assert!(lease.labels(&other).is_err());
    let mut short = label_scope(None);
    short.expires_at = Deadline::after(Duration::from_secs(1));
    let principal =
        ObjectLabelPrincipal::bootstrap("tenant-a", "label-admin", 7, [0x51; 32], short).unwrap();
    let lease = db
        .current_object_labels(&principal, &request.target, 30_000)
        .unwrap();
    std::thread::sleep(Duration::from_millis(1100));
    assert!(matches!(lease.labels(&db), Err(Error::DeadlineExceeded)));
}

#[test]
fn old_authorizing_policy_cannot_be_paired_with_a_new_label_security_head() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    policy(&db, 1, None, true);
    resource(&db, None);
    let target = request(1, 2, None, false).target;
    db.update_object_labels(&admin(), "label", &request(1, 2, None, false))
        .unwrap();
    let deadline = Deadline::after(Duration::from_secs(30));
    let old = db
        .load_current_object_policy("tenant-a", deadline)
        .unwrap()
        .unwrap();
    policy(&db, 2, Some(1), false);
    let current = db
        .current_object_labels(&reader("manager", Some("A")), &target, 30_000)
        .unwrap();
    assert!(current.labels(&db).is_ok());
    assert!(
        matches!(runtime::finish_read(&db,&old,current,deadline),Err(Error::CodedConflict{code,..}) if code=="OBJECT_POLICY_GENERATION_CHANGED")
    );
}
