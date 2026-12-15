use super::*;
mod compatibility;
#[cfg(feature = "fault-injection")]
mod faults;
mod history;
mod replication;
mod succession;
use cognivium_testkit::process::copy_tree;

fn operator() -> ObjectPolicyPrincipal {
    ObjectPolicyPrincipal::bootstrap("tenant-a", "operator", 7, [0x51; 32], scope(None)).unwrap()
}
fn authority() -> ObjectSecurityAnchorAuthority {
    ObjectSecurityAnchorAuthority::trusted_host("control-a").unwrap()
}
fn seed(db: &Database) {
    policy(db, 1, None, true);
    resource(db, None);
    db.update_object_labels(&admin(), "label", &request(1, 2, None, false))
        .unwrap();
}
fn security(db: &Database) -> ObjectSecurityState {
    db.current_object_policy(&operator(), 30_000)
        .unwrap()
        .security_state(db)
        .unwrap()
}

#[test]
fn native_binding_is_staged_immutable_and_linked_policy_preserves_labels_and_retry_identity() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    seed(&db);
    let before = security(&db);
    let bound = db
        .bind_object_security_anchor(&operator(), &authority(), "bind", 30_000)
        .unwrap();
    assert_eq!(
        bound.activation,
        ObjectSecurityAnchorActivation::DurableStaged
    );
    assert_eq!(bound.result.commit_seq, 4);
    let after = security(&db);
    assert_eq!((after.generation(), after.commit_seq()), (3, 4));
    assert_eq!(after.labels_root(), before.labels_root());
    assert_ne!(after.digest(), before.digest());
    assert_eq!(
        db.state
            .read()
            .unwrap()
            .object_policies
            .decision_epoch("tenant-a")
            .unwrap(),
        Some(after)
    );
    assert!(
        db.bind_object_security_anchor(&operator(), &authority(), "bind", 30_000)
            .unwrap()
            .result
            .idempotent_replay
    );
    assert!(
        db.bind_object_security_anchor(&operator(), &authority(), "another", 30_000)
            .is_err()
    );
    assert!(
        db.bind_object_security_anchor(
            &operator(),
            &ObjectSecurityAnchorAuthority::trusted_host("control-b").unwrap(),
            "bind",
            30_000
        )
        .is_err()
    );
    let unrelated: ResourceWriteRequest = serde_json::from_value(json!({
        "id":"unrelated", "payload":{"kind":"resource","iri":"urn:unrelated","scope":"test"}
    }))
    .unwrap();
    db.upsert_resource("tenant-b", "unrelated", &unrelated)
        .unwrap();
    policy(&db, 2, Some(1), true);
    assert_eq!(db.state.read().unwrap().commit_seq, 6);
    db.checkpoint().unwrap();
    let records = load_checkpoint_records(&db.storage, 6).unwrap();
    let DurableRecord::Integration(record) = &records[5] else {
        panic!("policy")
    };
    let IntegrationOperation::PublishLinkedObjectPolicy { publication } = &record.operation else {
        panic!("bound tenant must use linked policy")
    };
    assert_eq!(publication.predecessor, after.predecessor());
    assert_eq!(publication.policy.generation, 2);
    let registered = db
        .state
        .read()
        .unwrap()
        .object_policies
        .anchor_authority("tenant-a")
        .unwrap()
        .unwrap();
    db.update_object_labels(&admin(), "label-revoke", &request(1, 2, Some(1), true))
        .unwrap();
    assert_eq!(
        db.state
            .read()
            .unwrap()
            .object_policies
            .anchor_authority("tenant-a")
            .unwrap(),
        Some(registered)
    );
    assert!(
        db.bind_object_security_anchor(&operator(), &authority(), "bind", 30_000)
            .unwrap()
            .result
            .idempotent_replay
    );
    let revoked=json!({"format":"cognivium.object-policy.v1","tenant":"tenant-a","generation":3,"rules":[{"id":"new-operator","effect":"allow","actions":["security.policy.manage"],"selector":{"subjects":["new-operator"],"kinds":["security_policy"]},"fields":{"all":true,"names":[]}}]}).to_string();
    db.publish_object_policy(
        &operator(),
        "policy-revoke",
        &ObjectPolicyPublishRequest {
            document: revoked,
            expected_generation: Some(2),
            deadline_ms: 30_000,
        },
    )
    .unwrap();
    assert!(matches!(
        db.bind_object_security_anchor(&operator(), &authority(), "bind", 30_000),
        Err(Error::Forbidden)
    ));
    assert_eq!(db.verify().unwrap().security_labels_checked, 1);
}

#[test]
fn bound_authority_and_linked_policy_survive_checkpoint_backup_and_readonly_reopen() {
    let root = tempfile::tempdir().unwrap();
    let config = test_config::bounded_database_fixture(&root.path().join("db"));
    let db = Database::open(config.clone()).unwrap();
    seed(&db);
    db.bind_object_security_anchor(&operator(), &authority(), "bind", 30_000)
        .unwrap();
    policy(&db, 2, Some(1), true);
    let expected = security(&db);
    let digest = db
        .state
        .read()
        .unwrap()
        .object_policies
        .anchor_authority("tenant-a")
        .unwrap();
    let backup = root.path().join("backup");
    db.backup(&backup).unwrap();
    drop(db);
    for cfg in [config, test_config::bounded_database_fixture(&backup)] {
        let db = Database::open(cfg.clone()).unwrap();
        assert_eq!(security(&db), expected);
        assert_eq!(
            db.state
                .read()
                .unwrap()
                .object_policies
                .anchor_authority("tenant-a")
                .unwrap(),
            digest
        );
        assert_eq!(db.verify().unwrap().security_labels_checked, 1);
        drop(db);
        let mut cfg = cfg;
        cfg.access_mode = DatabaseAccessMode::ReadOnlyReplica;
        let db = Database::open(cfg).unwrap();
        assert_eq!(security(&db), expected);
        assert!(
            matches!(db.bind_object_security_anchor(&operator(),&authority(),"bind",30_000),Err(Error::CodedConflict{code,..}) if code=="READ_ONLY_REPLICA")
        );
    }
}

#[test]
fn malformed_linked_predecessors_and_legacy_downgrade_never_publish_storage() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    seed(&db);
    db.bind_object_security_anchor(&operator(), &authority(), "bind", 30_000)
        .unwrap();
    let baseline = tempfile::tempdir().unwrap();
    let backup = baseline.path().join("backup");
    db.backup(&backup).unwrap();
    policy(&db, 2, Some(1), true);
    db.checkpoint().unwrap();
    let records = load_checkpoint_records(&db.storage, 5).unwrap();
    let valid = records[4].clone();
    drop(db);
    for materialized in [false, true] {
        for fault in 0..5 {
            let target = tempfile::tempdir().unwrap();
            copy_tree(&backup, target.path()).unwrap();
            if materialized {
                let db =
                    Database::open(test_config::bounded_database_fixture(target.path())).unwrap();
                assert_eq!(db.verify().unwrap().commit_seq, 4);
                db.checkpoint().unwrap();
                drop(db);
            }
            let mut storage_cfg = LocalStorageConfig::default();
            test_config::bounded_storage_fixture(&mut storage_cfg);
            let storage = LocalStorage::open_with_config(target.path(), storage_cfg).unwrap();
            let before = storage.head().unwrap().0;
            drop(storage);
            if materialized {
                assert_eq!(before, 4);
            }
            let mut bad = valid.clone();
            let DurableRecord::Integration(record) = &mut bad else {
                panic!("policy")
            };
            let IntegrationOperation::PublishLinkedObjectPolicy { publication } =
                &mut record.operation
            else {
                panic!("linked")
            };
            match fault {
                0 => publication.predecessor.generation += 1,
                1 => publication.predecessor.digest[0] ^= 1,
                2 => publication.predecessor.labels_root[0] ^= 1,
                3 => publication.predecessor.commit_seq = 5,
                4 => {
                    record.operation = IntegrationOperation::PublishObjectPolicy {
                        publication: Box::new(publication.policy.clone()),
                    }
                }
                _ => unreachable!(),
            }
            let (mut wal, _) = Wal::open(target.path()).unwrap();
            wal.append(&bad).unwrap();
            drop(wal);
            assert!(
                Database::open(test_config::bounded_database_fixture(target.path())).is_err(),
                "fault {fault}"
            );
            let mut cfg = LocalStorageConfig::default();
            test_config::bounded_storage_fixture(&mut cfg);
            let storage = LocalStorage::open_with_config(target.path(), cfg).unwrap();
            assert_eq!(
                storage.head().unwrap().0,
                before,
                "fault {fault}, materialized={materialized}"
            );
        }
    }
}

#[test]
fn anchor_decoder_is_canonical_parent_owned_and_recovery_cap_rejects_before_wal() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    seed(&db);
    db.bind_object_security_anchor(&operator(), &authority(), "bind", 30_000)
        .unwrap();
    policy(&db, 2, Some(1), true);
    db.checkpoint().unwrap();
    let records = load_checkpoint_records(&db.storage, 5).unwrap();
    for index in [3, 4] {
        let payload = serde_json::to_vec(&records[index]).unwrap();
        let plan = crate::security_wire::preflight(&payload).unwrap();
        let bytes = plan.owned_bytes.unwrap();
        let parent = SharedMemoryBudget::new(bytes);
        let child = parent.child(bytes);
        let decoded =
            crate::security_wire::decode_with(&payload, |bytes| child.reserve(bytes)).unwrap();
        assert_eq!(serde_json::to_vec(&decoded).unwrap(), payload);
        let cloned = decoded.clone();
        drop(decoded);
        assert_eq!(parent.usage().used, bytes);
        drop(cloned);
        assert_eq!(parent.usage().used, 0);
        assert!(
            crate::security_wire::decode_with(&payload, |_| SharedMemoryBudget::new(0).reserve(1))
                .is_err()
        );
    }
    let anchor_source = tempfile::tempdir().unwrap();
    let anchor_config = test_config::bounded_database_fixture(anchor_source.path());
    let db = Database::open(anchor_config.clone()).unwrap();
    policy(&db, 1, None, true);
    db.checkpoint().unwrap();
    drop(db);
    let anchor_baseline = tempfile::tempdir().unwrap();
    copy_tree(anchor_source.path(), anchor_baseline.path()).unwrap();
    let db = Database::open(anchor_config).unwrap();
    db.bind_object_security_anchor(&operator(), &authority(), "bind", 30_000)
        .unwrap();
    db.checkpoint().unwrap();
    let records = load_checkpoint_records(&db.storage, 2).unwrap();
    let anchor = &records[1];
    let encoded = serde_json::to_vec(anchor).unwrap().len();
    let decoder = crate::security_wire::record_decoder_shape(anchor, encoded)
        .unwrap()
        .unwrap();
    let required =
        cognivium_wal::WalRecoveryMemory::adapter_recovery_bytes(encoded, decoder).unwrap();
    assert!(required > 1);
    drop(db);

    let low_root = tempfile::tempdir().unwrap();
    copy_tree(anchor_baseline.path(), low_root.path()).unwrap();
    let mut config = test_config::bounded_database_fixture(low_root.path());
    config.wal.recovery_memory_hard_bytes = required - 1;
    let low = Database::open(config).unwrap();
    assert!(
        matches!(low.bind_object_security_anchor(&operator(),&authority(),"bind",30_000),Err(Error::Backpressure{code,..}) if code=="OBJECT_SECURITY_RECOVERY_LIMIT")
    );
    assert_eq!(low.state.read().unwrap().commit_seq, 1);
    assert!(low.is_ready());
}

#[test]
fn binding_does_not_activate_source_and_scope_denials_do_not_write() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(
        &root.path().join("db"),
    ))
    .unwrap();
    seed(&db);
    let local = db.current_object_policy(&operator(), 30_000).unwrap();
    let current = local.security_state(&db).unwrap();
    let source = root.path().join("floor.json");
    let data=json!({"schema_version":2,"authority":"control-a","catalog_generation":1,"floors":[{"tenant":"tenant-a","policy_generation":1,"policy_digest":blake3::Hash::from_bytes(local.digest()).to_hex().to_string(),"security_generation":current.generation(),"security_digest":blake3::Hash::from_bytes(current.digest()).to_hex().to_string()}]}).to_string();
    fs::write(&source, &data).unwrap();
    fs::set_permissions(&source, fs::Permissions::from_mode(0o600)).unwrap();
    let provider = db
        .private_file_object_policy_floors(&source, "control-a", Duration::from_secs(30), 30_000)
        .unwrap();
    let active = db
        .current_active_object_security(&operator(), provider.clone(), 30_000)
        .unwrap();
    let scoped =
        ObjectPolicyPrincipal::bootstrap("tenant-a", "operator", 7, [0x51; 32], scope(Some("A")))
            .unwrap();
    let foreign =
        ObjectPolicyPrincipal::bootstrap("tenant-b", "operator", 7, [0x51; 32], scope(None))
            .unwrap();
    for principal in [&scoped, &foreign] {
        assert!(matches!(
            db.bind_object_security_anchor(principal, &authority(), "bind", 30_000),
            Err(Error::Forbidden)
        ));
    }
    assert_eq!(db.state.read().unwrap().commit_seq, 3);
    let response = db
        .bind_object_security_anchor(&operator(), &authority(), "bind", 30_000)
        .unwrap();
    assert_eq!(
        response.activation,
        ObjectSecurityAnchorActivation::DurableStaged
    );
    assert_eq!(fs::read_to_string(&source).unwrap(), data);
    assert!(active.verify_current(&db).is_err());
    assert!(
        matches!(db.current_active_object_security(&operator(),provider,30_000),Err(Error::Backpressure{code,..}) if code=="OBJECT_SECURITY_FLOOR_MISMATCH")
    );
}

#[test]
fn anchor_prepared_catalog_owner_fence_drop_and_no_capacity_install_are_enforced() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    seed(&db);
    db.bind_object_security_anchor(&operator(), &authority(), "bind", 30_000)
        .unwrap();
    db.checkpoint().unwrap();
    let records = load_checkpoint_records(&db.storage, 4).unwrap();
    let DurableRecord::Integration(binding) = &records[3] else {
        panic!("binding")
    };
    for shared in [false, true] {
        let first = SharedMemoryBudget::new(128 * 1024 * 1024);
        let second = if shared {
            first.clone()
        } else {
            SharedMemoryBudget::new(128 * 1024 * 1024)
        };
        let mut a = object_policy::PolicyCatalog::with_parent(&first);
        let mut b = object_policy::PolicyCatalog::with_parent(&second);
        for catalog in [&mut a, &mut b] {
            for index in [0, 2] {
                let DurableRecord::Integration(record) = &records[index] else {
                    panic!("security")
                };
                let ready = catalog.prepare_security(record).unwrap();
                catalog.apply_security(ready, record).unwrap();
            }
        }
        let before = first.usage().used;
        let ready = a.prepare_security(binding).unwrap();
        assert!(b.apply_security(ready, binding).is_err());
        assert_eq!(first.usage().used, before);
        let ready = a.prepare_security(binding).unwrap();
        let held = first
            .reserve(first.usage().limit - first.usage().used)
            .unwrap();
        a.apply_security(ready, binding).unwrap();
        drop(held);
        assert!(a.anchor_authority("tenant-a").unwrap().is_some());
        drop(a);
        drop(b);
        assert_eq!(first.usage().used, 0);
        assert_eq!(second.usage().used, 0);
    }
}

#[test]
fn new_security_envelopes_reject_duplicate_unknown_and_excessive_fields_before_escape() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    seed(&db);
    db.bind_object_security_anchor(&operator(), &authority(), "bind", 30_000)
        .unwrap();
    policy(&db, 2, Some(1), true);
    db.checkpoint().unwrap();
    let records = load_checkpoint_records(&db.storage, 5).unwrap();
    for index in [3, 4] {
        let original = serde_json::to_value(&records[index]).unwrap();
        for fault in 0..4 {
            let mut value = original.clone();
            match fault {
                0 => value["audit"]["object_ids"] = json!(vec![""; 8192]),
                1 => value["extra"] = json!("unknown"),
                2 => {
                    value["operation"][if index == 3 { "binding" } else { "publication" }]["predecessor"] =
                        serde_json::Value::Null;
                }
                3 => value["idempotency_key"] = json!("x".repeat(513)),
                _ => unreachable!(),
            }
            let raw = serde_json::to_vec(&value).unwrap();
            let plan = crate::security_wire::preflight(&raw);
            if let Ok(plan) = plan {
                let parent = SharedMemoryBudget::new(plan.owned_bytes.unwrap());
                assert!(
                    crate::security_wire::decode_with(&raw, |bytes| parent.reserve(bytes)).is_err(),
                    "index {index} fault {fault}"
                );
                assert_eq!(parent.usage().used, 0);
            }
        }
    }
    let raw = serde_json::to_string(&records[3]).unwrap().replace(
        "\"authority\":\"control-a\"",
        "\"authority\":\"control-a\",\"authority\":\"control-b\"",
    );
    let plan = crate::security_wire::preflight(raw.as_bytes()).unwrap();
    let parent = SharedMemoryBudget::new(plan.owned_bytes.unwrap());
    assert!(
        crate::security_wire::decode_with(raw.as_bytes(), |bytes| parent.reserve(bytes)).is_err()
    );
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn escaped_header_scratch_and_ignored_nesting_are_bounded_before_serde_allocation() {
    for raw in [
        format!("{{\"{}\":0}}", "\\u0061".repeat(100_000)),
        format!(
            "{{\"operation\":{{\"type\":\"{}\"}}}}",
            "\\u0061".repeat(100_000)
        ),
        format!(
            "{{\"ignored\":{}0{}}}",
            "[".repeat(100_000),
            "]".repeat(100_000)
        ),
    ] {
        let parent = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
        assert!(
            crate::security_wire::decode_with(raw.as_bytes(), |bytes| parent.reserve(bytes))
                .is_err()
        );
        assert_eq!(parent.usage().used, 0);
        assert_eq!(
            parent.usage().peak,
            crate::security_wire::HEADER_OWNER_BYTES
        );
    }
    // The guard is not a second JSON parser. It preserves valid escaping and
    // arbitrary large document/business strings; Serde remains authoritative.
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    seed(&db);
    db.bind_object_security_anchor(&operator(), &authority(), "bind", 30_000)
        .unwrap();
    db.checkpoint().unwrap();
    let records = load_checkpoint_records(&db.storage, 4).unwrap();
    let raw = serde_json::to_string(&records[3]).unwrap();
    for (from, to) in [
        ("operation", "oper\\u0061tion"),
        ("type", "t\\u0079pe"),
        (
            "bind_object_security_anchor",
            "bind_object_security_\\u0061nchor",
        ),
    ] {
        let escaped = raw.replace(&format!("\"{from}\""), &format!("\"{to}\""));
        let plan = crate::security_wire::preflight(escaped.as_bytes()).unwrap();
        let parent = SharedMemoryBudget::new(plan.owned_bytes.unwrap());
        assert_eq!(
            serde_json::to_vec(
                &crate::security_wire::decode_with(escaped.as_bytes(), |bytes| parent
                    .reserve(bytes))
                .unwrap()
            )
            .unwrap(),
            raw.as_bytes()
        );
        assert_eq!(parent.usage().used, 0);
    }
}
