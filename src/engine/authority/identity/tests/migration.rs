use super::*;

/// Closed legacy-format fixture: identical source WAL and original epoch-2
/// projections, with only the new derived identity rows/coverage absent.
fn old_projection_copy(source: &Path, target: &Path) {
    drop(Database::open(test_config::bounded_database_fixture(target)).unwrap());
    let (_, records) = Wal::open(source).unwrap();
    assert!(!records.is_empty());
    let (mut wal, _) = Wal::open(target).unwrap();
    let mut config = LocalStorageConfig::default();
    test_config::bounded_storage_fixture(&mut config);
    let storage = LocalStorage::open_with_config(target, config).unwrap();
    for record in records {
        let seq = record.commit_seq();
        let authority = LocalAuthoritySnapshot::capture(&storage, seq - 1, seq - 1).unwrap();
        let mut batch = storage_record_batch(&record, true, &authority).unwrap();
        batch
            .mutations
            .retain(|m| !m.type_url.starts_with("cognivium.object.security_identity"));
        wal.append(&record).unwrap();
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
    let head = storage.head().unwrap().0;
    storage.checkpoint(CommitSeq(head)).unwrap();
    assert!(
        super::super::needs_migration(storage.snapshot(CommitSeq(head)).unwrap().as_ref(), head)
            .unwrap()
    );
}

#[test]
fn complete_legacy_projection_is_migrated_without_rewriting_original_history() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let source_db = Database::open(test_config::bounded_database_fixture(source.path())).unwrap();
    let expected = populate_all(&source_db);
    let head = source_db.state.read().unwrap().commit_seq;
    drop(source_db);
    old_projection_copy(source.path(), target.path());
    let mut readonly = test_config::bounded_database_fixture(target.path());
    readonly.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    assert!(
        Database::open(readonly).is_err(),
        "missing identity coverage cannot be silently trusted by read-only open"
    );
    let db = Database::open(test_config::bounded_database_fixture(target.path())).unwrap();
    assert!(db.recovery_stats.projection_event_shape.records > 0);
    assert_inventory(&db, &expected);
    assert_eq!(db.verify().unwrap().commit_seq, head);
    assert!(!super::super::super::needs_migration(&db.storage, head).unwrap());
    db.checkpoint().unwrap();
    drop(db);
    let db = Database::open(test_config::bounded_database_fixture(target.path())).unwrap();
    assert_eq!(db.recovery_stats.projection_event_shape.records, 0);
    assert_inventory(&db, &expected);
}

#[test]
#[ignore = "requires sealed actual pre-label daemon and expected BLAKE3"]
fn actual_pre_label_daemon_accepts_policy_and_business_then_identity_is_rebuilt() {
    use cognivium_testkit::process::{
        ChildGuard, ChildSignal, copy_tree, http_json, signal_and_wait,
    };
    use std::{
        io::Read,
        process::{Command, Stdio},
    };
    let binary = PathBuf::from(
        std::env::var_os("COGNIVIUM_IDENTITY_PREVIOUS_WRITER").expect("bound predecessor"),
    );
    let expected_digest =
        std::env::var("COGNIVIUM_IDENTITY_PREVIOUS_BLAKE3").expect("bound BLAKE3");
    let hash = || {
        let mut file = fs::File::open(&binary).unwrap();
        let mut h = blake3::Hasher::new();
        let mut bytes = [0; 65536];
        loop {
            let n = file.read(&mut bytes).unwrap();
            if n == 0 {
                break;
            }
            h.update(&bytes[..n]);
        }
        h.finalize().to_hex().to_string()
    };
    assert!(binary.is_absolute());
    assert_eq!(hash(), expected_digest);
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let logs = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(source.path())).unwrap();
    let expected = populate_all(&db);
    let admin = ObjectPolicyPrincipal::bootstrap(
        "tenant-a",
        "admin",
        7,
        [0x51; 32],
        ObjectPolicyRequestScope {
            agent: None,
            purpose: None,
            workspace: None,
        },
    )
    .unwrap();
    let document = json!({"format":"cognivium.object-policy.v1","tenant":"tenant-a","generation":5,"rules":[{
        "id":"manage","effect":"allow","actions":["security.policy.manage"],"selector":{"subjects":["admin"],"kinds":["security_policy"]},"fields":{"all":true,"names":[]}}]}).to_string();
    db.publish_object_policy(
        &admin,
        "policy",
        &ObjectPolicyPublishRequest {
            document,
            expected_generation: None,
            deadline_ms: 30_000,
        },
    )
    .unwrap();
    let original_security = db
        .current_object_policy(&admin, 30_000)
        .unwrap()
        .security_state(&db)
        .unwrap();
    drop(db);
    old_projection_copy(source.path(), target.path());
    // Real predecessor must process policy as well as all business families and
    // perform a writable checkpoint; accepting an empty root is not sufficient.
    let mut child = ChildGuard(
        Command::new(&binary)
            .args(["checkpoint", "--data-dir"])
            .arg(target.path())
            .stdout(Stdio::from(
                fs::File::create(logs.path().join("stdout")).unwrap(),
            ))
            .stderr(Stdio::from(
                fs::File::create(logs.path().join("stderr")).unwrap(),
            ))
            .spawn()
            .unwrap(),
    );
    let status = child.wait().unwrap();
    assert!(
        status.success(),
        "actual predecessor: {}",
        fs::read_to_string(logs.path().join("stderr")).unwrap()
    );
    let db = Database::open(test_config::bounded_database_fixture(target.path())).unwrap();
    assert_inventory(&db, &expected);
    assert_eq!(
        db.current_object_policy(&admin, 30_000)
            .unwrap()
            .security_state(&db)
            .unwrap(),
        original_security
    );
    db.verify().unwrap();
    db.checkpoint().unwrap();
    drop(db);
    // The legacy writer can still append business data after a projection-only
    // upgrade. Its next head lacks identity coverage and must be migrated again.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    drop(listener);
    let log = fs::File::create(logs.path().join("serve")).unwrap();
    let mut server = ChildGuard(
        Command::new(&binary)
            .args(["serve", "--data-dir"])
            .arg(target.path())
            .args([
                "--listen",
                &address,
                "--api-keys",
                "identity-key=tenant-a",
                "--index-maintenance-interval-ms",
                "0",
            ])
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap(),
    );
    let ready_by = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        assert!(
            server.0.try_wait().unwrap().is_none(),
            "predecessor exited: {}",
            fs::read_to_string(logs.path().join("serve")).unwrap()
        );
        if http_json(&address, "identity-key", "GET", "/health/ready", "", "")
            .is_ok_and(|(status, _)| status == 200)
        {
            break;
        }
        assert!(
            std::time::Instant::now() < ready_by,
            "predecessor readiness deadline"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let body = serde_json::to_string(&resource_request("old-continued", None, "resource")).unwrap();
    let (status, result) = http_json(
        &address,
        "identity-key",
        "POST",
        "/v1/resources",
        "old-continued",
        &body,
    )
    .unwrap();
    assert_eq!(status, 201, "{result}");
    let result: ManagedWriteResponse = serde_json::from_value(result).unwrap();
    signal_and_wait(&mut server, ChildSignal::Terminate).unwrap();
    // With maintenance disabled, the predecessor left one WAL-only tail. A
    // current reader derives its identity during bounded incremental replay.
    let wal_tail = tempfile::tempdir().unwrap();
    copy_tree(target.path(), wal_tail.path()).unwrap();
    let replayed = Database::open(test_config::bounded_database_fixture(wal_tail.path())).unwrap();
    assert_eq!(replayed.recovery_stats.projection_event_shape.records, 0);
    assert_inventory(&replayed, &expected);
    let tail = identity(&replayed, "tenant-a", ObjectKind::Resource, "old-continued").unwrap();
    assert_eq!((tail.version, tail.commit_seq), (1, result.commit_seq));
    replayed.verify().unwrap();
    drop(replayed);
    // Independently let the actual predecessor persist that tail. Its new
    // epoch-2 head has no identity coverage and requires full source migration.
    let mut checkpoint = ChildGuard(
        Command::new(&binary)
            .args(["checkpoint", "--data-dir"])
            .arg(target.path())
            .stdout(Stdio::from(
                fs::File::create(logs.path().join("continued-stdout")).unwrap(),
            ))
            .stderr(Stdio::from(
                fs::File::create(logs.path().join("continued-stderr")).unwrap(),
            ))
            .spawn()
            .unwrap(),
    );
    assert!(
        checkpoint.wait().unwrap().success(),
        "continued checkpoint: {}",
        fs::read_to_string(logs.path().join("continued-stderr")).unwrap()
    );
    let db = Database::open(test_config::bounded_database_fixture(target.path())).unwrap();
    assert!(db.recovery_stats.projection_event_shape.records > 0);
    assert_inventory(&db, &expected);
    let continued = identity(&db, "tenant-a", ObjectKind::Resource, "old-continued").unwrap();
    assert_eq!(
        (continued.version, continued.commit_seq),
        (1, result.commit_seq)
    );
    assert_eq!(
        db.resource("tenant-a", "old-continued", None)
            .unwrap()
            .attributes["owner"],
        "untrusted-owner"
    );
    assert_eq!(
        db.current_object_policy(&admin, 30_000)
            .unwrap()
            .security_state(&db)
            .unwrap(),
        original_security
    );
    db.verify().unwrap();
    assert_eq!(hash(), expected_digest);
}
