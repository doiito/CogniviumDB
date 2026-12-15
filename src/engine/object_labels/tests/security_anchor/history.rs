use super::super::compatibility::{checkpoint, data_tree, file_digest};
use super::*;
use cognivium_policy_floor::PrivateFilePolicyFloors;
#[cfg(feature = "fault-injection")]
mod faults;
fn work() -> ResourceBudget {
    ResourceBudget::new(
        4096,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    )
}
fn link(db: &Database, generation: u64) -> Option<authority::SecurityHistoryLink> {
    let head = db.state.read().unwrap().commit_seq;
    let snapshot =
        authority::AuthorityRepository::capture_authority(&db.storage, head, head).unwrap();
    snapshot
        .security_history_link(
            "tenant-a",
            generation,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap()
}
#[test]
fn live_security_history_is_in_the_native_batch_and_host_backfill_keeps_wal_bytes() {
    let root = tempfile::tempdir().unwrap();
    let config = test_config::bounded_database_fixture(root.path());
    let db = Database::open(config.clone()).unwrap();
    seed(&db);
    policy(&db, 2, Some(1), true);
    policy(&db, 3, Some(2), true);
    let current = security(&db);
    assert_eq!(
        link(&db, current.generation()).unwrap().current,
        current.chain_state()
    );
    let before = load_checkpoint_records(&db.storage, 5)
        .unwrap()
        .into_iter()
        .map(|r| serde_json::to_vec(&r).unwrap())
        .collect::<Vec<_>>();
    let report = db
        .backfill_object_security_history(
            &db.trusted_host_security_history_maintenance(),
            &operator(),
            &mut work(),
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            report.source_head,
            report.security_links,
            report.scanned_records
        ),
        (5, 4, 5)
    );
    assert_eq!(
        load_checkpoint_records(&db.storage, 5)
            .unwrap()
            .into_iter()
            .map(|r| serde_json::to_vec(&r).unwrap())
            .collect::<Vec<_>>(),
        before
    );
    drop(db);
    let db = Database::open(config).unwrap();
    assert!(db.recovery_stats.security_history_backfill.is_none());
    assert_eq!(security(&db), current);
    let mut denied = ResourceBudget::new(
        0,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    );
    assert!(
        db.backfill_object_security_history(
            &db.trusted_host_security_history_maintenance(),
            &operator(),
            &mut denied
        )
        .is_err()
    );
    assert_eq!(security(&db), current);
    let foreign = tempfile::tempdir().unwrap();
    let foreign = Database::open(test_config::bounded_database_fixture(foreign.path())).unwrap();
    assert!(
        matches!(foreign.backfill_object_security_history(&db.trusted_host_security_history_maintenance(),&operator(),&mut work()),
        Err(Error::CodedConflict {code,..}) if code=="OBJECT_SECURITY_HISTORY_DATABASE_MISMATCH")
    );
    let stranger =
        ObjectPolicyPrincipal::authenticated("tenant-a", "stranger", 7, [0x51; 32], scope(None))
            .unwrap();
    assert!(matches!(
        db.backfill_object_security_history(
            &db.trusted_host_security_history_maintenance(),
            &stranger,
            &mut work()
        ),
        Err(Error::Forbidden)
    ));
}

#[test]
#[ignore = "requires source-bound actual multi-policy predecessor baseline and daemon"]
fn actual_old_multigeneration_policy_backfills_once_and_native_proof_crosses_legacy() {
    let baseline = PathBuf::from(
        std::env::var_os("COGNIVIUM_SECURITY_HISTORY_BASELINE").expect("actual old baseline"),
    );
    let binary = PathBuf::from(
        std::env::var_os("COGNIVIUM_ANCHOR_PREVIOUS_WRITER").expect("actual old daemon"),
    );
    let expected = std::env::var("COGNIVIUM_ANCHOR_PREVIOUS_BLAKE3").unwrap();
    assert_eq!(
        Digest::from_blake3_bytes(file_digest(&binary)).value,
        expected
    );
    let root = tempfile::tempdir().unwrap();
    copy_tree(&baseline, root.path()).unwrap();
    let config = test_config::bounded_database_fixture(root.path());
    let mut readonly = config.clone();
    readonly.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let before = data_tree(root.path());
    let db = Database::open(readonly).unwrap();
    assert!(db.recovery_stats.security_history_backfill.is_none());
    assert!(link(&db, 2).is_none());
    drop(db);
    assert_eq!(before, data_tree(root.path()));
    let db = Database::open(config.clone()).unwrap();
    let report = db
        .recovery_stats
        .security_history_backfill
        .as_ref()
        .expect("actual startup backfill");
    assert_eq!(
        (
            report.source_head,
            report.security_links,
            report.scanned_records
        ),
        (5, 4, 5)
    );
    let first = link(&db, 2).unwrap();
    let base = first.current;
    let old = security(&db);
    assert_eq!((old.generation(), old.commit_seq()), (4, 5));
    assert_eq!(link(&db, 3).unwrap().previous, Some(base));
    drop(db);
    // The actual unchanged predecessor also accepts the added derived rows.
    let logs = tempfile::tempdir().unwrap();
    let (status, error) = checkpoint(&binary, root.path(), logs.path());
    assert!(status.success(), "old decoder positive: {error}");
    let db = Database::open(config.clone()).unwrap();
    assert!(db.recovery_stats.security_history_backfill.is_none());
    assert_eq!(security(&db), old);
    db.bind_object_security_anchor(&operator(), &authority(), "bind", 30_000)
        .unwrap();
    // Place the independently selected source outside the database root.
    let control_root = tempfile::tempdir().unwrap();
    let source = control_root.path().join("independent.json");
    std::fs::write(&source,json!({"schema_version":2,"authority":"control-a","catalog_generation":1,"floors":[{
        "tenant":"tenant-a","policy_generation":2,"policy_digest":blake3::Hash::from_bytes(first.policy_digest).to_hex().to_string(),
        "security_generation":base.generation,"security_digest":blake3::Hash::from_bytes(base.digest).to_hex().to_string()}]}).to_string()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let provider: Arc<PrivateFilePolicyFloors> = db
        .private_file_object_policy_floors(&source, "control-a", Duration::from_secs(30), 30_000)
        .unwrap();
    let prepared = db
        .prepare_object_security_succession(
            &operator(),
            &authority(),
            provider,
            &mut work(),
            30_000,
        )
        .unwrap();
    assert_eq!(
        prepared
            .proof(&db)
            .unwrap()
            .steps()
            .iter()
            .map(|s| s.commit_seq)
            .collect::<Vec<_>>(),
        [4, 5, 6]
    );
    db.checkpoint().unwrap();
    drop(prepared);
    drop(db);
    let db = Database::open(config).unwrap();
    assert!(db.recovery_stats.security_history_backfill.is_none());
    assert_eq!(security(&db).generation(), 5);
    let assert_proof = |database: &Database, commits: &[u64]| {
        let provider = database
            .private_file_object_policy_floors(
                &source,
                "control-a",
                Duration::from_secs(30),
                30_000,
            )
            .unwrap();
        let prepared = database
            .prepare_object_security_succession(
                &operator(),
                &authority(),
                provider,
                &mut work(),
                30_000,
            )
            .unwrap();
        assert_eq!(
            prepared
                .proof(database)
                .unwrap()
                .steps()
                .iter()
                .map(|s| s.commit_seq)
                .collect::<Vec<_>>(),
            commits
        );
        assert_eq!(link(database, 2).unwrap().current, base);
    };
    let backup_root = tempfile::tempdir().unwrap();
    let backup = backup_root.path().join("backup");
    db.backup(&backup).unwrap();
    {
        let restore_root = tempfile::tempdir().unwrap();
        copy_tree(&backup, restore_root.path()).unwrap();
        let restored =
            Database::open(test_config::bounded_database_fixture(restore_root.path())).unwrap();
        assert_proof(&restored, &[4, 5, 6]);
        drop(restored);
        let mut readonly = test_config::bounded_database_fixture(restore_root.path());
        readonly.access_mode = DatabaseAccessMode::ReadOnlyReplica;
        let restored = Database::open(readonly).unwrap();
        assert!(restored.recovery_stats.security_history_backfill.is_none());
        assert_proof(&restored, &[4, 5, 6]);
    }
    // A real seed plus canonical linked tail must retain the old predecessor
    // points when the installed replica is reopened read-only.
    let lineage = cognivium_replication_api::LineageId::parse("legacy-history-lineage").unwrap();
    let source_id = cognivium_replication_api::SourceId::parse("legacy-history-source").unwrap();
    db.enable_replication_source(ReplicationSourceEnableRequest {
        backup_directory: backup.clone(),
        lineage_id: lineage.clone(),
        source_id: source_id.clone(),
        term: 1,
    })
    .unwrap();
    policy(&db, 4, Some(3), true);
    let batch = db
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
    assert_eq!((batch.first_commit_seq, batch.last_commit_seq), (7, 7));
    let replica_root = tempfile::tempdir().unwrap();
    let mut replica_config =
        test_config::bounded_database_fixture(&replica_root.path().join("replica"));
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    Database::initialize_managed_replica(
        replica_config.clone(),
        ManagedReplicaSeedRequest {
            backup_directory: backup,
            lineage_id: lineage,
            source_id,
            term: 1,
        },
    )
    .unwrap();
    let io = cognivium_resource_governor::DeviceIoGovernor::new(
        cognivium_resource_governor::IoGovernorConfig::default(),
    )
    .unwrap();
    let packages = cognivium_replication_local::LocalPackageStore::open(
        root.path().join("replication"),
        io,
        replica_config.replication,
    )
    .unwrap();
    Database::install_managed_replica(
        replica_config.clone(),
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: 7,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    let replica = Database::open_managed_replica(replica_config).unwrap();
    assert!(replica.recovery_stats.security_history_backfill.is_none());
    assert_proof(&replica, &[4, 5, 6, 7]);
    assert_eq!(security(&replica), security(&db));
    assert_eq!(
        Digest::from_blake3_bytes(file_digest(&binary)).value,
        expected
    );
}
