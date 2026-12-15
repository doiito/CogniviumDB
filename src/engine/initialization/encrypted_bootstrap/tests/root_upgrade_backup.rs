//! Real backup publication/private installation; no directory-copy substitute.
use super::root_upgrade_fixture::{Closed, Fixture};
use super::tests::replay_resources;
use super::*;
use crate::engine::test_tempdir as tempfile;
use cognivium_common::database_format::{ENCRYPTED_ROOT_V2, ENCRYPTED_ROOT_V3};
use cognivium_resource_governor::DeviceIoOperationLimits;
use std::{collections::BTreeMap, time::Duration};

fn tree(directory: &Path) -> BTreeMap<String, String> {
    fn visit(root: &Path, directory: &Path, entries: &mut BTreeMap<String, String>) {
        for entry in fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            let metadata = fs::symlink_metadata(&path).unwrap();
            if metadata.is_dir() {
                visit(root, &path, entries);
            } else {
                assert!(metadata.is_file());
                entries.insert(
                    path.strip_prefix(root)
                        .unwrap()
                        .to_string_lossy()
                        .into_owned(),
                    blake3::hash(&fs::read(path).unwrap()).to_hex().to_string(),
                );
            }
        }
    }
    let mut entries = BTreeMap::new();
    visit(directory, directory, &mut entries);
    entries
}

fn publish(f: &Fixture, output: &Path) -> BackupManifest {
    let config = DatabaseConfig::new(&f.directory);
    let memory = MemoryConsolidationMemory::new_replay(f.parent.clone());
    let replay = replay_resources(&config, &f.parent, &memory);
    let (original, observer) =
        f.io.observe_read_operation(
            &SharedMemoryBudget::new(512),
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 64 * 1024 * 1024,
                maximum_metadata_operations: 4096,
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let (data, artifacts) = original
        .run_with_inherited_deadline(None, || {
            Ok(f.runtime
                .capture_root_backup_data_for_test(Deadline::unbounded()))
        })
        .unwrap()
        .unwrap();
    assert_eq!((data.head(), data.durable_head()), (1, 1));
    let captured = observer.receipt().unwrap();
    assert_eq!(
        (captured.admitted_data_bytes, captured.metadata_operations),
        (0, 0)
    );
    let mut plan = BackupPlan::new(BackupLimits::default())
        .unwrap()
        .with_source_owner_memory(&f.parent)
        .unwrap();
    for name in ["FORMAT", "DATABASE_ID"] {
        crate::engine::backup::add_source(
            &mut plan,
            name.into(),
            f.directory.join(name),
            None,
            &f.io,
        )
        .unwrap();
    }
    data.authenticate_into_plan(&config, &replay, &mut plan)
        .unwrap();
    artifacts
        .authenticate()
        .unwrap()
        .add_to_plan(&mut plan)
        .unwrap();
    let resources = super::tests::resources(
        f.io.clone(),
        f.provider.clone(),
        super::root_upgrade_fixture::DATABASE_ID,
    );
    let manifest = cognivium_backup_local::publish_with_io(
        plan,
        output,
        1,
        1,
        &BackupIo::shared(f.io.clone(), IoContext::bulk()),
        |path| {
            let mut target = config.clone();
            target.data_dir = path.to_path_buf();
            EncryptedBootstrap::validate_existing_backup_target(&target, &resources, &replay, 1)
                .map_err(|e| StableError::new("ROOT_BACKUP_TARGET", e.to_string()))
        },
    )
    .unwrap();
    assert_eq!(manifest.commit_seq, 1);
    let copied = observer.receipt().unwrap();
    assert!(copied.admitted_data_bytes > 0 && copied.metadata_operations > 0);
    assert_eq!(
        original.capture_write_operation().unwrap_err().code,
        "IO_OPERATION_READ_ONLY"
    );
    manifest
}

fn reopen(f: &Closed, config: &DatabaseConfig) -> EncryptedDatabaseRuntime {
    let memory = MemoryConsolidationMemory::new_replay(f.parent.clone());
    EncryptedBootstrap::open_replayed_for_runtime(
        config,
        f.resources(),
        replay_resources(config, &f.parent, &memory),
    )
    .unwrap()
    .into_database_runtime(
        EncryptedIndexRuntimeResources {
            index_memory: &IndexMemoryRuntime::isolated(64 * 1024 * 1024),
            metadata_memory: &SharedMemoryBudget::new(64 * 1024),
            paged_vector: &PagedVectorResources::isolated(64 * 1024 * 1024),
            paged_fulltext: &PagedFullTextResources::isolated(64 * 1024 * 1024),
            learned_sparse: None,
        },
        SharedMemoryBudget::new(16 * 1024 * 1024),
    )
    .unwrap()
}

#[test]
fn real_backup_and_private_restore_preserve_pre_upgrade_rollback_and_durable_v3() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let f = Fixture::new(true);
    let input = crate::engine::tests::input();
    let seed = f
        .runtime
        .ingest("root-backup", "seed", input.clone())
        .unwrap();
    assert_eq!(seed.commit_seq, 1);
    let observation = serde_json::to_value(
        f.runtime
            .observation_snapshot("root-backup", &seed.external_observation_id)
            .unwrap(),
    )
    .unwrap();
    f.runtime.flush_storage_for_backup_test().unwrap();
    let backups = tempfile::tempdir().unwrap();
    let rollback = backups.path().join("before-upgrade");
    let rollback_manifest = publish(&f, &rollback);
    assert_eq!(
        fs::read(rollback.join("FORMAT")).unwrap(),
        ENCRYPTED_ROOT_V2
    );
    let rollback_tree = tree(&rollback);
    let (write, _observer) = f.operation(4096, 128);
    let fence = f.capture(&write).unwrap().complete().unwrap();
    f.runtime.require_root_upgrade_current(&fence).unwrap();
    drop(fence);
    assert_eq!(
        fs::read(f.directory.join("FORMAT")).unwrap(),
        ENCRYPTED_ROOT_V3
    );
    let upgraded = backups.path().join("after-upgrade");
    let upgraded_manifest = publish(&f, &upgraded);
    assert_eq!(
        fs::read(upgraded.join("FORMAT")).unwrap(),
        ENCRYPTED_ROOT_V3
    );
    let upgraded_tree = tree(&upgraded);
    assert_eq!(tree(&rollback), rollback_tree);
    assert_eq!(
        f.runtime
            .ingest("root-backup", "later", input.clone())
            .unwrap()
            .commit_seq,
        2
    );
    let closed = f.close();
    let mut receipts = Vec::new();
    for (version, backup, expected, original_tree, marker) in [
        (
            2,
            &rollback,
            &rollback_manifest,
            &rollback_tree,
            ENCRYPTED_ROOT_V2,
        ),
        (
            3,
            &upgraded,
            &upgraded_manifest,
            &upgraded_tree,
            ENCRYPTED_ROOT_V3,
        ),
    ] {
        let target = tempfile::tempdir().unwrap();
        let config = DatabaseConfig::new(target.path().join("installed"));
        let memory = MemoryConsolidationMemory::new_replay(closed.parent.clone());
        let manifest = EncryptedBootstrap::restore_published_backup_privately(
            backup,
            &config,
            &closed.resources(),
            closed.resources(),
            replay_resources(&config, &closed.parent, &memory),
        )
        .unwrap();
        assert_eq!(&manifest, expected);
        assert_eq!(fs::read(config.data_dir.join("FORMAT")).unwrap(), marker);
        assert!(
            !config
                .data_dir
                .join(".FORMAT.retention-v3.upgrade")
                .exists()
        );
        let runtime = reopen(&closed, &config);
        let metrics = runtime.metrics_snapshot().unwrap();
        assert!(metrics.ready);
        assert_eq!(
            (metrics.wal_head, metrics.storage_head, metrics.state_head),
            (1, 1, 1)
        );
        let actual = runtime
            .observation_snapshot("root-backup", &seed.external_observation_id)
            .unwrap();
        assert_eq!(serde_json::to_value(actual).unwrap(), observation);
        let replay = runtime
            .ingest("root-backup", "seed", input.clone())
            .unwrap();
        assert!(replay.idempotent_replay);
        assert_eq!(replay.commit_seq, 1);
        assert_eq!(replay.external_observation_id, seed.external_observation_id);
        assert_eq!(replay.claim_ids, seed.claim_ids);
        assert_eq!(
            runtime
                .ingest("root-backup", "restored-write", input.clone())
                .unwrap()
                .commit_seq,
            2
        );
        assert_eq!(tree(backup), *original_tree);
        assert_eq!(
            fs::read(closed.directory.join("FORMAT")).unwrap(),
            ENCRYPTED_ROOT_V3
        );
        receipts.push(serde_json::json!({"format":version,"manifest":manifest,"backup_tree":original_tree,"installed_tree":tree(&config.data_dir),"original_observation":observation,"restored_head":1,"next_commit":2}));
        drop(runtime);
        assert_eq!(closed.parent.usage().used, 0);
    }
    assert_eq!(tree(&rollback), rollback_tree);
    assert_eq!(tree(&upgraded), upgraded_tree);
    if let Some(path) = std::env::var_os("COGNIVIUM_ROOT_BACKUP_EVIDENCE") {
        let path = PathBuf::from(path);
        assert!(!path.exists());
        let runner = PathBuf::from(std::env::var_os("COGNIVIUM_NATIVE_RECORDS").unwrap())
            .join(format!("{}.json", std::process::id()));
        let program: serde_json::Value =
            serde_json::from_slice(&fs::read(runner).unwrap()).unwrap();
        assert_eq!(program["pid"].as_u64(), Some(u64::from(std::process::id())));
        assert_eq!(
            program["program"].as_str(),
            Some(std::env::current_exe().unwrap().to_str().unwrap())
        );
        fs::write(
            path,
            serde_json::to_vec_pretty(
                &serde_json::json!({"program":program,"copies":receipts,"full_product_complete":false}),
            )
            .unwrap(),
        )
        .unwrap();
    }
}
