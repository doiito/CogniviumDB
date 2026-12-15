//! Real Root H/S and retained-pack inputs through publisher and target recovery.
use super::*;
use crate::engine::test_tempdir as tempfile;
use cognivium_resource_governor::DeviceIoOperationLimits;

struct Fixture {
    runtime: EncryptedDatabaseRuntime,
    root: super::captured_storage_prefix::Input,
    config: DatabaseConfig,
    catalog: SharedMemoryBudget,
    provider: Arc<FakeProvider>,
    io: DeviceIoGovernor,
}
impl Fixture {
    fn new() -> Self {
        let root = super::captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
        let config = DatabaseConfig::new(root.path());
        let catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
        let memory = MemoryConsolidationMemory::new_replay(catalog.clone());
        let provider = Arc::new(FakeProvider::default());
        let io = governor();
        let replayed = EncryptedBootstrap::open_replayed_for_runtime(
            &config,
            resources(io.clone(), provider.clone(), DATABASE_ID),
            replay_resources(&config, &catalog, &memory),
        )
        .unwrap();
        let runtime = replayed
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
            .unwrap();
        Self {
            runtime,
            root,
            config,
            catalog,
            provider,
            io,
        }
    }
    fn ingest(&self, key: &str) {
        self.runtime
            .ingest("captured-root-data", key, crate::engine::tests::input())
            .unwrap();
    }
}

fn publish_after_advance(with_pack: bool) {
    let f = Fixture::new();
    f.ingest("durable-prefix");
    f.runtime.flush_storage_for_backup_test().unwrap();
    if with_pack {
        let phase = f
            .runtime
            .capture_encrypted_checkpoint_phase_a(
                cognivium_wal::EncryptedWalRetentionPlanMode::Advance,
            )
            .unwrap()
            .unwrap();
        let candidate = super::history_checkpoint::prove_phase_candidate(
            &phase,
            f.root.path(),
            &f.config,
            f.provider.as_ref(),
            &f.io,
        );
        f.runtime
            .publish_verified_encrypted_checkpoint(phase, candidate)
            .unwrap();
    }
    f.ingest("mutable-suffix");
    let observer_memory = SharedMemoryBudget::new(512);
    let (original, observer) =
        f.io.observe_read_operation(
            &observer_memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 64 * 1024 * 1024,
                maximum_metadata_operations: 4096,
            },
            Deadline::after(std::time::Duration::from_secs(30)),
        )
        .unwrap();
    let (data, artifacts) = original
        .run_with_inherited_deadline(None, || {
            Ok(f.runtime
                .capture_root_backup_data_for_test(Deadline::unbounded()))
        })
        .unwrap()
        .unwrap();
    assert_eq!((data.head(), data.durable_head()), (2, 1));
    let capture_receipt = observer.receipt().unwrap();
    assert_eq!(
        (
            capture_receipt.metadata_operations,
            capture_receipt.admitted_data_bytes
        ),
        (0, 0)
    );
    for key in ["advance-one", "advance-two"] {
        f.ingest(key);
        f.runtime.flush_storage_for_backup_test().unwrap();
    }
    assert_eq!(f.runtime.heads().unwrap(), (4, 4, 4));
    let diagnostic = super::captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    if with_pack {
        let pack_root = f.root.path().join("recovery-encrypted");
        let pack = fs::read_dir(&pack_root)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|s| s == "enc"))
            .unwrap();
        fs::rename(&pack, diagnostic.path().join("original-pack.enc")).unwrap();
        fs::write(&pack, b"unrelated replacement inode").unwrap();
    }
    let memory = MemoryConsolidationMemory::new_replay(f.catalog.clone());
    let replay = replay_resources(&f.config, &f.catalog, &memory);
    let mut plan = BackupPlan::new(BackupLimits::default())
        .unwrap()
        .with_source_owner_memory(&f.catalog)
        .unwrap();
    for name in ["FORMAT", "DATABASE_ID"] {
        crate::engine::backup::add_source(
            &mut plan,
            name.into(),
            f.root.path().join(name),
            None,
            &f.io,
        )
        .unwrap();
    }
    data.authenticate_into_plan(&f.config, &replay, &mut plan)
        .unwrap();
    artifacts
        .authenticate()
        .unwrap()
        .add_to_plan(&mut plan)
        .unwrap();
    let before_copy = observer.receipt().unwrap();
    assert!(before_copy.admitted_data_bytes > 0 && before_copy.metadata_operations > 0);
    let target = super::captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    let output = target.path().join("backup");
    let target_resources = resources(f.io.clone(), f.provider.clone(), DATABASE_ID);
    let result = cognivium_backup_local::publish_with_io(
        plan,
        &output,
        2,
        1,
        &BackupIo::shared(f.io.clone(), IoContext::bulk()),
        |path| {
            let mut config = f.config.clone();
            config.data_dir = path.to_path_buf();
            EncryptedBootstrap::validate_existing_backup_target(
                &config,
                &target_resources,
                &replay,
                2,
            )
            .map_err(|e| StableError::new("CAPTURED_ROOT_TARGET", e.to_string()))
        },
    )
    .unwrap();
    assert_eq!(result.commit_seq, 2);
    let after_copy = observer.receipt().unwrap();
    assert!(after_copy.admitted_data_bytes > before_copy.admitted_data_bytes);
    assert!(after_copy.metadata_operations > before_copy.metadata_operations);
    assert_eq!(
        original.capture_write_operation().unwrap_err().code,
        "IO_OPERATION_READ_ONLY"
    );
    assert_eq!(observer_memory.usage().used, 512);
    let mut published = f.config.clone();
    published.data_dir = output;
    assert_eq!(
        EncryptedBootstrap::verify_published_backup_target(&published, &target_resources, &replay)
            .unwrap()
            .commit_seq,
        2
    );
}

#[test]
fn captured_original_storage_s_and_wal_h_restore_after_both_control_slots_advance() {
    publish_after_advance(false);
}

#[test]
fn captured_retained_pack_and_storage_restore_h_without_reopening_replaced_pack_path() {
    publish_after_advance(true);
}

#[test]
fn capture_refuses_original_catalog_pressure_and_expiry_without_provider_or_io() {
    let f = Fixture::new();
    f.ingest("original-parent");
    let before = f.io.snapshot().unwrap();
    let calls = (
        f.provider.generates.load(Ordering::SeqCst),
        f.provider.decrypts.load(Ordering::SeqCst),
    );
    let capture = f
        .runtime
        .capture_root_backup_data_for_test(Deadline::unbounded())
        .unwrap();
    drop(capture);
    let usage = f.catalog.usage();
    let full = f.catalog.reserve(usage.limit - usage.used).unwrap();
    assert!(matches!(
        f.runtime
            .capture_root_backup_data_for_test(Deadline::unbounded()),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(f.catalog.usage().used, usage.limit);
    drop(full);
    assert_eq!(f.catalog.usage().used, usage.used);
    assert!(
        f.runtime
            .capture_root_backup_data_for_test(Deadline::after(std::time::Duration::ZERO))
            .is_err()
    );
    assert_eq!(f.catalog.usage().used, usage.used);
    assert_eq!(f.io.snapshot().unwrap(), before);
    assert_eq!(
        (
            f.provider.generates.load(Ordering::SeqCst),
            f.provider.decrypts.load(Ordering::SeqCst),
        ),
        calls
    );
}
