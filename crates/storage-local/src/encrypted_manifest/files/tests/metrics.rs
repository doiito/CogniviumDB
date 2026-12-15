//! Real filesystem oracles for the owner-maintained byte ledger.
use super::*;
use std::io::{Seek, SeekFrom};
use std::panic::{AssertUnwindSafe, catch_unwind};
mod control_prepared;
mod control_write_order;
mod control_write_peak;
mod durable_outputs;
mod pending_namespace;

struct MetricsFailureRoot(Option<tempfile::TempDir>);

impl MetricsFailureRoot {
    fn new() -> Self {
        Self(Some(tempfile::tempdir().unwrap()))
    }

    fn path(&self) -> &Path {
        self.0.as_ref().unwrap().path()
    }
}

impl Drop for MetricsFailureRoot {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "retained_storage_metrics_failure_root={}",
                self.0.take().unwrap().keep().display()
            );
        }
    }
}

#[derive(Clone, Copy)]
struct Fixture<'a> {
    path: &'a Path,
    config: &'a LocalStorageConfig,
    readers: SemanticReaders<'a>,
    governor: &'a DeviceIoGovernor,
    memory: &'a SharedMemoryBudget,
    provider: &'a Arc<TestProvider>,
}
impl<'a> Fixture<'a> {
    fn reopen(&self) -> (EncryptedManifestFiles<'a>, EncryptedManifest) {
        EncryptedManifestFiles::reopen(
            self.path,
            self.config,
            self.readers,
            self.governor,
            self.memory,
            self.provider.as_ref(),
            trusted_root(),
        )
        .unwrap()
    }
    fn rebind<'b>(
        &'b self,
        memory: &'b SharedMemoryBudget,
        detached: &mut Option<DetachedEncryptedManifestFiles>,
    ) -> Result<EncryptedManifestFiles<'b>> {
        EncryptedManifestFiles::rebind(
            EncryptedOwnerDependencies {
                database_dir: self.path,
                config: self.config,
                readers: self.readers,
                governor: self.governor,
                memory,
                provider: self.provider.as_ref(),
                root: trusted_root(),
            },
            detached,
        )
    }
}
fn with_owner(run: impl FnOnce(EncryptedManifestFiles<'_>, EncryptedManifest, Fixture<'_>)) {
    with_owner_config(LocalStorageConfig::default(), run);
}

fn with_owner_config(
    config: LocalStorageConfig,
    run: impl FnOnce(EncryptedManifestFiles<'_>, EncryptedManifest, Fixture<'_>),
) {
    let directory = MetricsFailureRoot::new();
    write_root(directory.path());
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = Arc::new(TestProvider::new());
    let fixture = Fixture {
        path: directory.path(),
        config: &config,
        readers: SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        governor: &governor,
        memory: &memory,
        provider: &provider,
    };
    let (owner, first) = EncryptedManifestFiles::initialize(
        fixture.path,
        fixture.config,
        fixture.readers,
        fixture.governor,
        fixture.memory,
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    run(owner, first, fixture);
}
fn disk_total(path: &Path) -> u64 {
    fs::read_dir(path.join("base"))
        .unwrap()
        .map(|entry| {
            let metadata = entry.unwrap().metadata().unwrap();
            assert!(metadata.is_file());
            metadata.len()
        })
        .sum()
}
fn assert_owner_bytes(
    owner: &EncryptedManifestFiles<'_>,
    manifest: &EncryptedManifest,
    path: &Path,
) {
    let slot = owner.head.as_ref().unwrap().slot;
    let base = path.join("base");
    let active = fs::metadata(base.join(HEAD_NAME)).unwrap().len()
        + fs::metadata(base.join(SLOT_NAMES[slot as usize]))
            .unwrap()
            .len()
        + logical_files(manifest)
            .map(|file| fs::metadata(base.join(&file.name)).unwrap().len())
            .sum::<u64>();
    assert_eq!(
        owner.physical_metrics.snapshot().unwrap(),
        (active, disk_total(path))
    );
}

#[test]
fn physical_ledger_tracks_real_control_staging_seek_drop_orphan_and_reopen() {
    with_owner(|mut owner, first, f| {
        assert_owner_bytes(&owner, &first, f.path);
        let mut current = publish_single_encrypted_base(
            &mut owner,
            &first,
            &ResourceId::parse("ledger-base").unwrap(),
            &vec![7; 90_000],
        );
        assert_owner_bytes(&owner, &current, f.path);
        for _ in 0..3 {
            let next = next_generation(&current);
            owner.publish_from(Some(&current), &next).unwrap();
            current = next;
            assert_owner_bytes(&owner, &current, f.path);
        }
        let before = owner.physical_metrics.snapshot().unwrap();
        let mut staged = owner
            .stage_file(current.generation + 1, 0, crate::manifest::FileRole::Base)
            .unwrap();
        staged.write_all(&vec![9; 90_000]).unwrap();
        staged.seek(SeekFrom::Start(0)).unwrap();
        staged.write_all(b"replace prefix").unwrap();
        assert_owner_bytes(&owner, &current, f.path);
        drop(staged);
        assert_eq!(owner.physical_metrics.snapshot().unwrap(), before);
        let mut staged = owner
            .stage_file(current.generation + 1, 0, crate::manifest::FileRole::Base)
            .unwrap();
        staged.write_all(&vec![5; 70_000]).unwrap();
        let (orphan, _) = staged.finish().unwrap();
        assert!(orphan.exists());
        assert_owner_bytes(&owner, &current, f.path);
        drop(owner);
        let (mut reopened, manifest) = f.reopen();
        assert_eq!(
            serde_json::to_value(&manifest).unwrap(),
            serde_json::to_value(&current).unwrap()
        );
        assert_owner_bytes(&reopened, &manifest, f.path);
        let reclaimed = reopened.reclaim_orphans(&manifest).unwrap();
        assert_eq!(reclaimed.removed_files, 1);
        assert!(!orphan.exists());
        assert_owner_bytes(&reopened, &manifest, f.path);
    });
}

#[test]
fn physical_ledger_control_errors_and_unwind_preserve_actual_residue_and_reopen() {
    for panic in [false, true] {
        for point in [
            FaultPoint::SlotFileSynced,
            FaultPoint::SlotReplaced,
            FaultPoint::SlotDirectorySynced,
            FaultPoint::HeadFileSynced,
            FaultPoint::HeadReplaced,
            FaultPoint::HeadDirectorySynced,
        ] {
            with_owner(|mut owner, first, f| {
                let next = next_generation(&first);
                let result = catch_unwind(AssertUnwindSafe(|| {
                    owner.publish_with_hook(Some(&first), &next, &|observed| {
                        if observed == point {
                            if panic {
                                panic!("ledger actual Control {point:?}");
                            }
                            return Err(StableError::new(
                                "LEDGER_CONTROL_FAULT",
                                "injected existing boundary",
                            ));
                        }
                        Ok(())
                    })
                }));
                if panic {
                    assert!(result.is_err());
                } else {
                    assert_eq!(result.unwrap().unwrap_err().code, "LEDGER_CONTROL_FAULT");
                }
                assert!(
                    owner
                        .physical_metrics
                        .publication_status()
                        .recovery_required
                );
                assert_eq!(
                    owner.physical_metrics.snapshot().unwrap().1,
                    disk_total(f.path)
                );
                drop(owner);
                let (mut reopened, manifest) = f.reopen();
                assert_owner_bytes(&reopened, &manifest, f.path);
                reopened.reclaim_orphans(&manifest).unwrap();
                assert_owner_bytes(&reopened, &manifest, f.path);
            });
        }
    }
}

#[test]
fn physical_ledger_original_account_exact_short_pressure_rebind_and_last_drop() {
    with_owner(|owner, first, f| {
        let metrics = owner.physical_metrics();
        let view_metadata = owner
            .current_view
            .as_ref()
            .unwrap()
            .metadata_owner
            .as_ref()
            .unwrap()
            .bytes();
        let baseline = f.memory.usage().used;
        assert!(baseline > 0);
        let progress = metrics.track_file().unwrap();
        let fee = f.memory.usage().used - baseline;
        assert!(fee > 0);
        drop(progress);
        let short = f
            .memory
            .reserve(f.memory.usage().limit - baseline - fee + 1)
            .unwrap();
        assert_eq!(
            metrics.track_file().unwrap_err().code,
            "MEMORY_BUDGET_EXCEEDED"
        );
        drop(short);
        let exact = f
            .memory
            .reserve(f.memory.usage().limit - baseline - fee)
            .unwrap();
        let progress = metrics.track_file().unwrap();
        assert_eq!(f.memory.usage().used, f.memory.usage().limit);
        drop(progress);
        drop(exact);
        let pressure = f
            .memory
            .reserve(f.memory.usage().limit - baseline - 1)
            .unwrap();
        let io = f.governor.snapshot().unwrap();
        assert_owner_bytes(&owner, &first, f.path);
        assert_eq!(io.classes, f.governor.snapshot().unwrap().classes);
        drop(pressure);
        let mut detached = Some(owner.detach().unwrap());
        assert_eq!(f.memory.usage().used, baseline);
        let wrong = memory();
        assert_eq!(
            f.rebind(&wrong, &mut detached).unwrap_err().code,
            "STORAGE_CORRUPT"
        );
        assert!(detached.is_some());
        let owner = f.rebind(f.memory, &mut detached).unwrap();
        assert_eq!(f.memory.usage().used, baseline);
        assert!(Arc::ptr_eq(&metrics, &owner.physical_metrics));
        drop(owner);
        assert_eq!(
            f.memory.usage().used,
            baseline
                - crate::encrypted_manifest::files::resident_control::charge_bytes()
                - view_metadata
        );
        drop(metrics);
        assert_eq!(f.memory.usage().used, 0);
    });
}

fn assert_operational_matches_disk(storage: &LocalStorage, path: &Path) {
    let full = serde_json::to_value(storage.maintenance_snapshot().unwrap()).unwrap();
    let fast = storage.encrypted_operational_snapshot().unwrap();
    assert_eq!(fast.managed_bytes, disk_total(path));
    let fast = serde_json::to_value(fast).unwrap();
    for (field, value) in fast.as_object().unwrap() {
        assert_eq!(&full[field], value, "operational field {field}");
    }
}

#[test]
fn operational_snapshot_keeps_original_metadata_account_and_device_queue_free() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let resources = StorageResources::isolated(&config).unwrap();
    let account = resources.metadata_memory().clone();
    let device = resources.device_io().clone();
    let provider = Arc::new(TestProvider::new());
    let storage = Arc::new(
        LocalStorage::initialize_empty_encrypted_writable_with_resources(
            directory.path(),
            config.clone(),
            resources,
            provider.clone(),
            trusted_root(),
        )
        .unwrap(),
    );
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    assert_operational_matches_disk(&storage, directory.path());
    let baseline = account.usage().used;
    let pressure = account
        .reserve(account.usage().limit - baseline - 1)
        .unwrap();
    let held = (0..device.snapshot().unwrap().max_inflight_operations)
        .map(|ordinal| {
            device
                .acquire(
                    cognivium_resource_governor::IoRequest::metadata(
                        cognivium_resource_governor::IoClass::Bulk,
                        cognivium_resource_governor::WorkloadId(97_000 + ordinal as u64),
                    ),
                    cognivium_common::Deadline::unbounded(),
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    let before = device.snapshot().unwrap();
    let (send, receive) = std::sync::mpsc::channel();
    let observed = storage.clone();
    let worker = std::thread::spawn(move || {
        let _ = send.send(observed.encrypted_operational_snapshot());
    });
    let result = receive.recv_timeout(std::time::Duration::from_secs(5));
    let after = device.snapshot().unwrap();
    drop(held);
    drop(pressure);
    worker.join().unwrap();
    let snapshot = result.unwrap().unwrap();
    assert_eq!(
        snapshot.metadata_scan_memory.used,
        account.usage().limit - 1
    );
    assert_eq!(before.classes, after.classes);
    assert_eq!(account.usage().used, baseline);
    assert!(!snapshot.publication.recovery_required);
    drop(storage);
    let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_operational_matches_disk(&readonly, directory.path());
}

fn publish_one(storage: &LocalStorage) {
    let sequence = storage.head().unwrap().0 + 1;
    let batch = MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse("metrics-native-row").unwrap(),
            type_url: "metrics.native.row".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: vec![3; 90_000],
        }],
    };
    let prepared = storage.prepare(&batch).unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(sequence),
                durable_lsn: sequence,
            },
        )
        .unwrap();
}

#[test]
fn operational_physical_bytes_follow_freeze_reencryption_old_reader_and_reopen() {
    let directory = tempfile::tempdir().unwrap();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let provider = Arc::new(RotationProvider::new());
    let storage = LocalStorage::initialize_empty_encrypted_writable_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        trusted_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    publish_one(&storage);
    assert_operational_matches_disk(&storage, directory.path());
    assert!(storage.flush_delta().unwrap());
    assert_operational_matches_disk(&storage, directory.path());
    drop(storage);
    let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        rotating_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(1))
        .unwrap();
    let old_reader = storage.snapshot(CommitSeq(1)).unwrap();
    let previous = storage
        .encrypted_operational_snapshot()
        .unwrap()
        .managed_bytes;
    let progress = storage.reencrypt_next_storage_file().unwrap();
    assert!(progress.file_reencrypted);
    assert_operational_matches_disk(&storage, directory.path());
    assert!(
        storage
            .encrypted_operational_snapshot()
            .unwrap()
            .managed_bytes
            > previous
    );
    assert_eq!(
        old_reader
            .get(&ResourceId::parse("metrics-native-row").unwrap())
            .unwrap()
            .unwrap(),
        vec![3; 90_000]
    );
    let no_op = storage.reencrypt_next_storage_file().unwrap();
    assert!(!no_op.manifest_advanced);
    assert_operational_matches_disk(&storage, directory.path());
    drop(old_reader);
    drop(storage);
    let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        retired_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(1))
        .unwrap();
    assert_operational_matches_disk(&storage, directory.path());
    assert_eq!(
        storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&ResourceId::parse("metrics-native-row").unwrap())
            .unwrap()
            .unwrap(),
        vec![3; 90_000]
    );
}

#[test]
fn operational_snapshot_reports_real_storage_fences_and_preserves_partial_bytes() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for fault in [
            StorageFaultPoint::EncryptedRunPrepared,
            StorageFaultPoint::BeforeInstall,
            StorageFaultPoint::Installed,
        ] {
            let directory = tempfile::tempdir().unwrap();
            write_root(directory.path());
            let config = LocalStorageConfig::default();
            let resources = StorageResources::isolated(&config).unwrap();
            let account = resources.metadata_memory().clone();
            let provider = Arc::new(TestProvider::new());
            let storage = LocalStorage::initialize_empty_encrypted_writable_with_resources(
                directory.path(),
                config.clone(),
                resources,
                provider.clone(),
                trusted_root(),
            )
            .unwrap();
            storage
                .finish_encrypted_writable_replay_verified(CommitSeq(0))
                .unwrap();
            publish_one(&storage);
            storage.fault_controller().arm(fault, 1, action).unwrap();
            let result = catch_unwind(AssertUnwindSafe(|| storage.flush_delta()));
            match action {
                FaultAction::Error => {
                    assert_eq!(result.unwrap().unwrap_err().code, "INJECTED_IO_ERROR")
                }
                FaultAction::Panic => assert!(result.is_err()),
                _ => unreachable!(),
            }
            let before = storage.device_io.snapshot().unwrap();
            match storage.encrypted_operational_snapshot() {
                Ok(snapshot) => {
                    assert!(
                        snapshot.publication.recovery_required,
                        "{fault:?}/{action:?}"
                    );
                    assert_eq!(snapshot.logical_head, CommitSeq(1));
                    assert_eq!(snapshot.managed_bytes, disk_total(directory.path()));
                }
                Err(error) => {
                    assert!(matches!(action, FaultAction::Panic));
                    assert_eq!(error.code, "LOCK_POISONED");
                }
            }
            assert_eq!(
                before.classes,
                storage.device_io.snapshot().unwrap().classes
            );
            assert_eq!(
                storage
                    .encrypted_physical
                    .as_ref()
                    .unwrap()
                    .snapshot()
                    .unwrap()
                    .1,
                disk_total(directory.path())
            );
            drop(storage);
            assert_eq!(account.usage().used, 0);
            let reopened = LocalStorage::open_existing_encrypted_writable_with_resources(
                directory.path(),
                config.clone(),
                StorageResources::isolated(&config).unwrap(),
                provider.clone(),
                trusted_root(),
            )
            .unwrap();
            assert_operational_matches_disk(&reopened, directory.path());
        }
    }
}

#[test]
fn actual_os_write_error_keeps_metrics_untrusted_until_real_cleanup_or_reopen() {
    use crate::physical_metrics::ObservedWriter;
    use cognivium_resource_governor::stream_io::GovernedWriter;
    with_owner(|owner, first, f| {
        let metrics = owner.physical_metrics();
        let baseline = metrics.snapshot().unwrap();
        let name = ".MANIFEST.head.tmp-0123456789abcdef0123456789abcdef";
        let path = f.path.join("base").join(name);
        // An empty create contributes zero bytes, exactly as in Control staging.
        drop(
            fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
                .unwrap(),
        );
        let mut file = fs::File::open(&path).unwrap();
        let mut progress = metrics.track_file().unwrap();
        {
            let mut observed = ObservedWriter::new(&mut file, Some(&mut progress));
            assert!(
                GovernedWriter::new(&mut observed, f.governor.clone(), IoContext::maintenance())
                    .write_all(b"actual read-only descriptor error")
                    .is_err()
            );
        }
        assert_eq!(
            metrics.snapshot().unwrap_err().code,
            "STORAGE_METRICS_UNTRUSTED"
        );
        drop(file);
        metadata_io::remove_file(&path, f.governor, IoContext::maintenance()).unwrap();
        progress.removed();
        assert_eq!(metrics.snapshot().unwrap(), baseline);
        drop(progress);

        drop(
            fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
                .unwrap(),
        );
        let mut file = fs::File::open(&path).unwrap();
        let mut progress = metrics.track_file().unwrap();
        {
            let mut observed = ObservedWriter::new(&mut file, Some(&mut progress));
            assert!(
                GovernedWriter::new(&mut observed, f.governor.clone(), IoContext::maintenance())
                    .write_all(b"untrusted abandoned descriptor")
                    .is_err()
            );
        }
        drop(file);
        drop(progress);
        assert!(path.exists());
        assert_eq!(
            metrics.snapshot().unwrap_err().code,
            "STORAGE_METRICS_UNTRUSTED"
        );
        drop(owner);
        let (mut reopened, manifest) = f.reopen();
        assert_eq!(manifest.generation, first.generation);
        assert_owner_bytes(&reopened, &manifest, f.path);
        let report = reopened.reclaim_orphans(&manifest).unwrap();
        assert_eq!(report.removed_files, 1);
        assert!(!path.exists());
        assert_owner_bytes(&reopened, &manifest, f.path);
        // The old observer never gains trust from a new owner's calibration.
        assert_eq!(
            metrics.snapshot().unwrap_err().code,
            "STORAGE_METRICS_UNTRUSTED"
        );
    });
}

pub(super) fn verify_disk_slots_and_header_fee() {
    let directory = MetricsFailureRoot::new();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = TestProvider::new();
    let (mut owner, first) = EncryptedManifestFiles::initialize(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    assert_eq!(first.generation, 1);
    assert!(directory.path().join("base/MANIFEST-0.enc").is_file());
    assert!(directory.path().join("base/MANIFEST.head").is_file());
    assert!(!directory.path().join("base/MANIFEST.json").exists());
    let raw = fs::read(directory.path().join("base/MANIFEST-0.enc")).unwrap();
    assert!(
        !raw.windows(b"format_version".len())
            .any(|bytes| bytes == b"format_version")
    );
    let second = next_generation(&first);
    let receipt = owner.publish_from(Some(&first), &second).unwrap();
    assert_eq!(
        (receipt.generation, receipt.durable_head, receipt.slot),
        (2, 0, 1)
    );
    drop(owner);
    let (owner, opened) = EncryptedManifestFiles::reopen(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let owner_fee = memory.usage().used;
    let view_metadata = owner
        .current_view
        .as_ref()
        .unwrap()
        .metadata_owner
        .as_ref()
        .unwrap()
        .bytes();
    assert!(view_metadata > 0 && owner_fee > view_metadata);
    assert!(owner_fee > 0);
    assert_eq!(opened.generation, 2);
    assert!(directory.path().join("base/MANIFEST-1.enc").is_file());
    let backup = owner.backup_inventory(&opened).unwrap();
    assert_eq!(backup.files.len(), 2);
    assert!(
        !backup
            .files
            .contains(&directory.path().join("base/MANIFEST-0.enc"))
    );
    assert_eq!(
        owner
            .backup_inventory(&next_generation(&opened))
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );
    let head_path = directory.path().join("base/MANIFEST.head");
    let mut raw_head = fs::read(&head_path).unwrap();
    let last = raw_head.len() - 1;
    raw_head[last] ^= 1;
    fs::write(&head_path, raw_head).unwrap();
    assert!(owner.backup_inventory(&opened).is_err());
    assert_eq!(memory.usage().used, owner_fee);
    drop(owner);
    // Control retains its original ledger and key registry; the view is released.
    assert_eq!(memory.usage().used, owner_fee - view_metadata);
    drop(backup);
    assert_eq!(memory.usage().used, 0);
}
