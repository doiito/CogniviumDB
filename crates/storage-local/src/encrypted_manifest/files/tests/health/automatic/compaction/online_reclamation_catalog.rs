//! A restored, authenticated deleted-but-unconfirmed catalog must make progress.
use super::*;
mod admitted_limit;
use crate::encrypted_manifest::retired::{RetirementCatalog, RetirementPhase, RetirementRecord};
mod larger;
mod three_phase;

const DEBT: usize = 8192;

/// Trusted restore fixture, not ordinary compaction admission: its original
/// objects have already been deleted. The actual Control is sealed and durably
/// published, then the public opener authenticates it using the same 64 MiB
/// account. No deleted name grants authority over another namespace object.
fn restored_control(
    path: &Path,
    config: &LocalStorageConfig,
    resources: &StorageResources,
    provider: &PausedProvider,
) {
    write_root(path);
    let (cache, codecs) = reader_context(config);
    let (mut owner, previous) = EncryptedManifestFiles::initialize(
        path,
        config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        resources.device_io(),
        resources.metadata_memory(),
        provider,
        trusted_root(),
    )
    .unwrap();
    let mut next = next_generation(&previous);
    next.format_version = crate::encrypted_manifest::RETIREMENT_FORMAT_VERSION;
    next.retired = RetirementCatalog::default()
        .append(
            resources.metadata_memory(),
            DEBT,
            (0..DEBT).map(|ordinal| {
                let file_id = format!("{:020}-{ordinal:04}", 1);
                RetirementRecord {
                    name: format!("BASE-{file_id}.cvseg.enc"),
                    physical: crate::encrypted_manifest::EncryptedFileBinding {
                        file_id,
                        object_id: (ordinal as u128 + 1).to_le_bytes(),
                        generation: 1,
                        key_id: KEY_ID.into(),
                        logical_bytes: 128,
                        logical_digest: [5; 32],
                        physical_bytes: 512,
                        physical_digest: [6; 32],
                        header_digest: [7; 32],
                        terminal_digest: [8; 32],
                        data_frames: 1,
                    },
                    retired_generation: 2,
                    phase: RetirementPhase::Quarantined {
                        started_unix_millis: 1,
                    },
                }
            }),
        )
        .unwrap();
    let prepared = owner
        .prepare_control_admitted(Some(&previous), &next, None, None, None)
        .unwrap();
    owner
        .publish_prepared_control(prepared, &|_| Ok(()))
        .unwrap();
}

#[test]
fn authenticated_large_missing_catalog_acknowledges_under_original_metadata_budget() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig::default();
    assert_eq!(config.metadata_scan_memory_hard_bytes, 64 * 1024 * 1024);
    assert_eq!(config.max_manifest_bytes, 16 * 1024 * 1024);
    assert_eq!(config.max_directory_entries, 100_000);
    let resources = StorageResources::isolated(&config).unwrap();
    let memory = resources.metadata_memory().clone();
    let baseline = memory.usage().used;
    let provider = Arc::new(PausedProvider::new());
    restored_control(root.path(), &config, &resources, &provider);
    assert_eq!(memory.usage().used, baseline);
    let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        resources.clone(),
        provider.clone(),
        trusted_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    assert_eq!(storage.head().unwrap(), CommitSeq(0));
    assert_eq!(
        storage
            .lock_encrypted_runtime()
            .unwrap()
            .manifest
            .retired
            .len(),
        DEBT
    );
    let before = memory.usage().used;
    let calls = provider.calls.load(Ordering::SeqCst);
    let report = storage.reclaim_storage();
    eprintln!(
        "reclaim-large-catalog debt={DEBT} limit={} resident_before={before} resident_after={} provider_calls={} result={report:?}",
        memory.usage().limit,
        memory.usage().used,
        provider.calls.load(Ordering::SeqCst) - calls,
    );
    let report = report.unwrap();
    assert_eq!(
        (
            report.quarantined_files,
            report.purged_files,
            report.purged_bytes,
            report.retired_pending
        ),
        (0, 0, 0, 0)
    );
    assert!(storage.is_write_healthy());
    assert!(
        storage
            .lock_encrypted_runtime()
            .unwrap()
            .manifest
            .retired
            .is_empty()
    );
    assert_eq!(super::guards::names(root.path()).len(), 3);
    drop(storage);
    assert_eq!(memory.usage().used, baseline);
    let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
        root.path(),
        config,
        resources,
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(readonly.head().unwrap(), CommitSeq(0));
    assert_eq!(readonly.maintenance_snapshot().unwrap().retired_pending, 0);
    drop(readonly);
    assert_eq!(memory.usage().used, baseline);
}

#[test]
fn actual_phase_catalog_refusal_after_scan_has_no_output_and_retries_original_owner() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        ..Default::default()
    };
    let resources = StorageResources::isolated(&config).unwrap();
    let memory = resources.metadata_memory().clone();
    let provider = Arc::new(PausedProvider::new());
    let storage = super::origins::open_shared(root.path(), &config, resources, provider.clone());
    storage.compact_delta().unwrap();
    let before = memory.usage().used;
    let prepayment = {
        let view = storage.read_state().unwrap().file_view.clone();
        let runtime = storage.lock_encrypted_runtime().unwrap();
        runtime.test_reclamation_prepayment_bytes(&view).unwrap()
    };
    assert_eq!(memory.usage().used, before);
    let pressure = memory
        .reserve(memory.usage().limit - before - prepayment)
        .unwrap();
    let snapshot = || {
        super::guards::names(root.path())
            .into_iter()
            .map(|name| {
                let bytes = fs::read(root.path().join("base").join(&name)).unwrap();
                (name, bytes)
            })
            .collect::<Vec<_>>()
    };
    let namespace = snapshot();
    let io = format!("{:?}", storage.device_io.snapshot().unwrap());
    let calls = provider.calls.load(Ordering::SeqCst);
    let charged = memory.usage().used;
    let error = storage.reclaim_storage().unwrap_err();
    assert_eq!(error.code, "STORAGE_MANIFEST_MEMORY");
    assert!(error.retryable && storage.is_write_healthy());
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert_ne!(format!("{:?}", storage.device_io.snapshot().unwrap()), io);
    assert_eq!(snapshot(), namespace);
    assert_eq!(memory.usage().used, charged);
    assert_eq!(storage.maintenance_snapshot().unwrap().retired_pending, 4);
    drop(pressure);
    assert_eq!(memory.usage().used, before);
    let report = storage.reclaim_storage().unwrap();
    assert_eq!(
        (
            report.quarantined_files,
            report.purged_files,
            report.retired_pending
        ),
        (4, 4, 0)
    );
    assert_eq!(storage.head().unwrap(), CommitSeq(4));
    assert!(storage.is_write_healthy());
    eprintln!(
        "reclaim-phase-admission scanned=true refused_before_provider_and_output=true exact_namespace_preserved=true original_owner_retry=true debt=0"
    );
}
