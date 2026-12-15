//! A larger authenticated input must remain reclaimable on its original pool.
use super::*;

const LARGE_DEBT: usize = 22_000;

fn restored_limit_control(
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
    // Three physical creation generations keep every ordinal in its original
    // four-digit namespace. This is a trusted restored Control, not compaction.
    let empty = next_generation(&previous);
    owner.publish_from(Some(&previous), &empty).unwrap();
    let later = next_generation(&empty);
    owner.publish_from(Some(&empty), &later).unwrap();
    let mut next = next_generation(&later);
    next.format_version = crate::encrypted_manifest::RETIREMENT_FORMAT_VERSION;
    next.retired = RetirementCatalog::default()
        .append(
            resources.metadata_memory(),
            LARGE_DEBT,
            (0..LARGE_DEBT).map(|ordinal| {
                let generation = (ordinal / 10_000 + 1) as u64;
                let file_id = format!("{generation:020}-{:04}", ordinal % 10_000);
                RetirementRecord {
                    name: format!("BASE-{file_id}.cvseg.enc"),
                    physical: crate::encrypted_manifest::EncryptedFileBinding {
                        file_id,
                        object_id: (ordinal as u128 + 1).to_le_bytes(),
                        generation,
                        key_id: KEY_ID.into(),
                        logical_bytes: 128,
                        logical_digest: [5; 32],
                        physical_bytes: 512,
                        physical_digest: [6; 32],
                        header_digest: [7; 32],
                        terminal_digest: [8; 32],
                        data_frames: 1,
                    },
                    retired_generation: 4,
                    phase: RetirementPhase::Quarantined {
                        started_unix_millis: 1,
                    },
                }
            }),
        )
        .unwrap();
    let prepared = owner
        .prepare_control_admitted(Some(&later), &next, None, None, None)
        .unwrap();
    owner
        .publish_prepared_control(prepared, &|_| Ok(()))
        .unwrap();
}

#[test]
fn publicly_admitted_twenty_two_thousand_missing_records_reclaim_under_original_account() {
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
    restored_limit_control(root.path(), &config, &resources, &provider);
    eprintln!(
        "reclaim-admitted-limit fixture_published=true debt={LARGE_DEBT} original_account=true"
    );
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
    assert_eq!(
        storage.maintenance_snapshot().unwrap().retired_pending,
        LARGE_DEBT
    );
    assert_eq!(
        storage.read_state().unwrap().file_view.manifest.generation,
        4
    );
    let before = memory.usage().used;
    eprintln!(
        "reclaim-admitted-limit public_open=true debt={LARGE_DEBT} resident={before} limit={}",
        memory.usage().limit
    );
    let calls = provider.calls.load(Ordering::SeqCst);
    let result = storage.reclaim_storage();
    eprintln!(
        "reclaim-admitted-limit debt={LARGE_DEBT} limit={} resident_before={before} resident_after={} provider_calls={} result={result:?}",
        memory.usage().limit,
        memory.usage().used,
        provider.calls.load(Ordering::SeqCst) - calls
    );
    let report = result.unwrap();
    assert_eq!(
        (
            report.retired_pending,
            report.quarantined_files,
            report.purged_files,
            report.purged_bytes
        ),
        (0, 0, 0, 0)
    );
    assert_eq!(provider.calls.load(Ordering::SeqCst) - calls, 2);
    assert!(storage.is_write_healthy());
    assert_eq!(storage.head().unwrap(), CommitSeq(0));
    assert_eq!(
        storage.read_state().unwrap().file_view.manifest.generation,
        5
    );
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
    assert_eq!(readonly.maintenance_snapshot().unwrap().retired_pending, 0);
    assert_eq!(
        readonly.read_state().unwrap().file_view.manifest.generation,
        5
    );
    assert_eq!(readonly.head().unwrap(), CommitSeq(0));
    drop(readonly);
    assert_eq!(memory.usage().used, baseline);
}
