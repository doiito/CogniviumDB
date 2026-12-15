//! Trusted authenticated restore fixture; every inactive object is real crypto
//! and ColumnarV2 output. This is not a normal compaction-admission test.
use super::*;

pub(super) fn seed(
    path: &Path,
    config: &LocalStorageConfig,
    resources: &StorageResources,
    provider: &PausedProvider,
    count: usize,
) -> Vec<RetirementRecord> {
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
    let records = write_records(&mut owner, config, 2, 3, count);
    let empty = next_generation(&previous);
    owner.publish_from(Some(&previous), &empty).unwrap();
    let mut next = next_generation(&empty);
    next.format_version = crate::encrypted_manifest::RETIREMENT_FORMAT_VERSION;
    next.retired = RetirementCatalog::default()
        .append(resources.metadata_memory(), count, records.iter().cloned())
        .unwrap();
    let prepared = owner
        .prepare_control_admitted(Some(&empty), &next, None, None, None)
        .unwrap();
    owner
        .publish_prepared_control(prepared, &|_| Ok(()))
        .unwrap();
    records
}

pub(super) fn append(
    path: &Path,
    config: &LocalStorageConfig,
    resources: &StorageResources,
    provider: &PausedProvider,
    count: usize,
) -> Vec<RetirementRecord> {
    let (cache, codecs) = reader_context(config);
    let (mut owner, previous) = EncryptedManifestFiles::reopen(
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
    let created = previous.generation + 1;
    let records = write_records(&mut owner, config, created, created + 1, count);
    let empty = next_generation(&previous);
    owner.publish_from(Some(&previous), &empty).unwrap();
    let mut next = next_generation(&empty);
    next.retired = empty
        .retired
        .append(resources.metadata_memory(), count, records.iter().cloned())
        .unwrap();
    let prepared = owner
        .prepare_control_admitted(Some(&empty), &next, None, None, None)
        .unwrap();
    owner
        .publish_prepared_control(prepared, &|_| Ok(()))
        .unwrap();
    records
}

fn write_records(
    owner: &mut EncryptedManifestFiles<'_>,
    config: &LocalStorageConfig,
    created: u64,
    retired: u64,
    count: usize,
) -> Vec<RetirementRecord> {
    let mut records = Vec::new();
    for ordinal in 0..count {
        let staged = owner
            .stage_file(created, ordinal, crate::manifest::FileRole::Base)
            .unwrap();
        let name = staged.name().to_owned();
        let mut encoder = SortedSegmentEncoder::with_sink(staged, config.columnar.clone()).unwrap();
        encoder
            .push(PhysicalRow {
                resource_id: ResourceId::parse(format!("retired-{ordinal:04}")).unwrap(),
                commit_seq: CommitSeq(1),
                type_url: "quarantine.batch".into(),
                schema_version: 1,
                operation: RowOperation::Put,
                payload: vec![(ordinal % 251) as u8; (ordinal % 4 + 1) * 512],
            })
            .unwrap();
        let (staged, stats) = encoder.finish_into().unwrap();
        assert_eq!(stats.rows, 1);
        let (_, physical) = staged.finish().unwrap();
        records.push(RetirementRecord {
            name,
            physical,
            retired_generation: retired,
            phase: RetirementPhase::Published,
        });
    }
    records
}

pub(super) fn open(
    path: &Path,
    config: &LocalStorageConfig,
    resources: &StorageResources,
    provider: &Arc<PausedProvider>,
) -> LocalStorage {
    let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
        path,
        config.clone(),
        resources.clone(),
        provider.clone(),
        trusted_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    storage
}
