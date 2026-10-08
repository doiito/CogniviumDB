use super::*;
use cognivium_index_api::{ArtifactManifestSeed, ArtifactStore, FormatVersion, IndexWatermark};
use cognivium_types::{Generation, IndexId, ProviderId};

#[test]
fn actual_engine_backup_inventory_keeps_generation_pin_after_local_export_returns() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let parent = SharedMemoryBudget::new(8 * 1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let store = LocalArtifactStore::open_with_resources(
        root.path(),
        governor.clone(),
        cognivium_index_artifact_local::ArtifactLoadMemory::new(parent.clone()),
    )
    .unwrap();
    let key = ArtifactKey {
        index_id: IndexId::parse("pin-fixture").unwrap(),
        generation: Generation(1),
    };
    let seed = ArtifactManifestSeed {
        format: FormatVersion { major: 1, minor: 0 },
        key: key.clone(),
        provider: ProviderId::parse("test.persistent").unwrap(),
        descriptor_digest: Digest::blake3(b"descriptor"),
        config_digest: Digest::blake3(b"config"),
        watermark: IndexWatermark {
            base_seq: CommitSeq(1),
            delta_seq: CommitSeq(1),
            schema_generation: Generation(1),
            policy_generation: Generation(1),
        },
    };
    let manifest = store
        .publish(
            seed,
            BTreeMap::from([("payload.bin".into(), b"pinned".to_vec())]),
        )
        .unwrap();
    let mut plan = BackupPlan::new(BackupLimits::default())
        .unwrap()
        .with_source_owner_memory(&parent)
        .unwrap();
    add_artifact_generation(
        &mut plan,
        &store,
        &key,
        &manifest.manifest_digest,
        &governor,
    )
    .unwrap();
    assert_eq!(plan.sources().len(), 2);
    let other = LocalArtifactStore::open(root.path()).unwrap();
    assert_eq!(
        other.quarantine(&key, "backup-active").unwrap_err().code,
        "ARTIFACT_GENERATION_BUSY"
    );
    assert!(parent.usage().used > 0);
    drop(plan);
    assert_eq!(parent.usage().used, 0);
    other.quarantine(&key, "backup-complete").unwrap();
    assert!(!other.contains(&key).unwrap());
}
