use super::*;
use std::time::Duration;

#[test]
fn resource_manifest_bound_covers_multi_entry_worst_fields_and_hard_cap() {
    use cognivium_index_api::{ArtifactManifestSeed, FormatVersion, IndexWatermark};
    use cognivium_types::{CommitSeq, Generation, IndexId, ProviderId};
    let seed = ArtifactManifestSeed {
        format: FormatVersion { major: 1, minor: 0 },
        key: ArtifactKey {
            index_id: IndexId::parse("resource-bound").unwrap(),
            generation: Generation(u64::MAX),
        },
        provider: ProviderId::parse("test.resource-bound").unwrap(),
        descriptor_digest: Digest::blake3(b"descriptor"),
        config_digest: Digest::blake3(b"config"),
        watermark: IndexWatermark {
            base_seq: CommitSeq(u64::MAX),
            delta_seq: CommitSeq(u64::MAX),
            schema_generation: Generation(u64::MAX),
            policy_generation: Generation(u64::MAX),
        },
    };
    let digest = || Digest {
        algorithm: "blake3".into(),
        value: "f".repeat(64),
    };
    for count in [0, 1, 2, 8, 128] {
        let mut logical = BTreeMap::new();
        let mut physical = BTreeMap::new();
        for i in 0..count {
            let name = format!(
                "{i:04}{}",
                "\u{001f}".repeat(crate::MAX_ARTIFACT_FILENAME_BYTES - 4)
            );
            logical.insert(
                name.clone(),
                ArtifactFile {
                    bytes: u64::MAX,
                    digest: digest(),
                },
            );
            physical.insert(
                name,
                EncryptedArtifactFileBinding {
                    object_id: [255; 16],
                    generation: u64::MAX,
                    key_id: "\0".repeat(MAX_KEY_ID_BYTES),
                    logical_bytes: u64::MAX,
                    logical_digest: [255; 32],
                    physical_bytes: u64::MAX,
                    physical_digest: [255; 32],
                    header_digest: [255; 32],
                    terminal_digest: [255; 32],
                    data_frames: u32::MAX,
                },
            );
        }
        let manifest = EncryptedArtifactManifest {
            body: EncryptedArtifactManifestBody {
                format_version: u16::MAX,
                database_id: [255; 16],
                security_domain: [255; 16],
                logical: ArtifactManifestBody {
                    seed: seed.clone(),
                    files: logical,
                    total_bytes: u64::MAX,
                },
                physical,
                total_physical_bytes: u64::MAX,
            },
            manifest_digest: digest(),
        };
        let actual = serde_json::to_vec(&manifest).unwrap().len();
        assert_eq!(actual, quote::json_bytes(&manifest).unwrap());
        assert!(actual <= quote::manifest_bytes(&seed, count).unwrap());
    }
    assert_eq!(
        quote::manifest_bytes(&seed, MAX_ARTIFACT_FILES as u32).unwrap(),
        MAX_MANIFEST_BYTES
    );
}

#[test]
fn resource_read_concurrency_pinned_allocation_and_unwind_fence_release_actual_fees() {
    let load = SharedMemoryBudget::new(1024 * 1024);
    let limits = EncryptedWorkspaceResourceLimits {
        maximum_live_readers: 2,
        maximum_rewrite_lag_bytes: 0,
        maximum_pinned_scratch_bytes: 0,
    };
    let quote = EncryptedWorkspaceResourceQuote {
        workspace_bytes: 100,
        final_bytes: 0,
        load_memory: 1024,
        crypto_memory: 0,
        sync_memory: 0,
        manifest_bytes: 0,
        payload_bytes: 100,
        control_bytes: 1024,
    };
    let control = resources::WorkspaceResources::new(
        limits,
        quote,
        Deadline::after(Duration::from_secs(5)),
        ArtifactLoadMemory::new(load.clone()),
        load.reserve(1024).unwrap(),
    );
    let allocation = control.allocate(100).unwrap();
    let first = control.acquire_reader(Some(allocation.clone())).unwrap();
    let second = control.acquire_reader(None).unwrap();
    assert!(control.acquire_reader(None).is_err());
    drop(allocation);
    assert!(control.allocate(1).is_err());
    let one = first.read().unwrap();
    let two = second.read().unwrap();
    assert_eq!(
        first.read().err().unwrap().kind(),
        std::io::ErrorKind::WouldBlock
    );
    drop(one);
    drop(first.read().unwrap());
    drop(two);
    drop(first);
    drop(control.allocate(100).unwrap());
    drop(second);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _emission = control.emission();
        panic!("original producer unwind");
    }));
    assert!(outcome.is_err());
    assert!(control.check().is_err());
    assert!(control.allocate(1).is_err());
    drop(control);
    assert_eq!(load.usage().used, 0);
}
