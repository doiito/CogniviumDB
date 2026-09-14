use std::collections::BTreeSet;

use cognivium_common::{Digest, SharedMemoryBudget};
use cognivium_page_codec::PageCodecKey;
use cognivium_page_codec::PageCodecRuntime;
use cognivium_retention_api::{
    RetentionCapability, RetentionCapabilitySet, RetentionDescriptor, RetentionFormatVersion,
};
use cognivium_types::{Generation, ProviderId};

use crate::build::{
    LocatorScratchConfig, RetentionGenerationBuildConfig, RetentionTableBuildConfig,
};
use crate::format::{
    DataConfig, DataReadLimits, NodeLimits, PageLimits, RetentionTable, TreeConfig, TreeReadLimits,
};
use crate::generation::{RetentionGenerationScrubConfig, RetentionRelationshipScrubConfig};
use crate::query::RetentionRangeLimits;

use super::{
    MAX_PAGED_RETENTION_CONFIG_WIRE_BYTES, PagedRetentionProviderConfig, PagedRetentionQueryLimits,
    plan_paged_retention_open,
};

fn table_config(table: RetentionTable) -> RetentionTableBuildConfig {
    let data = DataConfig {
        table,
        generation: 101,
        base_seq: 103,
        delta_seq: 103,
        target_decoded_page_bytes: 64 * 1024,
        codec: PageCodecKey::lz4_fast(),
        page_limits: PageLimits {
            maximum_records: 8_192,
            maximum_decoded_bytes: 128 * 1024,
            maximum_encoded_bytes: 256 * 1024,
            maximum_expansion_ratio: 256,
        },
        maximum_pages: 1_000_000,
        maximum_records: 100_000_000,
        maximum_file_bytes: 64 * 1024 * 1024 * 1024,
    };
    RetentionTableBuildConfig {
        data,
        tree: TreeConfig {
            table,
            generation: data.generation,
            base_seq: data.base_seq,
            delta_seq: data.delta_seq,
            node_limits: NodeLimits {
                maximum_entries: 4_096,
                maximum_node_bytes: 64 * 1024,
            },
            maximum_levels: 16,
            maximum_nodes: 1_000_000,
            maximum_file_bytes: 16 * 1024 * 1024 * 1024,
        },
        scratch: LocatorScratchConfig {
            table,
            generation: data.generation,
            base_seq: data.base_seq,
            delta_seq: data.delta_seq,
            target_block_bytes: 256 * 1024,
            maximum_block_bytes: 1024 * 1024,
            maximum_locators_per_block: 8_192,
            maximum_file_bytes: 16 * 1024 * 1024 * 1024,
        },
    }
}

fn config() -> PagedRetentionProviderConfig {
    let generation = RetentionGenerationBuildConfig {
        schedule: table_config(RetentionTable::Schedule),
        chunk: table_config(RetentionTable::Chunk),
        evidence: table_config(RetentionTable::Evidence),
        claim: table_config(RetentionTable::Claim),
    };
    let tree_reads = TreeReadLimits {
        maximum_read_calls: 100_000,
        maximum_read_bytes: 512 * 1024 * 1024,
    };
    let data_reads = DataReadLimits {
        maximum_read_calls: 100_000,
        maximum_read_bytes: 1024 * 1024 * 1024,
    };
    let range = RetentionRangeLimits {
        maximum_pages: 4_096,
        maximum_records: 1_000_000,
        maximum_coalesced_pages: 128,
        maximum_coalesced_bytes: 8 * 1024 * 1024,
    };
    PagedRetentionProviderConfig {
        generation,
        queries: PagedRetentionQueryLimits {
            maximum_due_results: 100_000,
            maximum_dependencies: 1_000_000,
            tree_reads,
            data_reads,
            range,
        },
        verification: RetentionGenerationScrubConfig {
            generation,
            tree_reads,
            data_reads,
            artifact_hash_buffer_bytes: 1024 * 1024,
            relationships: RetentionRelationshipScrubConfig {
                tree_reads,
                data_reads,
                range,
            },
        },
    }
}

fn descriptor_for(config: &[u8]) -> RetentionDescriptor {
    RetentionDescriptor {
        provider: ProviderId::parse("retention.paged").unwrap(),
        format: RetentionFormatVersion { major: 1, minor: 0 },
        generation: Generation(101),
        capabilities: RetentionCapabilitySet {
            capabilities: BTreeSet::from([
                RetentionCapability::DueSchedule,
                RetentionCapability::ArtifactChunkReverseLookup,
                RetentionCapability::ArtifactEvidenceReverseLookup,
                RetentionCapability::EvidenceClaimReverseLookup,
                RetentionCapability::PersistentGeneration,
                RetentionCapability::FullArtifactScrub,
            ]),
        },
        config_digest: Digest::blake3(config),
    }
}

#[test]
fn durable_configuration_has_one_stable_cross_architecture_identity() {
    let expected = config();
    let encoded = expected.encode_canonical().unwrap();
    assert_eq!(
        blake3::hash(&encoded).to_hex().as_str(),
        "ed62220e38a2e15ca9b677818b622a7759c6e7367a20f230a5c796ae14715e48"
    );
    assert_eq!(
        PagedRetentionProviderConfig::decode_canonical(&encoded).unwrap(),
        expected
    );
}

#[test]
fn non_canonical_or_extended_wire_is_rejected() {
    let encoded = config().encode_canonical().unwrap();
    let mut with_whitespace = encoded.clone();
    with_whitespace.push(b'\n');
    assert_eq!(
        PagedRetentionProviderConfig::decode_canonical(&with_whitespace)
            .unwrap_err()
            .code,
        "PAGED_RETENTION_CONFIG_WIRE"
    );

    let mut value: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
    value
        .as_object_mut()
        .unwrap()
        .insert("future".into(), serde_json::Value::Bool(true));
    let unknown = serde_json::to_vec(&value).unwrap();
    assert_eq!(
        PagedRetentionProviderConfig::decode_canonical(&unknown)
            .unwrap_err()
            .code,
        "PAGED_RETENTION_CONFIG_WIRE"
    );

    let reordered = serde_json::to_vec_pretty(&value["config"]).unwrap();
    assert_eq!(
        PagedRetentionProviderConfig::decode_canonical(&reordered)
            .unwrap_err()
            .code,
        "PAGED_RETENTION_CONFIG_WIRE"
    );
}

#[test]
fn invalid_version_limits_and_oversized_input_fail_closed() {
    let encoded = config().encode_canonical().unwrap();
    let unsupported =
        String::from_utf8(encoded.clone())
            .unwrap()
            .replacen("\"version\":1", "\"version\":2", 1);
    assert_eq!(
        PagedRetentionProviderConfig::decode_canonical(unsupported.as_bytes())
            .unwrap_err()
            .code,
        "PAGED_RETENTION_CONFIG_WIRE"
    );

    let mut invalid = config();
    invalid.queries.maximum_due_results = 0;
    assert_eq!(
        invalid.encode_canonical().unwrap_err().code,
        "PAGED_RETENTION_PROVIDER_LIMIT"
    );

    let oversized = vec![b'x'; MAX_PAGED_RETENTION_CONFIG_WIRE_BYTES + 1];
    assert_eq!(
        PagedRetentionProviderConfig::decode_canonical(&oversized)
            .unwrap_err()
            .code,
        "PAGED_RETENTION_CONFIG_WIRE"
    );
}

#[test]
fn open_admission_binds_descriptor_and_rejects_codec_before_artifact_io() {
    let encoded = config().encode_canonical().unwrap();
    let descriptor = descriptor_for(&encoded);
    let codecs =
        PageCodecRuntime::with_builtins(SharedMemoryBudget::new(64 * 1024 * 1024)).unwrap();
    let plan = plan_paged_retention_open(&descriptor, &encoded, &codecs).unwrap();
    assert_eq!(plan.config, config());
    assert!(plan.memory.open_peak_bytes > 0);

    let mut wrong_descriptor = descriptor.clone();
    wrong_descriptor.config_digest = Digest::blake3(b"other");
    assert_eq!(
        plan_paged_retention_open(&wrong_descriptor, &encoded, &codecs)
            .unwrap_err()
            .code,
        "PAGED_RETENTION_PROVIDER_CONTRACT"
    );

    let mut unavailable = config();
    for table in [
        &mut unavailable.generation.schedule,
        &mut unavailable.generation.chunk,
        &mut unavailable.generation.evidence,
        &mut unavailable.generation.claim,
    ] {
        table.data.codec = PageCodecKey::new(1_024, 1);
    }
    unavailable.verification.generation = unavailable.generation;
    let unavailable_wire = unavailable.encode_canonical().unwrap();
    let error = plan_paged_retention_open(
        &descriptor_for(&unavailable_wire),
        &unavailable_wire,
        &codecs,
    )
    .unwrap_err();
    assert_eq!(error.code, "PAGED_RETENTION_PROVIDER_LIMIT");
}
