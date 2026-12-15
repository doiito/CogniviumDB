use std::sync::Arc;

use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_page_codec::{PageCodecKey, PageCodecRuntime};
use cognivium_retention_api::delta::RetentionDeltaLimits;
use cognivium_retention_runtime::{
    BoundRetentionConfiguration, RetentionBindRequest, RetentionFactoryRegistry,
    RetentionFactoryRegistryBuilder, RetentionOpenRequest,
};
use cognivium_types::{CommitSeq, Generation, ProviderId};

use super::*;

mod canonical;

fn registry(memory: &SharedMemoryBudget) -> RetentionFactoryRegistry {
    let codecs = PageCodecRuntime::with_builtins(memory.child(16 * 1024 * 1024)).unwrap();
    let factory =
        PagedRetentionFactory::new(PagedRetentionResources::new(memory.clone(), codecs).unwrap())
            .unwrap();
    let mut builder = RetentionFactoryRegistryBuilder::new(memory).unwrap();
    builder.register(Arc::new(factory)).unwrap();
    builder.freeze()
}

pub(super) fn delta() -> RetentionDeltaLimits {
    RetentionDeltaLimits {
        maximum_entries: 1024,
        maximum_batch_mutations: 32,
        maximum_overlay_bytes: 1024 * 1024,
    }
}

fn bind(
    registry: &RetentionFactoryRegistry,
    options: &[u8],
    generation: u64,
    head: u64,
) -> Result<BoundRetentionConfiguration> {
    registry.bind_configuration(RetentionBindRequest {
        provider: &ProviderId::parse(PAGED_RETENTION_PROVIDER_ID).unwrap(),
        generation: Generation(generation),
        base_seq: CommitSeq(head),
        options,
        delta: delta(),
        deadline: Deadline::unbounded(),
    })
}

#[test]
fn minimal_explicit_and_reordered_options_bind_one_identity_and_open_plan() {
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let registry = registry(&memory);
    let minimal = bind(&registry, br#"{"version":1}"#, 7, 13).unwrap();
    let explicit = bind(
        &registry,
        &serde_json::to_vec(&PagedRetentionOptions::default()).unwrap(),
        7,
        13,
    )
    .unwrap();
    let reordered = bind(
        &registry,
        b"{\n\"data\":{},\"version\":1,\"tree\":{}}",
        7,
        13,
    )
    .unwrap();
    assert_eq!(minimal.provider_config(), explicit.provider_config());
    assert_eq!(minimal.descriptor(), reordered.descriptor());
    let config = PagedRetentionProviderConfig::decode_canonical(minimal.provider_config()).unwrap();
    assert_eq!(config.verification.generation, config.generation);
    for (table, value) in config.generation.tables() {
        assert_eq!(value.data.table, table);
        assert_eq!(value.data.generation, 7);
        assert_eq!(value.data.base_seq, 13);
        assert_eq!(value.data.delta_seq, 13);
        value.validate(table).unwrap();
    }
    let prepared = registry
        .prepare_open(RetentionOpenRequest {
            descriptor: minimal.descriptor(),
            provider_config: minimal.provider_config(),
            base_seq: minimal.base_seq(),
            delta: delta(),
            deadline: Deadline::unbounded(),
        })
        .unwrap();
    assert_eq!(prepared.plan().base_seq, CommitSeq(13));
    assert_eq!(prepared.plan().descriptor, *minimal.descriptor());
    let codecs = PageCodecRuntime::with_builtins(memory.child(16 * 1024 * 1024)).unwrap();
    let physical =
        plan_paged_retention_open(minimal.descriptor(), minimal.provider_config(), &codecs)
            .unwrap();
    let coordinator = RetentionDeltaConfig::from(delta()).coordinator_bytes() as u64;
    assert_eq!(
        prepared.plan().memory.retained_base_bytes,
        physical.memory.retained_bytes + coordinator
    );
    assert_eq!(
        prepared.plan().memory.open_peak_bytes,
        physical.memory.open_peak_bytes + coordinator
    );
    drop(codecs);
    for (generation, head) in [(8, 13), (7, 14)] {
        let changed = bind(&registry, br#"{"version":1}"#, generation, head).unwrap();
        assert_ne!(
            changed.descriptor().config_digest,
            minimal.descriptor().config_digest
        );
    }
    drop((prepared, minimal, explicit, reordered, registry));
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn invalid_unknown_duplicate_and_identity_injection_options_are_rejected_without_leaks() {
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let registry = registry(&memory);
    let baseline = memory.usage().used;
    for bytes in [
        "{}",
        "null",
        "[]",
        "{\"version\":2}",
        "{\"version\":1,\"version\":1}",
        "{\"version\":1,\"generation\":7}",
        "{\"version\":1,\"data\":{\"base_seq\":13}}",
        "{\"version\":1,\"tree\":{\"generation\":7}}",
        "{\"version\":1,\"locator\":{\"table\":\"Schedule\"}}",
        "{\"version\":1,\"verification\":{\"generation\":{}}}",
        "{\"version\":1,\"data\":{\"maximum_records\":0}}",
        "{\"version\":1,\"data\":{\"maximum_records\":1,\"maximum_records\":1}}",
        "{\"version\":1,\"tree\":{\"maximum_levels\":0}}",
        "{\"version\":1,\"data\":{\"codec\":{\"id\":999,\"version\":1}}}",
        "{\"version\":1,\"data\":{\"target_decoded_page_bytes\":18446744073709551615}}",
    ] {
        assert!(bind(&registry, bytes.as_bytes(), 7, 13).is_err(), "{bytes}");
        assert_eq!(memory.usage().used, baseline, "{bytes}");
    }
}

#[test]
fn every_registered_builtin_codec_binds_without_changing_the_canonical_wire() {
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let registry = registry(&memory);
    for codec in [
        PageCodecKey::raw(),
        PageCodecKey::lz4_fast(),
        PageCodecKey::zstd_level1(),
    ] {
        let options = PagedRetentionOptions {
            data: RetentionDataOptions {
                codec,
                ..RetentionDataOptions::default()
            },
            ..PagedRetentionOptions::default()
        };
        let expected = options
            .bind(Generation(11), CommitSeq(17))
            .unwrap()
            .encode_canonical()
            .unwrap();
        let result = bind(&registry, &serde_json::to_vec(&options).unwrap(), 11, 17).unwrap();
        assert_eq!(result.provider_config(), expected);
        assert_eq!(result.descriptor().config_digest, Digest::blake3(&expected));
    }
}

#[test]
fn static_default_layout_is_buildable_with_the_existing_generation_planner() {
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let registry = registry(&memory);
    let bound = bind(&registry, br#"{"version":1}"#, 7, 13).unwrap();
    let config = PagedRetentionProviderConfig::decode_canonical(bound.provider_config()).unwrap();
    let codecs = PageCodecRuntime::with_builtins(memory.child(16 * 1024 * 1024)).unwrap();
    let plan = crate::build::plan_retention_generation(config.generation, &codecs).unwrap();
    assert_eq!(plan.final_file_count, 8);
    assert_eq!(plan.maximum_scratch_bytes, 4_301_783_296);
    plan.workspace_plan().validate().unwrap();
}

#[test]
fn static_unbuildable_locator_limits_are_rejected_during_binding() {
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let registry = registry(&memory);
    let baseline = memory.usage().used;
    assert!(
        bind(
            &registry,
            br#"{"version":1,"locator":{"maximum_file_bytes":256}}"#,
            7,
            13
        )
        .is_err()
    );
    assert_eq!(memory.usage().used, baseline);
}
