use std::{fs, path::Path, sync::Arc};

use cognivium_common::{Digest, SharedMemoryBudget};
use cognivium_integrity_tree::{
    AlgorithmKey, IntegrityTreeRegistry, MINIMUM_LEAF_BYTES, TreeConfiguration,
    TreeExternalBuildPlan, TreeLimits, TreePageCacheConfig, TreeReadPlan,
};
use cognivium_replication_api::{LineageId, ReplicationReceiverState, ReplicationSeed, SourceId};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

use crate::{
    FaultAction, FaultController, FaultPoint, GenerationBuildFile, GenerationFileIntegrityRef,
    GenerationIntegrityPolicy, GenerationIntegrityRuntime, LocalReceiverControl,
    RECEIVER_CONTROL_PATH,
};

use super::*;

const LARGE_PATH: &str = "database/LARGE.bin";
const SMALL_PATH: &str = "database/SMALL.bin";

#[test]
fn builder_selects_mixed_members_and_holds_capacity_through_publication() {
    let temporary = persistent_test_directory();
    let governor = governor();
    let runtime = builtin_runtime(4 * 1024 * 1024);
    let mut store = LocalGenerationStore::initialize_with_integrity(
        temporary.path(),
        governor.clone(),
        test_config(),
        runtime.clone(),
    )
    .unwrap();
    let (mut staging, state, files) = stage_sources(&store, &governor, test_config(), None);
    let policy = merkle_policy(MINIMUM_LEAF_BYTES as u64);
    let policy_digest = policy.canonical_digest();

    let (manifest, receipt) = store
        .prepare_v2_manifest(&mut staging, None, state, files, policy)
        .unwrap();

    assert_eq!(manifest.format_version, crate::GENERATION_FORMAT_V2);
    assert_eq!(receipt.policy_digest(), &policy_digest);
    assert_eq!(receipt.generation_digest(), &manifest.generation_digest);
    assert_eq!(receipt.payload_file_count(), 3);
    assert_eq!(receipt.integrity_file_count(), 1);
    assert!(receipt.integrity_total_bytes() > 0);
    assert!(receipt.maximum_resident_bytes() > 0);
    assert!(receipt.maximum_scratch_bytes() > 0);
    assert!(
        receipt.reserved_capacity_bytes()
            > receipt.integrity_total_bytes() + receipt.maximum_scratch_bytes()
    );
    let entries = fs::read_dir(staging.path().join("integrity"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect::<Vec<_>>();
    assert_eq!(entries.len(), 1);
    assert!(entries.iter().all(|name| !name.starts_with('.')));
    assert_eq!(
        governor.snapshot().unwrap().capacity.reserved_bytes,
        receipt.reserved_capacity_bytes()
    );
    assert!(matches!(
        manifest
            .files
            .iter()
            .find(|file| file.relative_path == LARGE_PATH)
            .unwrap()
            .integrity(),
        GenerationFileIntegrityRef::MerkleV1 { .. }
    ));
    assert!(matches!(
        manifest
            .files
            .iter()
            .find(|file| file.relative_path == SMALL_PATH)
            .unwrap()
            .integrity(),
        GenerationFileIntegrityRef::FlatV1 { .. }
    ));

    store.publish(staging, &manifest).unwrap();
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    assert_eq!(runtime.memory_usage().used, 0);
}

#[test]
fn builder_binds_validation_context_in_v4_manifest_and_receipt() {
    let temporary = persistent_test_directory();
    let governor = governor();
    let runtime = builtin_runtime(4 * 1024 * 1024);
    let mut store = LocalGenerationStore::initialize_with_integrity(
        temporary.path(),
        governor.clone(),
        test_config(),
        runtime.clone(),
    )
    .unwrap();
    let (mut staging, state, files) = stage_sources(&store, &governor, test_config(), None);
    let context = Digest::blake3(b"hook-trust-generation-validation-context");
    let (manifest, receipt) = store
        .prepare_v4_manifest(
            &mut staging,
            None,
            state,
            files,
            context.clone(),
            merkle_policy(MINIMUM_LEAF_BYTES as u64),
        )
        .unwrap();

    assert_eq!(manifest.format_version, crate::GENERATION_FORMAT_V4);
    assert_eq!(manifest.validation_context_digest.as_ref(), Some(&context));
    assert_eq!(receipt.generation_digest(), &manifest.generation_digest);
    assert_eq!(receipt.integrity_file_count(), 1);
    let installed = store.publish(staging, &manifest).unwrap();
    assert_eq!(installed.manifest, manifest);
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    assert_eq!(runtime.memory_usage().used, 0);
}

#[test]
fn builder_memory_one_byte_short_rejects_before_filesystem_io() {
    let payload_bytes = large_payload().len() as u64;
    let registry = IntegrityTreeRegistry::with_builtins();
    let configuration = TreeConfiguration::new(
        AlgorithmKey::blake3_binary_v1(),
        MINIMUM_LEAF_BYTES,
        Vec::new(),
    )
    .unwrap();
    let build_plan = TreeExternalBuildPlan::new(
        payload_bytes,
        configuration.clone(),
        &registry,
        TreeLimits::default(),
    )
    .unwrap();
    let read_plan = TreeReadPlan::paged(
        payload_bytes,
        configuration,
        &registry,
        TreeLimits::default(),
        TreePageCacheConfig::default(),
    )
    .unwrap();
    let required = build_plan.resident_bytes().max(read_plan.resident_bytes());
    let temporary = persistent_test_directory();
    let governor = governor();
    let runtime = GenerationIntegrityRuntime::with_builtins(
        SharedMemoryBudget::new(required - 1),
        TreeLimits::default(),
    )
    .unwrap();
    let store = LocalGenerationStore::initialize_with_integrity(
        temporary.path(),
        governor.clone(),
        test_config(),
        runtime.clone(),
    )
    .unwrap();
    let (mut staging, state, files) = stage_sources(&store, &governor, test_config(), None);
    let before = governor.snapshot().unwrap();

    let error = store
        .prepare_v2_manifest(
            &mut staging,
            None,
            state,
            files,
            merkle_policy(MINIMUM_LEAF_BYTES as u64),
        )
        .unwrap_err();

    assert_eq!(error.code, "MEMORY_BUDGET_EXCEEDED");
    assert_eq!(governor.snapshot().unwrap(), before);
    assert!(!staging.path().join("integrity").exists());
    assert!(staging.integrity.is_none());
    assert_eq!(runtime.memory_usage().used, 0);
}

#[test]
fn builder_capacity_rejection_precedes_directory_and_payload_io() {
    let temporary = persistent_test_directory();
    let governor = governor();
    let runtime = builtin_runtime(4 * 1024 * 1024);
    let mut store = LocalGenerationStore::initialize_with_integrity(
        temporary.path(),
        governor.clone(),
        test_config(),
        runtime.clone(),
    )
    .unwrap();
    let (mut staging, state, files) = stage_sources(&store, &governor, test_config(), None);
    store.config.capacity_emergency_reserve_bytes = u64::MAX;
    let before = governor.snapshot().unwrap();

    let error = store
        .prepare_v2_manifest(
            &mut staging,
            None,
            state,
            files,
            merkle_policy(MINIMUM_LEAF_BYTES as u64),
        )
        .unwrap_err();

    assert_eq!(error.code, "DEVICE_CAPACITY");
    assert!(!staging.path().join("integrity").exists());
    assert!(staging.integrity.is_none());
    assert_eq!(runtime.memory_usage().used, 0);
    let after = governor.snapshot().unwrap();
    assert_eq!(after.capacity.reserved_bytes, 0);
    for (class, counters) in &before.classes {
        let current = after.classes.get(class).unwrap();
        assert_eq!(current.data_admitted_total, counters.data_admitted_total);
        assert_eq!(
            current.completed_bytes_total,
            counters.completed_bytes_total
        );
    }
}

#[test]
fn builder_digest_mismatch_cleans_private_state_and_allows_retry() {
    let temporary = persistent_test_directory();
    let governor = governor();
    let runtime = builtin_runtime(4 * 1024 * 1024);
    let store = LocalGenerationStore::initialize_with_integrity(
        temporary.path(),
        governor.clone(),
        test_config(),
        runtime.clone(),
    )
    .unwrap();
    let (mut staging, state, mut files) = stage_sources(&store, &governor, test_config(), None);
    let good_files = files.clone();
    files
        .iter_mut()
        .find(|file| file.relative_path() == LARGE_PATH)
        .unwrap()
        .expected_digest = Some(Digest::blake3(b"not-the-payload"));

    let error = store
        .prepare_v2_manifest(
            &mut staging,
            None,
            state.clone(),
            files,
            merkle_policy(MINIMUM_LEAF_BYTES as u64),
        )
        .unwrap_err();

    assert_eq!(error.code, "REPLICATION_PACKAGE_CORRUPT");
    assert!(!staging.path().join("integrity").exists());
    assert!(staging.integrity.is_none());
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    assert_eq!(runtime.memory_usage().used, 0);

    let (manifest, _) = store
        .prepare_v2_manifest(
            &mut staging,
            None,
            state,
            good_files,
            merkle_policy(MINIMUM_LEAF_BYTES as u64),
        )
        .unwrap();
    assert_eq!(manifest.integrity_file_count, 1);
}

#[test]
fn builder_rejects_noncanonical_inventory_before_io() {
    let temporary = persistent_test_directory();
    let governor = governor();
    let runtime = builtin_runtime(4 * 1024 * 1024);
    let store = LocalGenerationStore::initialize_with_integrity(
        temporary.path(),
        governor.clone(),
        test_config(),
        runtime,
    )
    .unwrap();
    let (mut staging, state, mut files) = stage_sources(&store, &governor, test_config(), None);
    files.swap(0, 1);
    let before = governor.snapshot().unwrap();

    let error = store
        .prepare_v2_manifest(
            &mut staging,
            None,
            state,
            files,
            merkle_policy(MINIMUM_LEAF_BYTES as u64),
        )
        .unwrap_err();

    assert_eq!(error.code, "REPLICATION_PACKAGE_CORRUPT");
    assert_eq!(governor.snapshot().unwrap(), before);
    assert!(!staging.path().join("integrity").exists());
}

#[test]
fn every_build_boundary_error_and_unwind_cleans_and_retries() {
    for point in FaultPoint::GENERATION_V2_BUILD {
        let maximum_occurrence = if point == FaultPoint::GenerationIntegrityScratchLevelWritten {
            3
        } else {
            1
        };
        for occurrence in 1..=maximum_occurrence {
            for action in [FaultAction::Error, FaultAction::Panic] {
                let temporary = persistent_test_directory();
                let governor = governor();
                let runtime = builtin_runtime(4 * 1024 * 1024);
                let controller = FaultController::default();
                let store = LocalGenerationStore::initialize_with_integrity_and_faults(
                    temporary.path(),
                    governor.clone(),
                    test_config(),
                    runtime.clone(),
                    controller.clone(),
                )
                .unwrap();
                let (mut staging, state, files) =
                    stage_sources(&store, &governor, test_config(), None);
                controller.arm(point, occurrence, action).unwrap();
                let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    store.prepare_v2_manifest(
                        &mut staging,
                        None,
                        state.clone(),
                        files.clone(),
                        merkle_policy(MINIMUM_LEAF_BYTES as u64),
                    )
                }));
                match action {
                    FaultAction::Error => assert!(outcome.unwrap().is_err()),
                    FaultAction::Panic => assert!(outcome.is_err()),
                    FaultAction::Exit => unreachable!(),
                }
                assert!(
                    controller.was_triggered(),
                    "fault point {point:?} occurrence {occurrence}"
                );
                assert!(!staging.path().join("integrity").exists());
                assert!(staging.integrity.is_none());
                assert_eq!(runtime.memory_usage().used, 0);
                assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);

                let (manifest, _) = store
                    .prepare_v2_manifest(
                        &mut staging,
                        None,
                        state,
                        files,
                        merkle_policy(MINIMUM_LEAF_BYTES as u64),
                    )
                    .unwrap();
                assert_eq!(manifest.integrity_file_count, 1);
            }
        }
    }
}

#[test]
fn every_build_boundary_process_exit_recovers_private_namespace() {
    for point in FaultPoint::GENERATION_V2_BUILD {
        let maximum_occurrence = if point == FaultPoint::GenerationIntegrityScratchLevelWritten {
            3
        } else {
            1
        };
        for occurrence in 1..=maximum_occurrence {
            let temporary = persistent_test_directory();
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .arg("--exact")
                .arg("generation_store::integrity_build_tests::generation_v2_build_exit_probe")
                .arg("--nocapture")
                .env("COGNIVIUM_GENERATION_V2_BUILD_EXIT_ROOT", temporary.path())
                .env(
                    "COGNIVIUM_GENERATION_V2_BUILD_EXIT_POINT",
                    serde_json::to_string(&point).unwrap(),
                )
                .env(
                    "COGNIVIUM_GENERATION_V2_BUILD_EXIT_OCCURRENCE",
                    occurrence.to_string(),
                )
                .status()
                .unwrap();
            assert_eq!(
                status.code(),
                Some(86),
                "fault point {point:?} occurrence {occurrence}"
            );

            let governor = governor();
            let runtime = builtin_runtime(4 * 1024 * 1024);
            let reopened = LocalGenerationStore::open_with_integrity(
                temporary.path(),
                governor,
                test_config(),
                runtime.clone(),
            )
            .unwrap();
            assert!(
                reopened.current().unwrap().is_none(),
                "fault point {point:?}"
            );
            assert_eq!(
                fs::read_dir(&reopened.staging).unwrap().count(),
                0,
                "fault point {point:?}"
            );
            assert_eq!(runtime.memory_usage().used, 0);
        }
    }
}

#[test]
fn generation_v2_build_exit_probe() {
    let Some(root) = std::env::var_os("COGNIVIUM_GENERATION_V2_BUILD_EXIT_ROOT") else {
        return;
    };
    let point: FaultPoint =
        serde_json::from_str(&std::env::var("COGNIVIUM_GENERATION_V2_BUILD_EXIT_POINT").unwrap())
            .unwrap();
    let occurrence = std::env::var("COGNIVIUM_GENERATION_V2_BUILD_EXIT_OCCURRENCE")
        .unwrap()
        .parse()
        .unwrap();
    let governor = governor();
    let runtime = builtin_runtime(4 * 1024 * 1024);
    let controller = FaultController::default();
    let store = LocalGenerationStore::initialize_with_integrity_and_faults(
        Path::new(&root),
        governor.clone(),
        test_config(),
        runtime,
        controller.clone(),
    )
    .unwrap();
    let (mut staging, state, files) = stage_sources(&store, &governor, test_config(), None);
    controller
        .arm(point, occurrence, FaultAction::Exit)
        .unwrap();
    let result = store.prepare_v2_manifest(
        &mut staging,
        None,
        state,
        files,
        merkle_policy(MINIMUM_LEAF_BYTES as u64),
    );
    panic!("exit fault did not terminate the process: {result:?}");
}

#[test]
fn merkle_manifest_cannot_reuse_another_staging_capability() {
    let temporary = persistent_test_directory();
    let governor = governor();
    let runtime = builtin_runtime(8 * 1024 * 1024);
    let mut store = LocalGenerationStore::initialize_with_integrity(
        temporary.path(),
        governor.clone(),
        test_config(),
        runtime,
    )
    .unwrap();
    let (mut source, state, files) = stage_sources(&store, &governor, test_config(), None);
    let (manifest, _) = store
        .prepare_v2_manifest(
            &mut source,
            None,
            state.clone(),
            files,
            merkle_policy(MINIMUM_LEAF_BYTES as u64),
        )
        .unwrap();
    let ordinal = manifest
        .files
        .iter()
        .position(|file| file.relative_path == LARGE_PATH)
        .unwrap();

    let (target, _, _) = stage_sources(&store, &governor, test_config(), Some(state));
    fs::create_dir(target.path().join("integrity")).unwrap();
    fs::copy(
        integrity::absolute_sidecar_path(source.path(), ordinal).unwrap(),
        integrity::absolute_sidecar_path(target.path(), ordinal).unwrap(),
    )
    .unwrap();

    let error = store.publish(target, &manifest).unwrap_err();
    assert_eq!(error.code, "REPLICA_INTEGRITY_BUILD_REQUIRED");
}

#[test]
fn flat_v2_builder_needs_no_integrity_runtime_or_sidecar_namespace() {
    let temporary = persistent_test_directory();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), test_config())
            .unwrap();
    let (mut staging, state, files) = stage_sources(&store, &governor, test_config(), None);
    let (manifest, receipt) = store
        .prepare_v2_manifest(
            &mut staging,
            None,
            state,
            files,
            GenerationIntegrityPolicy::flat_v2(),
        )
        .unwrap();
    assert_eq!(manifest.integrity_file_count, 0);
    assert_eq!(receipt.reserved_capacity_bytes(), 0);
    assert!(!staging.path().join("integrity").exists());
    store.publish(staging, &manifest).unwrap();
}

fn stage_sources(
    store: &LocalGenerationStore,
    governor: &DeviceIoGovernor,
    config: crate::LocalReplicationConfig,
    state: Option<ReplicationReceiverState>,
) -> (
    GenerationStaging,
    ReplicationReceiverState,
    Vec<GenerationBuildFile>,
) {
    let staging = store.begin_staging().unwrap();
    fs::create_dir(staging.database_path()).unwrap();
    let state = state.unwrap_or_else(|| ReplicationReceiverState::from_seed(seed()).unwrap());
    let files = source_inventory(&staging, governor, config, state.clone());
    (staging, state, files)
}

fn source_inventory(
    staging: &GenerationStaging,
    governor: &DeviceIoGovernor,
    config: crate::LocalReplicationConfig,
    state: ReplicationReceiverState,
) -> Vec<GenerationBuildFile> {
    let receiver = LocalReceiverControl::initialize(
        staging.path(),
        governor.clone(),
        config,
        SharedMemoryBudget::new(1024 * 1024),
        state,
    )
    .unwrap();
    let receiver_file = receiver.backup_file().unwrap();
    drop(receiver);
    let large = large_payload();
    let small = b"small-flat-payload".to_vec();
    fs::write(staging.path().join(LARGE_PATH), &large).unwrap();
    fs::write(staging.path().join(SMALL_PATH), &small).unwrap();
    vec![
        GenerationBuildFile::new(
            RECEIVER_CONTROL_PATH,
            receiver_file.integrity.bytes,
            Some(receiver_file.integrity.digest),
        )
        .unwrap(),
        GenerationBuildFile::new(LARGE_PATH, large.len() as u64, None).unwrap(),
        GenerationBuildFile::new(SMALL_PATH, small.len() as u64, None).unwrap(),
    ]
}

fn merkle_policy(minimum_payload_bytes: u64) -> GenerationIntegrityPolicy {
    GenerationIntegrityPolicy::merkle_v1(
        AlgorithmKey::blake3_binary_v1(),
        MINIMUM_LEAF_BYTES,
        Vec::new(),
        minimum_payload_bytes,
        u64::MAX,
    )
    .unwrap()
}

fn builtin_runtime(bytes: usize) -> GenerationIntegrityRuntime {
    GenerationIntegrityRuntime::new(
        Arc::new(IntegrityTreeRegistry::with_builtins()),
        SharedMemoryBudget::new(bytes),
        TreeLimits::default(),
    )
    .unwrap()
}

fn large_payload() -> Vec<u8> {
    let mut bytes = vec![0_u8; MINIMUM_LEAF_BYTES as usize * 2 + 17];
    let mut state = 0xd827_93b1_4ae5_6fc0_u64;
    for chunk in bytes.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_be_bytes()[..chunk.len()]);
    }
    bytes
}

fn seed() -> ReplicationSeed {
    ReplicationSeed {
        lineage_id: LineageId::parse("integrity-builder-lineage").unwrap(),
        source_id: SourceId::parse("integrity-builder-source").unwrap(),
        term: 1,
        base_commit_seq: 71,
        backup_manifest_digest: Digest::blake3(b"integrity-builder-seed"),
    }
}

fn governor() -> DeviceIoGovernor {
    DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap()
}

fn test_config() -> crate::LocalReplicationConfig {
    crate::LocalReplicationConfig {
        capacity_emergency_reserve_bytes: 0,
        ..crate::LocalReplicationConfig::default()
    }
}

fn persistent_test_directory() -> tempfile::TempDir {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("target-test-data");
    fs::create_dir_all(&root).unwrap();
    tempfile::tempdir_in(root).unwrap()
}
