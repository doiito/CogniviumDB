use std::{
    fs::{self, OpenOptions},
    io::{Cursor, Seek, SeekFrom, Write},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use cognivium_common::{Digest, SharedMemoryBudget};
use cognivium_integrity_tree::{
    AlgorithmKey, FIRST_EXTENSION_ALGORITHM_ID, IntegrityTreeAlgorithm, IntegrityTreeRegistry,
    MINIMUM_LEAF_BYTES, TreeBuildPlan, TreeConfiguration, TreeLimits, build_tree,
};
use cognivium_replication_api::{LineageId, ReplicationReceiverState, ReplicationSeed, SourceId};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

use crate::{
    FaultAction, FaultController, FaultPoint, GenerationBuildFile, GenerationFile,
    GenerationIntegrityPolicy, GenerationIntegrityRuntime, GenerationRepairExecutionLimits,
    GenerationRepairExtentMember, GenerationRepairExtentRequest, GenerationRepairExtentResponse,
    GenerationRepairExtentSource, GenerationRepairPlanLimits, GenerationRepairPlanningLimits,
    LocalReceiverControl, RECEIVER_CONTROL_PATH, ReplicaGenerationManifest, plan_generation_repair,
};

use super::*;

const PAYLOAD_PATH: &str = "database/LARGE.bin";

#[derive(Debug)]
struct MerkleRepairSource {
    payloads: Vec<Vec<u8>>,
    sidecar_ordinal: u64,
    sidecar: Vec<u8>,
}

#[derive(Debug)]
struct TestRepairSemanticVerifier {
    profile: crate::GenerationRepairSemanticProfile,
    calls: AtomicUsize,
}

impl TestRepairSemanticVerifier {
    fn new() -> Self {
        Self {
            profile: crate::GenerationRepairSemanticProfile::new(
                "test-engine-v1",
                crate::GenerationRepairSemanticLimits {
                    maximum_resident_bytes: 8 * 1024 * 1024,
                    maximum_logical_read_bytes: 64 * 1024 * 1024,
                    maximum_backend_read_bytes: 64 * 1024 * 1024,
                    maximum_metadata_operations: 16,
                    maximum_elapsed_micros: 1_000_000,
                },
            )
            .unwrap(),
            calls: AtomicUsize::new(0),
        }
    }
}

impl crate::GenerationRepairSemanticVerifier for TestRepairSemanticVerifier {
    fn profile(&self) -> cognivium_common::Result<crate::GenerationRepairSemanticProfile> {
        Ok(self.profile.clone())
    }

    fn verify(
        &self,
        request: &crate::GenerationRepairSemanticRequest<'_>,
    ) -> cognivium_common::Result<crate::GenerationRepairSemanticReceipt> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let payload = fs::read(request.candidate_root.join(PAYLOAD_PATH)).unwrap();
        crate::GenerationRepairSemanticReceipt::new(
            request,
            "test-database-v1",
            Digest::blake3(&payload),
            payload.len() as u64,
            payload.len() as u64,
            payload.len() as u64,
            1,
            0,
            false,
            1,
        )
    }
}

impl GenerationRepairExtentSource for MerkleRepairSource {
    fn open_extent(
        &self,
        request: &GenerationRepairExtentRequest,
    ) -> cognivium_common::Result<GenerationRepairExtentResponse> {
        let ordinal = usize::try_from(request.identity.source_file_ordinal).unwrap();
        let member = match request.identity.member {
            GenerationRepairExtentMember::Payload => &self.payloads[ordinal],
            GenerationRepairExtentMember::Sidecar => {
                assert_eq!(request.identity.source_file_ordinal, self.sidecar_ordinal);
                &self.sidecar
            }
        };
        let start = usize::try_from(request.identity.offset).unwrap();
        let end = usize::try_from(request.identity.offset + request.identity.bytes).unwrap();
        let body = member[start..end].to_vec();
        Ok(GenerationRepairExtentResponse::new_logical(
            request.identity.clone(),
            request.identity.bytes,
            Digest::blake3(&body),
            Box::new(Cursor::new(body)),
        ))
    }
}

#[test]
fn merkle_patch_caches_tree_across_ranges_then_completes_full_file_proof() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let runtime = GenerationIntegrityRuntime::with_builtins(
        SharedMemoryBudget::new(16 * 1024 * 1024),
        TreeLimits::default(),
    )
    .unwrap();
    let mut store = LocalGenerationStore::initialize_with_integrity(
        temporary.path(),
        governor.clone(),
        config,
        runtime.clone(),
    )
    .unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let mut larger_payload = deterministic_payload();
    larger_payload.resize(MINIMUM_LEAF_BYTES as usize * 4 + 17, 0xa5);
    let (basis_staging, basis_manifest, _, basis_payload) = staged_merkle_generation_with_payload(
        &store,
        &governor,
        config,
        None,
        state,
        AlgorithmKey::blake3_binary_v1(),
        larger_payload,
    );
    let installed = store.publish(basis_staging, &basis_manifest).unwrap();
    let mut source_payload = basis_payload.clone();
    source_payload[17] ^= 0x40;
    source_payload[MINIMUM_LEAF_BYTES as usize * 2 + 7] ^= 0x80;
    source_payload[MINIMUM_LEAF_BYTES as usize * 4 + 3] ^= 0x20;
    let source_state = next_state(&installed.manifest.receiver);
    let (source_staging, source_manifest, source_sidecar, _) =
        staged_merkle_generation_with_payload(
            &store,
            &governor,
            config,
            Some(installed.manifest.generation_digest.clone()),
            source_state,
            AlgorithmKey::blake3_binary_v1(),
            source_payload.clone(),
        );
    let payload_ordinal = source_manifest
        .files
        .iter()
        .position(|file| file.relative_path == PAYLOAD_PATH)
        .unwrap();
    let payloads = source_manifest
        .files
        .iter()
        .map(|file| fs::read(source_staging.path().join(&file.relative_path)).unwrap())
        .collect();
    let source = MerkleRepairSource {
        payloads,
        sidecar_ordinal: payload_ordinal as u64,
        sidecar: source_sidecar,
    };
    let planning_memory = SharedMemoryBudget::new(64 * 1024 * 1024);
    let planning = store
        .plan_generation_repair_from_source(
            &installed,
            &source_manifest,
            &source,
            GenerationRepairPlanLimits {
                maximum_files: 8,
                maximum_removed_files: 8,
                maximum_ranges: 8,
                maximum_differing_leaves: 8,
                maximum_payload_transfer_bytes: 4 * 1024 * 1024,
                maximum_sidecar_transfer_bytes: 4 * 1024 * 1024,
                maximum_network_bytes: 8 * 1024 * 1024,
                maximum_basis_copy_bytes: 8 * 1024 * 1024,
                maximum_output_bytes: 16 * 1024 * 1024,
            },
            GenerationRepairPlanningLimits {
                maximum_candidate_files: 2,
                maximum_source_sidecar_bytes: 1024 * 1024,
                maximum_network_bytes: 1024 * 1024,
                maximum_ranges: 8,
                maximum_differing_leaves: 8,
                maximum_compared_nodes: 128,
                maximum_resident_bytes: 32 * 1024 * 1024,
                deadline_millis: 60_000,
                ..GenerationRepairPlanningLimits::default()
            },
            &planning_memory,
        )
        .unwrap();
    assert_eq!(planning.candidate_file_count, 1);
    assert_eq!(planning.patch_file_count, 1);
    assert_eq!(planning.range_count, 3);
    assert_eq!(planning.differing_leaf_count, 3);
    assert!((1..=128).contains(&planning.compared_nodes));
    assert_eq!(
        planning.source_sidecar_bytes,
        source_manifest.files[payload_ordinal]
            .merkle
            .as_ref()
            .unwrap()
            .sidecar_bytes
    );
    assert_eq!(planning_memory.usage().used, 0);
    let logical = planning.plan;
    drop(source_staging);
    let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = store
        .admit_generation_repair(
            &installed,
            source_manifest,
            logical,
            TestRepairSemanticVerifier::new().profile,
            GenerationRepairExecutionLimits::default(),
            &parent,
        )
        .unwrap();
    let mut workspace = store.begin_generation_repair_workspace(admission).unwrap();
    assert!(matches!(
        workspace.execute_next_file(&source).unwrap(),
        GenerationRepairExecutionStep::FileCompleted(_)
    ));
    assert!(matches!(
        workspace.execute_next_file(&source).unwrap(),
        GenerationRepairExecutionStep::RangeCompleted(_)
    ));
    assert!(workspace.merkle_session.is_some());
    let execution_digest = workspace.execution_plan().execution_digest.clone();
    let workspace_path = workspace.path().to_path_buf();
    drop(workspace);
    assert_eq!(parent.usage().used, 0);

    let repaired_payload = workspace_path.join(PAYLOAD_PATH);
    overwrite_byte(&repaired_payload, 17, source_payload[17] ^ 0x01);
    let rejected_parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    assert!(
        store
            .resume_generation_repair_workspace(&execution_digest, &rejected_parent)
            .is_err()
    );
    assert_eq!(rejected_parent.usage().used, 0);
    overwrite_byte(&repaired_payload, 17, source_payload[17]);

    let future_offset = MINIMUM_LEAF_BYTES as u64 * 4 + 3;
    overwrite_byte(
        &repaired_payload,
        future_offset,
        basis_payload[future_offset as usize] ^ 0x01,
    );
    let rejected_parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    assert!(
        store
            .resume_generation_repair_workspace(&execution_digest, &rejected_parent)
            .is_err()
    );
    assert_eq!(rejected_parent.usage().used, 0);
    overwrite_byte(
        &repaired_payload,
        future_offset,
        basis_payload[future_offset as usize],
    );

    let uncertain_offset = MINIMUM_LEAF_BYTES as u64 * 2 + 7;
    overwrite_byte(&repaired_payload, uncertain_offset, 0x33);
    let resumed_parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let mut workspace = store
        .resume_generation_repair_workspace(&execution_digest, &resumed_parent)
        .unwrap();
    assert_eq!(workspace.progress().completed_ranges, 1);
    assert!(workspace.merkle_session.is_none());
    assert!(matches!(
        workspace.execute_next_file(&source).unwrap(),
        GenerationRepairExecutionStep::RangeCompleted(_)
    ));
    assert!(workspace.merkle_session.is_some());
    assert!(matches!(
        workspace.execute_next_file(&source).unwrap(),
        GenerationRepairExecutionStep::RangeCompleted(_)
    ));
    assert!(workspace.merkle_session.is_some());
    assert!(matches!(
        workspace.execute_next_file(&source).unwrap(),
        GenerationRepairExecutionStep::FileCompleted(_)
    ));
    assert!(workspace.merkle_session.is_none());
    workspace.verify_current_attempt_coverage().unwrap();
    assert_eq!(
        fs::read(workspace.path().join(PAYLOAD_PATH)).unwrap(),
        source_payload
    );
    workspace.verify_current_attempt_coverage().unwrap();
}

#[test]
fn merkle_whole_reuse_and_replace_execute_and_resume() {
    assert_merkle_whole_action(false);
    assert_merkle_whole_action(true);
}

fn assert_merkle_whole_action(replace: bool) {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let runtime = GenerationIntegrityRuntime::with_builtins(
        SharedMemoryBudget::new(16 * 1024 * 1024),
        TreeLimits::default(),
    )
    .unwrap();
    let mut store = LocalGenerationStore::initialize_with_integrity(
        temporary.path(),
        governor.clone(),
        config,
        runtime,
    )
    .unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let (basis_staging, basis_manifest, _, basis_payload) = staged_merkle_generation(
        &store,
        &governor,
        config,
        None,
        state,
        AlgorithmKey::blake3_binary_v1(),
    );
    let installed = store.publish(basis_staging, &basis_manifest).unwrap();
    let mut source_payload = basis_payload;
    if replace {
        source_payload.resize(MINIMUM_LEAF_BYTES as usize * 4 + 33, 0x5a);
    }
    let (source_staging, source_manifest, source_sidecar, _) =
        staged_merkle_generation_with_payload(
            &store,
            &governor,
            config,
            Some(installed.manifest.generation_digest.clone()),
            next_state(&installed.manifest.receiver),
            AlgorithmKey::blake3_binary_v1(),
            source_payload.clone(),
        );
    let payload_ordinal = source_manifest
        .files
        .iter()
        .position(|file| file.relative_path == PAYLOAD_PATH)
        .unwrap();
    let logical = plan_generation_repair(
        &installed.manifest,
        &source_manifest,
        Vec::new(),
        repair_plan_limits(),
    )
    .unwrap();
    let payload_plan = &logical.files[payload_ordinal];
    assert_eq!(
        matches!(
            payload_plan.action,
            crate::GenerationRepairFileAction::ReplaceWhole
        ),
        replace
    );
    let payloads = source_manifest
        .files
        .iter()
        .map(|file| fs::read(source_staging.path().join(&file.relative_path)).unwrap())
        .collect();
    let source = MerkleRepairSource {
        payloads,
        sidecar_ordinal: payload_ordinal as u64,
        sidecar: source_sidecar,
    };
    drop(source_staging);
    let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = store
        .admit_generation_repair(
            &installed,
            source_manifest,
            logical,
            TestRepairSemanticVerifier::new().profile,
            GenerationRepairExecutionLimits::default(),
            &parent,
        )
        .unwrap();
    let mut workspace = store.begin_generation_repair_workspace(admission).unwrap();
    assert!(matches!(
        workspace.execute_next_file(&source).unwrap(),
        GenerationRepairExecutionStep::FileCompleted(_)
    ));
    let receipt = workspace.execute_next_file(&source).unwrap();
    let GenerationRepairExecutionStep::FileCompleted(receipt) = receipt else {
        panic!("Merkle whole action did not complete a file")
    };
    assert_eq!(
        receipt.action,
        if replace {
            GenerationRepairFileExecutionAction::ReplacedWhole
        } else {
            GenerationRepairFileExecutionAction::ReusedWhole
        }
    );
    assert_eq!(
        fs::read(workspace.path().join(PAYLOAD_PATH)).unwrap(),
        source_payload
    );
    let execution_digest = workspace.execution_plan().execution_digest.clone();
    drop(workspace);
    assert_eq!(parent.usage().used, 0);
    let resumed_parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let mut resumed = store
        .resume_generation_repair_workspace(&execution_digest, &resumed_parent)
        .unwrap();
    resumed.verify_current_attempt_coverage().unwrap();
    assert!(matches!(
        resumed.execute_next_file(&source).unwrap(),
        GenerationRepairExecutionStep::AllFilesDurable { .. }
    ));
    let verifier = TestRepairSemanticVerifier::new();
    let prepared = resumed.prepare_generation_publication(&verifier).unwrap();
    assert_eq!(
        resumed.progress().phase,
        GenerationRepairWorkspacePhase::ReadyToPublish
    );
    assert_eq!(
        prepared.semantic_receipt.generation_digest,
        resumed.source_manifest().generation_digest
    );
    assert_eq!(verifier.calls.load(Ordering::Relaxed), 1);
    let repeated = resumed.prepare_generation_publication(&verifier).unwrap();
    assert_eq!(repeated, prepared);
    assert_eq!(verifier.calls.load(Ordering::Relaxed), 1);
    let manifest: ReplicaGenerationManifest =
        serde_json::from_slice(&fs::read(resumed.path().join(GENERATION_FILE)).unwrap()).unwrap();
    assert_eq!(manifest, *resumed.source_manifest());
    let ready_sequence = resumed.sequence();
    drop(resumed);
    assert_eq!(resumed_parent.usage().used, 0);
    let ready_parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let mut ready = store
        .resume_generation_repair_workspace(&execution_digest, &ready_parent)
        .unwrap();
    assert_eq!(
        ready.progress().phase,
        GenerationRepairWorkspacePhase::ReadyToPublish
    );
    let reopened_verifier = TestRepairSemanticVerifier::new();
    let reopened = ready
        .prepare_generation_publication(&reopened_verifier)
        .unwrap();
    assert_eq!(reopened.ledger_sequence, ready_sequence);
    assert_eq!(reopened_verifier.calls.load(Ordering::Relaxed), 1);
    let ready_manifest = ready.path().join(GENERATION_FILE);
    drop(ready);
    assert_eq!(ready_parent.usage().used, 0);
    let mut damaged_manifest = fs::read(&ready_manifest).unwrap();
    damaged_manifest[0] ^= 1;
    fs::write(&ready_manifest, damaged_manifest).unwrap();
    fs::File::open(ready_manifest.parent().unwrap())
        .unwrap()
        .sync_all()
        .unwrap();
    let damaged_parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    assert_eq!(
        store
            .resume_generation_repair_workspace(&execution_digest, &damaged_parent)
            .unwrap_err()
            .code,
        "REPLICA_REPAIR_EXECUTOR_INVALID"
    );
    assert_eq!(damaged_parent.usage().used, 0);
}

#[test]
fn v2_merkle_generation_publishes_reopens_and_rejects_namespace_or_content_damage() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let runtime =
        GenerationIntegrityRuntime::with_builtins(memory.clone(), TreeLimits::default()).unwrap();
    let (store, sidecar_bytes, payload_bytes) = publish_merkle_generation(
        temporary.path(),
        governor.clone(),
        config,
        runtime.clone(),
        AlgorithmKey::blake3_binary_v1(),
    );
    let current = store.current().unwrap().unwrap();
    let payload_ordinal = current
        .manifest
        .files
        .iter()
        .position(|file| file.relative_path == PAYLOAD_PATH)
        .unwrap();
    let sidecar_path = integrity::absolute_sidecar_path(&current.path, payload_ordinal).unwrap();
    let payload_path = current.path.join(PAYLOAD_PATH);
    assert_eq!(fs::read(&sidecar_path).unwrap(), sidecar_bytes);
    assert_eq!(runtime.memory_usage().used, 0);
    drop(store);

    drop(
        LocalGenerationStore::open_with_integrity(
            temporary.path(),
            governor.clone(),
            config,
            runtime.clone(),
        )
        .unwrap(),
    );
    let reader = LocalGenerationReader::open_with_integrity(
        temporary.path(),
        governor.clone(),
        config,
        runtime.clone(),
    )
    .unwrap();
    assert_eq!(
        reader
            .current()
            .unwrap()
            .unwrap()
            .manifest
            .generation_digest,
        current.manifest.generation_digest
    );
    drop(reader);
    assert_eq!(
        LocalGenerationStore::open(temporary.path(), governor.clone(), config)
            .unwrap_err()
            .code,
        "REPLICA_INTEGRITY_RUNTIME_REQUIRED"
    );

    fs::remove_file(&sidecar_path).unwrap();
    assert_corrupt_open(temporary.path(), &governor, config, &runtime);
    fs::write(&sidecar_path, &sidecar_bytes).unwrap();

    let unknown = sidecar_path.parent().unwrap().join("unknown.mtree");
    fs::write(&unknown, b"unknown").unwrap();
    assert_corrupt_open(temporary.path(), &governor, config, &runtime);
    fs::remove_file(&unknown).unwrap();

    fs::write(&sidecar_path, &sidecar_bytes[..sidecar_bytes.len() - 1]).unwrap();
    assert_corrupt_open(temporary.path(), &governor, config, &runtime);
    fs::write(&sidecar_path, &sidecar_bytes).unwrap();

    let mut corrupt_sidecar = sidecar_bytes.clone();
    let middle = corrupt_sidecar.len() / 2;
    corrupt_sidecar[middle] ^= 0x80;
    fs::write(&sidecar_path, &corrupt_sidecar).unwrap();
    assert_corrupt_open(temporary.path(), &governor, config, &runtime);
    fs::write(&sidecar_path, &sidecar_bytes).unwrap();

    let mut corrupt_payload = payload_bytes.clone();
    corrupt_payload[MINIMUM_LEAF_BYTES as usize] ^= 0x01;
    fs::write(&payload_path, &corrupt_payload).unwrap();
    assert_corrupt_open(temporary.path(), &governor, config, &runtime);
    fs::write(&payload_path, &payload_bytes).unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;

        fs::remove_file(&sidecar_path).unwrap();
        symlink(&payload_path, &sidecar_path).unwrap();
        assert_corrupt_open(temporary.path(), &governor, config, &runtime);
        fs::remove_file(&sidecar_path).unwrap();
        fs::write(&sidecar_path, &sidecar_bytes).unwrap();
    }

    drop(
        LocalGenerationStore::open_with_integrity(
            temporary.path(),
            governor,
            config,
            runtime.clone(),
        )
        .unwrap(),
    );
    assert_eq!(runtime.memory_usage().used, 0);
}

#[test]
fn v2_sidecar_sync_error_and_unwind_leave_no_visible_partial_generation() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        let temporary = persistent_test_directory();
        let config = test_config();
        let governor = governor();
        let runtime = GenerationIntegrityRuntime::with_builtins(
            SharedMemoryBudget::new(4 * 1024 * 1024),
            TreeLimits::default(),
        )
        .unwrap();
        let controller = FaultController::default();
        let mut store = LocalGenerationStore::initialize_with_integrity_and_faults(
            temporary.path(),
            governor.clone(),
            config,
            runtime.clone(),
            controller.clone(),
        )
        .unwrap();
        let state = ReplicationReceiverState::from_seed(seed()).unwrap();
        let (staging, manifest, _, _) = staged_merkle_generation(
            &store,
            &governor,
            config,
            None,
            state,
            AlgorithmKey::blake3_binary_v1(),
        );
        controller
            .arm(FaultPoint::GenerationIntegrityMemberSynced, 1, action)
            .unwrap();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            store.publish(staging, &manifest)
        }));
        match action {
            FaultAction::Error => assert!(outcome.unwrap().is_err()),
            FaultAction::Panic => assert!(outcome.is_err()),
            FaultAction::Exit => unreachable!(),
        }
        assert!(controller.was_triggered());
        drop(store);

        let reopened = LocalGenerationStore::open_with_integrity(
            temporary.path(),
            governor,
            config,
            runtime.clone(),
        )
        .unwrap();
        assert!(reopened.current().unwrap().is_none());
        assert_eq!(fs::read_dir(&reopened.staging).unwrap().count(), 0);
        assert_eq!(runtime.memory_usage().used, 0);
    }
}

#[test]
fn integrity_memory_rejects_one_byte_short_before_sidecar_or_payload_io() {
    let payload = deterministic_payload();
    let registry = IntegrityTreeRegistry::with_builtins();
    let configuration = TreeConfiguration::new(
        AlgorithmKey::blake3_binary_v1(),
        MINIMUM_LEAF_BYTES,
        Vec::new(),
    )
    .unwrap();
    let plan = TreeBuildPlan::new(
        payload.len() as u64,
        configuration,
        &registry,
        TreeLimits::default(),
    )
    .unwrap();
    let mut sidecar = Vec::new();
    let receipt = build_tree(
        &mut std::io::Cursor::new(payload),
        &mut sidecar,
        &plan,
        &registry,
    )
    .unwrap();
    let file = GenerationFile::new_merkle(PAYLOAD_PATH, receipt.envelope).unwrap();
    let governor = governor();
    let before = governor.snapshot().unwrap();
    let runtime = GenerationIntegrityRuntime::with_builtins(
        SharedMemoryBudget::new(plan.resident_bytes() - 1),
        TreeLimits::default(),
    )
    .unwrap();
    let error = integrity::verify_full_payload(
        Path::new("definitely-absent-generation"),
        0,
        &file,
        Some(&runtime),
        &governor,
        cognivium_resource_governor::IoContext::maintenance(),
    )
    .unwrap_err();
    assert_eq!(error.code, "MEMORY_BUDGET_EXCEEDED");
    assert_eq!(runtime.memory_usage().used, 0);
    assert_eq!(governor.snapshot().unwrap(), before);
}

#[test]
fn integrity_runtime_rejects_empty_registry_and_zero_parent_memory() {
    assert_eq!(
        GenerationIntegrityRuntime::new(
            Arc::new(IntegrityTreeRegistry::new()),
            SharedMemoryBudget::new(1),
            TreeLimits::default(),
        )
        .unwrap_err()
        .code,
        "REPLICA_INTEGRITY_CONFIG"
    );
    assert_eq!(
        GenerationIntegrityRuntime::with_builtins(
            SharedMemoryBudget::new(0),
            TreeLimits::default(),
        )
        .unwrap_err()
        .code,
        "REPLICA_INTEGRITY_CONFIG"
    );
}

#[test]
fn injected_extension_algorithm_publishes_without_manifest_builtin_coupling() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut registry = IntegrityTreeRegistry::with_builtins();
    registry.register(Arc::new(TestExtensionAlgorithm)).unwrap();
    let runtime = GenerationIntegrityRuntime::new(
        Arc::new(registry.clone()),
        SharedMemoryBudget::new(4 * 1024 * 1024),
        TreeLimits::default(),
    )
    .unwrap();
    let (store, _, _) = publish_merkle_generation(
        temporary.path(),
        governor.clone(),
        config,
        runtime.clone(),
        TestExtensionAlgorithm.key(),
    );
    assert_eq!(
        store.current().unwrap().unwrap().manifest.files[1]
            .merkle
            .as_ref()
            .unwrap()
            .descriptor
            .algorithm,
        TestExtensionAlgorithm.key()
    );
    drop(store);
    drop(
        LocalGenerationStore::open_with_integrity(
            temporary.path(),
            governor,
            config,
            runtime.clone(),
        )
        .unwrap(),
    );
    assert_eq!(runtime.memory_usage().used, 0);
}

fn publish_merkle_generation(
    root: &Path,
    governor: DeviceIoGovernor,
    config: crate::LocalReplicationConfig,
    runtime: GenerationIntegrityRuntime,
    algorithm: AlgorithmKey,
) -> (LocalGenerationStore, Vec<u8>, Vec<u8>) {
    let mut store =
        LocalGenerationStore::initialize_with_integrity(root, governor.clone(), config, runtime)
            .unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let (staging, manifest, sidecar, payload) =
        staged_merkle_generation(&store, &governor, config, None, state, algorithm);
    store.publish(staging, &manifest).unwrap();
    (store, sidecar, payload)
}

#[allow(clippy::too_many_arguments)]
fn staged_merkle_generation(
    store: &LocalGenerationStore,
    governor: &DeviceIoGovernor,
    config: crate::LocalReplicationConfig,
    parent: Option<Digest>,
    state: ReplicationReceiverState,
    algorithm: AlgorithmKey,
) -> (
    GenerationStaging,
    ReplicaGenerationManifest,
    Vec<u8>,
    Vec<u8>,
) {
    staged_merkle_generation_with_payload(
        store,
        governor,
        config,
        parent,
        state,
        algorithm,
        deterministic_payload(),
    )
}

#[allow(clippy::too_many_arguments)]
fn staged_merkle_generation_with_payload(
    store: &LocalGenerationStore,
    governor: &DeviceIoGovernor,
    config: crate::LocalReplicationConfig,
    parent: Option<Digest>,
    state: ReplicationReceiverState,
    algorithm: AlgorithmKey,
    payload: Vec<u8>,
) -> (
    GenerationStaging,
    ReplicaGenerationManifest,
    Vec<u8>,
    Vec<u8>,
) {
    let mut staging = store.begin_staging().unwrap();
    fs::create_dir(staging.database_path()).unwrap();
    let receiver = LocalReceiverControl::initialize(
        staging.path(),
        governor.clone(),
        config,
        SharedMemoryBudget::new(1024 * 1024),
        state.clone(),
    )
    .unwrap();
    let receiver_file = receiver.backup_file().unwrap();
    drop(receiver);

    fs::write(staging.path().join(PAYLOAD_PATH), &payload).unwrap();
    let files = vec![
        GenerationBuildFile::new(
            RECEIVER_CONTROL_PATH,
            receiver_file.integrity.bytes,
            Some(receiver_file.integrity.digest),
        )
        .unwrap(),
        GenerationBuildFile::new(PAYLOAD_PATH, payload.len() as u64, None).unwrap(),
    ];
    let policy = GenerationIntegrityPolicy::merkle_v1(
        algorithm,
        MINIMUM_LEAF_BYTES,
        Vec::new(),
        1,
        u64::MAX,
    )
    .unwrap();
    let (manifest, _) = store
        .prepare_v2_manifest(&mut staging, parent, state, files, policy)
        .unwrap();
    let ordinal = manifest
        .files
        .iter()
        .position(|file| file.relative_path == PAYLOAD_PATH)
        .unwrap();
    let sidecar =
        fs::read(integrity::absolute_sidecar_path(staging.path(), ordinal).unwrap()).unwrap();
    (staging, manifest, sidecar, payload)
}

fn assert_corrupt_open(
    root: &Path,
    governor: &DeviceIoGovernor,
    config: crate::LocalReplicationConfig,
    runtime: &GenerationIntegrityRuntime,
) {
    assert_eq!(
        LocalGenerationStore::open_with_integrity(root, governor.clone(), config, runtime.clone(),)
            .unwrap_err()
            .code,
        "REPLICATION_PACKAGE_CORRUPT"
    );
    assert_eq!(runtime.memory_usage().used, 0);
}

fn deterministic_payload() -> Vec<u8> {
    let mut bytes = vec![0_u8; MINIMUM_LEAF_BYTES as usize * 2 + 17];
    let mut state = 0x8f3a_29c7_51d4_e6b1_u64;
    for chunk in bytes.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_be_bytes()[..chunk.len()]);
    }
    bytes
}

fn repair_plan_limits() -> GenerationRepairPlanLimits {
    GenerationRepairPlanLimits {
        maximum_files: 8,
        maximum_removed_files: 8,
        maximum_ranges: 8,
        maximum_differing_leaves: 8,
        maximum_payload_transfer_bytes: 16 * 1024 * 1024,
        maximum_sidecar_transfer_bytes: 4 * 1024 * 1024,
        maximum_network_bytes: 20 * 1024 * 1024,
        maximum_basis_copy_bytes: 16 * 1024 * 1024,
        maximum_output_bytes: 32 * 1024 * 1024,
    }
}

fn overwrite_byte(path: &Path, offset: u64, value: u8) {
    let mut file = OpenOptions::new().write(true).open(path).unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(&[value]).unwrap();
    file.sync_all().unwrap();
}

fn seed() -> ReplicationSeed {
    ReplicationSeed {
        lineage_id: LineageId::parse("integrity-generation-lineage").unwrap(),
        source_id: SourceId::parse("integrity-generation-source").unwrap(),
        term: 1,
        base_commit_seq: 42,
        backup_manifest_digest: Digest::blake3(b"integrity-generation-seed"),
    }
}

fn next_state(current: &ReplicationReceiverState) -> ReplicationReceiverState {
    let mut next = current.clone();
    next.installed_head += 1;
    next.last_package_digest = Digest::blake3(b"integrity-repair-next-package");
    next.revision += 1;
    next.validate().unwrap();
    next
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

#[derive(Debug)]
struct TestExtensionAlgorithm;

impl IntegrityTreeAlgorithm for TestExtensionAlgorithm {
    fn key(&self) -> AlgorithmKey {
        AlgorithmKey::new(FIRST_EXTENSION_ALGORITHM_ID, 1)
    }

    fn name(&self) -> &'static str {
        "test-extension"
    }

    fn session_memory_bound(
        &self,
        _leaf_bytes: usize,
        config: &[u8],
    ) -> cognivium_common::Result<usize> {
        self.validate_config(config)?;
        Ok(std::mem::size_of::<blake3::Hasher>())
    }

    fn validate_config(&self, config: &[u8]) -> cognivium_common::Result<()> {
        if config.is_empty() {
            Ok(())
        } else {
            Err(cognivium_common::StableError::new(
                "INVALID_INTEGRITY_TREE",
                "test extension configuration must be empty",
            ))
        }
    }

    fn hash_leaf(&self, config_digest: &[u8; 32], ordinal: u64, payload: &[u8]) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-test-extension-leaf-v1\0");
        hasher.update(config_digest);
        hasher.update(&ordinal.to_be_bytes());
        hasher.update(&(payload.len() as u32).to_be_bytes());
        hasher.update(payload);
        *hasher.finalize().as_bytes()
    }

    fn hash_parent(
        &self,
        config_digest: &[u8; 32],
        level: u32,
        ordinal: u64,
        left: &[u8; 32],
        right: Option<&[u8; 32]>,
    ) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-test-extension-parent-v1\0");
        hasher.update(config_digest);
        hasher.update(&level.to_be_bytes());
        hasher.update(&ordinal.to_be_bytes());
        hasher.update(&[if right.is_some() { 2 } else { 1 }]);
        hasher.update(left);
        if let Some(right) = right {
            hasher.update(right);
        }
        *hasher.finalize().as_bytes()
    }
}
