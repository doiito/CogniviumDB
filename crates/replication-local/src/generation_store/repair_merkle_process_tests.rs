use std::{
    fs,
    io::Cursor,
    path::{Path, PathBuf},
    sync::Mutex,
};

use cognivium_common::{Digest, SharedMemoryBudget};
use cognivium_integrity_tree::{AlgorithmKey, MINIMUM_LEAF_BYTES, TreeLimits};
use cognivium_replication_api::{LineageId, ReplicationReceiverState, ReplicationSeed, SourceId};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

use crate::{
    FaultAction, GenerationBuildFile, GenerationIntegrityPolicy, GenerationIntegrityRuntime,
    GenerationRepairExecutionLimits, GenerationRepairFileAction, GenerationRepairFileIdentity,
    GenerationRepairPlanLimits, GenerationRepairSemanticProfile, LocalReceiverControl,
    RECEIVER_CONTROL_PATH, RepairWorkspaceFaultController, RepairWorkspaceFaultPoint,
    ReplicaGenerationManifest, integrity_sidecar_path,
};

use super::*;

const PAYLOAD_PATH: &str = "database/RANGE.bin";
const EXIT_ROOT: &str = "COGNIVIUM_REPAIR_RANGE_EXIT_ROOT";
const EXIT_SOURCE_ROOT: &str = "COGNIVIUM_REPAIR_RANGE_EXIT_SOURCE_ROOT";
const EXIT_DIGEST: &str = "COGNIVIUM_REPAIR_RANGE_EXIT_DIGEST";
const EXIT_POINT: &str = "COGNIVIUM_REPAIR_RANGE_EXIT_POINT";
const EXIT_OCCURRENCE: &str = "COGNIVIUM_REPAIR_RANGE_EXIT_OCCURRENCE";

#[derive(Debug)]
struct FileExtentSource {
    generation_root: PathBuf,
    manifest: ReplicaGenerationManifest,
    calls: Mutex<Vec<GenerationRepairExtentIdentity>>,
}

impl FileExtentSource {
    fn new(installed: &InstalledGeneration) -> Self {
        Self {
            generation_root: installed.path.clone(),
            manifest: installed.manifest.clone(),
            calls: Mutex::new(Vec::new()),
        }
    }

    fn calls(&self) -> Vec<GenerationRepairExtentIdentity> {
        self.calls.lock().unwrap().clone()
    }
}

impl GenerationRepairExtentSource for FileExtentSource {
    fn open_extent(
        &self,
        request: &GenerationRepairExtentRequest,
    ) -> cognivium_common::Result<GenerationRepairExtentResponse> {
        request.validate()?;
        if request.identity.source.generation_digest != self.manifest.generation_digest
            || request.identity.source.receiver_state_digest != self.manifest.receiver_state_digest
        {
            return Err(test_error("test extent source generation differs"));
        }
        let ordinal = usize::try_from(request.identity.source_file_ordinal)
            .map_err(|_| test_error("test extent ordinal exceeds usize"))?;
        let file = self
            .manifest
            .files
            .get(ordinal)
            .ok_or_else(|| test_error("test extent ordinal is absent"))?;
        if file.relative_path != request.identity.relative_path
            || GenerationRepairFileIdentity::from_file(file) != request.identity.file
        {
            return Err(test_error("test extent file identity differs"));
        }
        let relative = match request.identity.member {
            GenerationRepairExtentMember::Payload => file.relative_path.clone(),
            GenerationRepairExtentMember::Sidecar => {
                if file.merkle.is_none() {
                    return Err(test_error("test flat extent has no sidecar"));
                }
                integrity_sidecar_path(request.identity.source_file_ordinal)
            }
        };
        let member = fs::read(self.generation_root.join(relative)).map_err(crate::io_error)?;
        let start = usize::try_from(request.identity.offset)
            .map_err(|_| test_error("test extent offset exceeds usize"))?;
        let end = usize::try_from(
            request
                .identity
                .offset
                .checked_add(request.identity.bytes)
                .ok_or_else(|| test_error("test extent end overflows"))?,
        )
        .map_err(|_| test_error("test extent end exceeds usize"))?;
        let body = member
            .get(start..end)
            .ok_or_else(|| test_error("test extent exceeds its member"))?
            .to_vec();
        self.calls.lock().unwrap().push(request.identity.clone());
        Ok(GenerationRepairExtentResponse::new_logical(
            request.identity.clone(),
            body.len() as u64,
            Digest::blake3(&body),
            Box::new(Cursor::new(body)),
        ))
    }
}

#[derive(Debug)]
struct TestSemanticVerifier {
    profile: GenerationRepairSemanticProfile,
}

impl TestSemanticVerifier {
    fn new() -> Self {
        Self {
            profile: crate::generation_repair_tests::semantic_profile(),
        }
    }
}

impl GenerationRepairSemanticVerifier for TestSemanticVerifier {
    fn profile(&self) -> cognivium_common::Result<GenerationRepairSemanticProfile> {
        Ok(self.profile.clone())
    }

    fn verify(
        &self,
        request: &GenerationRepairSemanticRequest<'_>,
    ) -> cognivium_common::Result<GenerationRepairSemanticReceipt> {
        let control = fs::read(request.candidate_root.join(RECEIVER_CONTROL_PATH))
            .map_err(crate::io_error)?;
        GenerationRepairSemanticReceipt::new(
            request,
            "test-merkle-range-database-v1",
            Digest::blake3(&control),
            control.len() as u64,
            control.len() as u64,
            control.len() as u64,
            1,
            0,
            false,
            1,
        )
    }
}

struct MerkleTemplate {
    target: tempfile::TempDir,
    source: tempfile::TempDir,
    execution_digest: Digest,
    source_manifest: ReplicaGenerationManifest,
    ranges: Vec<cognivium_integrity_tree::LeafRange>,
    source_payload: Vec<u8>,
}

impl MerkleTemplate {
    fn new() -> Self {
        let target = persistent_test_directory();
        let source = persistent_test_directory();
        let config = test_config();
        let target_governor = governor();
        let source_governor = governor();
        let mut target_store = LocalGenerationStore::initialize_with_integrity(
            target.path(),
            target_governor.clone(),
            config,
            integrity_runtime(),
        )
        .unwrap();
        let mut source_store = LocalGenerationStore::initialize_with_integrity(
            source.path(),
            source_governor.clone(),
            config,
            integrity_runtime(),
        )
        .unwrap();
        let mut basis_payload = vec![0_u8; MINIMUM_LEAF_BYTES as usize * 7];
        for (ordinal, byte) in basis_payload.iter_mut().enumerate() {
            *byte = (ordinal as u64)
                .wrapping_mul(0x9e37_79b9_7f4a_7c15)
                .rotate_left((ordinal % 61) as u32) as u8;
        }
        let basis_state = ReplicationReceiverState::from_seed(seed()).unwrap();
        let (target_staging, target_manifest) = stage_generation(
            &target_store,
            &target_governor,
            config,
            None,
            basis_state.clone(),
            &basis_payload,
        );
        let target_basis = target_store
            .publish(target_staging, &target_manifest)
            .unwrap();
        let (source_basis_staging, source_basis_manifest) = stage_generation(
            &source_store,
            &source_governor,
            config,
            None,
            basis_state.clone(),
            &basis_payload,
        );
        assert_eq!(source_basis_manifest, target_manifest);
        source_store
            .publish(source_basis_staging, &source_basis_manifest)
            .unwrap();

        let mut source_payload = basis_payload;
        for leaf in [1_usize, 3, 5] {
            source_payload[leaf * MINIMUM_LEAF_BYTES as usize + 17] ^= 0x80;
        }
        let source_state = next_state(&basis_state);
        let (source_staging, source_manifest) = stage_generation(
            &source_store,
            &source_governor,
            config,
            Some(target_basis.manifest.generation_digest.clone()),
            source_state,
            &source_payload,
        );
        let source_installed = source_store
            .publish(source_staging, &source_manifest)
            .unwrap();
        let source_extents = FileExtentSource::new(&source_installed);
        let payload_bytes = source_payload.len() as u64;
        let planning_memory = SharedMemoryBudget::new(64 * 1024 * 1024);
        let planning = target_store
            .plan_generation_repair_from_source(
                &target_basis,
                &source_manifest,
                &source_extents,
                GenerationRepairPlanLimits {
                    maximum_files: 8,
                    maximum_removed_files: 8,
                    maximum_ranges: 8,
                    maximum_differing_leaves: 8,
                    maximum_payload_transfer_bytes: payload_bytes,
                    maximum_sidecar_transfer_bytes: 4 * 1024 * 1024,
                    maximum_network_bytes: payload_bytes + 4 * 1024 * 1024,
                    maximum_basis_copy_bytes: payload_bytes + 4 * 1024 * 1024,
                    maximum_output_bytes: payload_bytes + 4 * 1024 * 1024,
                },
                GenerationRepairPlanningLimits {
                    maximum_candidate_files: 2,
                    maximum_source_sidecar_bytes: 4 * 1024 * 1024,
                    maximum_network_bytes: 4 * 1024 * 1024,
                    maximum_ranges: 8,
                    maximum_differing_leaves: 8,
                    maximum_compared_nodes: 128,
                    maximum_resident_bytes: 64 * 1024 * 1024,
                    deadline_millis: 120_000,
                    ..GenerationRepairPlanningLimits::default()
                },
                &planning_memory,
            )
            .unwrap();
        assert_eq!(planning.range_count, 3);
        assert_eq!(planning.differing_leaf_count, 3);
        let ranges = planning
            .plan
            .files
            .iter()
            .find_map(|file| match &file.action {
                GenerationRepairFileAction::PatchMerkleRanges {
                    difference_report, ..
                } if file.relative_path == PAYLOAD_PATH => Some(difference_report.ranges.clone()),
                _ => None,
            })
            .unwrap();
        assert_eq!(ranges.len(), 3);
        let execution_memory = SharedMemoryBudget::new(512 * 1024 * 1024);
        let admission = target_store
            .admit_generation_repair(
                &target_basis,
                source_manifest.clone(),
                planning.plan,
                crate::generation_repair_tests::semantic_profile(),
                GenerationRepairExecutionLimits::default(),
                &execution_memory,
            )
            .unwrap();
        let execution_digest = admission.execution_plan().execution_digest.clone();
        let workspace = target_store
            .begin_generation_repair_workspace(admission)
            .unwrap();
        assert_eq!(
            workspace.progress().phase,
            GenerationRepairWorkspacePhase::Prepared
        );
        drop(workspace);
        drop(target_store);
        drop(source_store);
        assert_eq!(execution_memory.usage().used, 0);
        assert_eq!(planning_memory.usage().used, 0);
        Self {
            target,
            source,
            execution_digest,
            source_manifest,
            ranges,
            source_payload,
        }
    }

    fn instantiate(&self) -> tempfile::TempDir {
        let target = persistent_test_directory();
        copy_directory_contents(self.target.path(), target.path());
        target
    }
}

#[derive(Debug, Clone, Copy)]
struct FaultCase {
    point: RepairWorkspaceFaultPoint,
    occurrence: usize,
}

fn exit_fault_cases() -> Vec<FaultCase> {
    let mut cases = vec![
        FaultCase {
            point: RepairWorkspaceFaultPoint::MerkleBasisPayloadDurable,
            occurrence: 1,
        },
        FaultCase {
            point: RepairWorkspaceFaultPoint::MerkleSourceSidecarDurable,
            occurrence: 1,
        },
        FaultCase {
            point: RepairWorkspaceFaultPoint::MerkleFileVerified,
            occurrence: 1,
        },
    ];
    for point in [
        RepairWorkspaceFaultPoint::MerkleRangeBodyWritten,
        RepairWorkspaceFaultPoint::MerkleRangePayloadSynced,
        RepairWorkspaceFaultPoint::MerkleRangeVerified,
    ] {
        cases.extend((1..=3).map(|occurrence| FaultCase { point, occurrence }));
    }
    for point in [
        RepairWorkspaceFaultPoint::ObsoleteSlotRemoved,
        RepairWorkspaceFaultPoint::SlotRemovalDirectorySynced,
        RepairWorkspaceFaultPoint::CandidateLedgerCreated,
        RepairWorkspaceFaultPoint::CandidateLedgerWritten,
        RepairWorkspaceFaultPoint::CandidateLedgerSynced,
        RepairWorkspaceFaultPoint::CandidateDirectorySynced,
    ] {
        // Occurrences 1 and 2 enter BuildingFiles and checkpoint the leading
        // flat control member. Three through six are range 1/2/3 and the
        // Merkle file checkpoint respectively.
        cases.extend((3..=6).map(|occurrence| FaultCase { point, occurrence }));
    }
    cases
}

#[test]
fn merkle_range_execution_error_and_panic_faults_recover() {
    let template = MerkleTemplate::new();
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in RepairWorkspaceFaultPoint::MERKLE_RANGE_EXECUTION {
            let target = template.instantiate();
            let store = open_store(target.path());
            let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
            let controller = RepairWorkspaceFaultController::default();
            controller.arm(point, 1, action).unwrap();
            let mut workspace = store
                .resume_generation_repair_workspace_with_faults(
                    &template.execution_digest,
                    &memory,
                    controller.clone(),
                )
                .unwrap();
            let source = source_for_root(template.source.path());
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                loop {
                    match workspace.execute_next_file(&source) {
                        Ok(GenerationRepairExecutionStep::AllFilesDurable { .. }) => break Ok(()),
                        Ok(_) => {}
                        Err(error) => break Err(error),
                    }
                }
            }));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err(), "point={point:?}"),
                FaultAction::Panic => assert!(result.is_err(), "point={point:?}"),
                FaultAction::Exit => unreachable!(),
            }
            assert!(controller.was_triggered(), "point={point:?}");
            drop(workspace);
            drop(store);
            assert_eq!(memory.usage().used, 0);
            finish_after_fault(&template, target.path());
        }
    }
}

#[test]
fn merkle_range_execution_process_exit_matrix_recovers() {
    let template = MerkleTemplate::new();
    for case in exit_fault_cases() {
        let target = template.instantiate();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(
                "generation_store::repair_merkle_process_tests::repair_merkle_execution_exit_probe",
            )
            .env(EXIT_ROOT, target.path())
            .env(EXIT_SOURCE_ROOT, template.source.path())
            .env(
                EXIT_DIGEST,
                serde_json::to_string(&template.execution_digest).unwrap(),
            )
            .env(EXIT_POINT, serde_json::to_string(&case.point).unwrap())
            .env(EXIT_OCCURRENCE, case.occurrence.to_string())
            .status()
            .unwrap();
        assert_eq!(
            status.code(),
            Some(86),
            "point={:?} occurrence={}",
            case.point,
            case.occurrence
        );
        finish_after_fault(&template, target.path());
    }
}

#[test]
fn repair_merkle_execution_exit_probe() {
    let Some(root) = std::env::var_os(EXIT_ROOT) else {
        return;
    };
    let source_root = PathBuf::from(std::env::var_os(EXIT_SOURCE_ROOT).unwrap());
    let execution_digest: Digest =
        serde_json::from_str(&std::env::var(EXIT_DIGEST).unwrap()).unwrap();
    let point: RepairWorkspaceFaultPoint =
        serde_json::from_str(&std::env::var(EXIT_POINT).unwrap()).unwrap();
    let occurrence = std::env::var(EXIT_OCCURRENCE).unwrap().parse().unwrap();
    let store = open_store(Path::new(&root));
    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let controller = RepairWorkspaceFaultController::default();
    controller
        .arm(point, occurrence, FaultAction::Exit)
        .unwrap();
    let mut workspace = store
        .resume_generation_repair_workspace_with_faults(&execution_digest, &memory, controller)
        .unwrap();
    let source = source_for_root(&source_root);
    loop {
        match workspace.execute_next_file(&source) {
            Ok(GenerationRepairExecutionStep::AllFilesDurable { .. }) => break,
            Ok(_) => {}
            Err(error) => panic!("range exit fault did not terminate the process: {error}"),
        }
    }
    panic!("range exit fault did not terminate the process");
}

#[test]
fn merkle_recovery_rejects_more_than_one_write_ahead_range() {
    use std::io::{Seek, SeekFrom, Write};

    let template = MerkleTemplate::new();
    let target = template.instantiate();
    let store = open_store(target.path());
    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let mut workspace = store
        .resume_generation_repair_workspace(&template.execution_digest, &memory)
        .unwrap();
    let source = source_for_root(template.source.path());
    loop {
        if matches!(
            workspace.execute_next_file(&source).unwrap(),
            GenerationRepairExecutionStep::RangeCompleted(_)
        ) {
            break;
        }
    }
    let payload_path = workspace.path().join(PAYLOAD_PATH);
    let mut payload = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&payload_path)
        .unwrap();
    for range in &template.ranges[1..] {
        let start = range.first * u64::from(MINIMUM_LEAF_BYTES);
        let end =
            (range.end * u64::from(MINIMUM_LEAF_BYTES)).min(template.source_payload.len() as u64);
        payload.seek(SeekFrom::Start(start)).unwrap();
        payload
            .write_all(&template.source_payload[start as usize..end as usize])
            .unwrap();
    }
    payload.sync_all().unwrap();
    drop(payload);
    drop(workspace);
    drop(store);
    assert_eq!(memory.usage().used, 0);

    let store = open_store(target.path());
    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let error = store
        .resume_generation_repair_workspace(&template.execution_digest, &memory)
        .unwrap_err();
    assert!(!error.retryable);
    assert_eq!(memory.usage().used, 0);
}

fn finish_after_fault(template: &MerkleTemplate, root: &Path) {
    let mut store = open_store(root);
    assert_ne!(
        store.current().unwrap().unwrap().manifest,
        template.source_manifest
    );
    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let mut workspace = store
        .resume_generation_repair_workspace(&template.execution_digest, &memory)
        .unwrap();
    let completed_before = workspace.progress().completed_ranges;
    let source = source_for_root(template.source.path());
    loop {
        if matches!(
            workspace.execute_next_file(&source).unwrap(),
            GenerationRepairExecutionStep::AllFilesDurable { .. }
        ) {
            break;
        }
    }
    for call in source.calls() {
        let Some(leaves) = call.leaves else {
            continue;
        };
        let ordinal = template
            .ranges
            .iter()
            .position(|range| range == &leaves)
            .unwrap();
        assert!(ordinal as u64 >= completed_before);
    }
    let receipt = store
        .publish_generation_repair(workspace, &TestSemanticVerifier::new())
        .unwrap();
    assert_eq!(receipt.installed.manifest, template.source_manifest);
    assert_eq!(
        store.current().unwrap().unwrap().manifest,
        template.source_manifest
    );
    drop(store);
    assert_eq!(memory.usage().used, 0);
}

fn source_for_root(root: &Path) -> FileExtentSource {
    let store = open_store(root);
    let installed = store.current().unwrap().unwrap();
    drop(store);
    FileExtentSource::new(&installed)
}

fn open_store(root: &Path) -> LocalGenerationStore {
    LocalGenerationStore::open_with_integrity(root, governor(), test_config(), integrity_runtime())
        .unwrap()
}

fn stage_generation(
    store: &LocalGenerationStore,
    governor: &DeviceIoGovernor,
    config: LocalReplicationConfig,
    parent: Option<Digest>,
    receiver: ReplicationReceiverState,
    payload: &[u8],
) -> (GenerationStaging, ReplicaGenerationManifest) {
    let mut staging = store.begin_staging().unwrap();
    fs::create_dir(staging.database_path()).unwrap();
    let control = LocalReceiverControl::initialize(
        staging.path(),
        governor.clone(),
        config,
        SharedMemoryBudget::new(1024 * 1024),
        receiver.clone(),
    )
    .unwrap();
    let receiver_file = control.backup_file().unwrap();
    drop(control);
    fs::write(staging.path().join(PAYLOAD_PATH), payload).unwrap();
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
        AlgorithmKey::blake3_binary_v1(),
        MINIMUM_LEAF_BYTES,
        Vec::new(),
        u64::from(MINIMUM_LEAF_BYTES) * 2,
        4 * 1024 * 1024,
    )
    .unwrap();
    let (manifest, _) = store
        .prepare_v2_manifest(&mut staging, parent, receiver, files, policy)
        .unwrap();
    (staging, manifest)
}

fn next_state(current: &ReplicationReceiverState) -> ReplicationReceiverState {
    let mut next = current.clone();
    next.installed_head += 1;
    next.revision += 1;
    next.last_package_digest = Digest::blake3(b"merkle-range-exit-next-package");
    next.validate().unwrap();
    next
}

fn seed() -> ReplicationSeed {
    ReplicationSeed {
        lineage_id: LineageId::parse("merkle-range-exit-lineage").unwrap(),
        source_id: SourceId::parse("merkle-range-exit-source").unwrap(),
        term: 1,
        base_commit_seq: 7,
        backup_manifest_digest: Digest::blake3(b"merkle-range-exit-backup"),
    }
}

fn integrity_runtime() -> GenerationIntegrityRuntime {
    GenerationIntegrityRuntime::with_builtins(
        SharedMemoryBudget::new(128 * 1024 * 1024),
        TreeLimits::default(),
    )
    .unwrap()
}

fn governor() -> DeviceIoGovernor {
    DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap()
}

fn test_config() -> LocalReplicationConfig {
    LocalReplicationConfig {
        capacity_emergency_reserve_bytes: 0,
        ..LocalReplicationConfig::default()
    }
}

fn persistent_test_directory() -> tempfile::TempDir {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("target-test-data");
    tempfile::tempdir_in(&root)
        .or_else(|_| {
            fs::create_dir_all(&root)?;
            tempfile::tempdir_in(&root)
        })
        .unwrap()
}

fn copy_directory_contents(source: &Path, target: &Path) {
    for entry in fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let target_path = target.join(entry.file_name());
        let kind = entry.file_type().unwrap();
        if kind.is_dir() {
            fs::create_dir(&target_path).unwrap();
            copy_directory_contents(&entry.path(), &target_path);
        } else if kind.is_file() {
            fs::copy(entry.path(), target_path).unwrap();
        } else {
            panic!("Merkle range template contains a special member");
        }
    }
}

fn test_error(message: impl Into<String>) -> cognivium_common::StableError {
    crate::error("TEST_REPAIR_RANGE_SOURCE", message)
}
