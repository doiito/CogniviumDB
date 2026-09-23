use std::{
    collections::BTreeMap,
    fs,
    io::Cursor,
    path::Path,
    sync::atomic::{AtomicUsize, Ordering},
};

use cognivium_common::{Digest, SharedMemoryBudget, StableError, stream_io::FileIntegrity};
use cognivium_replication_api::{LineageId, ReplicationReceiverState, ReplicationSeed, SourceId};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

use crate::{
    FaultAction, GenerationFile, GenerationRepairExecutionLimits, GenerationRepairPlanLimits,
    GenerationRepairSemanticProfile, LocalReceiverControl, RECEIVER_CONTROL_PATH,
    RepairPublicationFaultController, RepairPublicationFaultPoint, ReplicaGenerationManifest,
    plan_generation_repair,
};

use super::*;

#[derive(Debug)]
struct TestExtentSource {
    payloads: BTreeMap<u64, Vec<u8>>,
    calls: AtomicUsize,
}

impl GenerationRepairExtentSource for TestExtentSource {
    fn open_extent(
        &self,
        request: &GenerationRepairExtentRequest,
    ) -> cognivium_common::Result<GenerationRepairExtentResponse> {
        request.validate()?;
        self.calls.fetch_add(1, Ordering::Relaxed);
        let body = self
            .payloads
            .get(&request.identity.source_file_ordinal)
            .cloned()
            .ok_or_else(|| StableError::new("TEST_SOURCE_MISSING", "test payload is absent"))?;
        Ok(GenerationRepairExtentResponse::new_logical(
            request.identity.clone(),
            request.identity.bytes,
            request.identity.member_digest()?.clone(),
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
        let payload = fs::read(request.candidate_root.join(RECEIVER_CONTROL_PATH))
            .map_err(crate::io_error)?;
        let accounted = request.memory.reserve(payload.len())?;
        drop(accounted);
        GenerationRepairSemanticReceipt::new(
            request,
            "test-publication-database-v1",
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

struct PublicationTemplate {
    root: tempfile::TempDir,
    execution_digest: Digest,
    source_manifest: ReplicaGenerationManifest,
}

impl PublicationTemplate {
    fn new() -> Self {
        let root = persistent_test_directory();
        let governor = governor();
        let config = test_config();
        let mut store =
            LocalGenerationStore::initialize(root.path(), governor.clone(), config).unwrap();
        let state = ReplicationReceiverState::from_seed(seed()).unwrap();
        let format = b"repair-publication-fault-format";
        let initial = staged_generation(&store, &governor, config, &state, format);
        let initial_manifest = manifest_for(&initial, None, state);
        let installed = store.publish(initial, &initial_manifest).unwrap();

        let source_state = next_state(
            &installed.manifest.receiver,
            b"repair-publication-fault-package",
        );
        let source_staging = staged_generation(&store, &governor, config, &source_state, format);
        let replacement = fs::read(source_staging.path().join(RECEIVER_CONTROL_PATH)).unwrap();
        let source_manifest = manifest_for(
            &source_staging,
            Some(installed.manifest.generation_digest.clone()),
            source_state,
        );
        drop(source_staging);
        let logical = plan_generation_repair(
            &installed.manifest,
            &source_manifest,
            Vec::new(),
            GenerationRepairPlanLimits {
                maximum_files: 8,
                maximum_removed_files: 8,
                maximum_ranges: 8,
                maximum_differing_leaves: 8,
                maximum_payload_transfer_bytes: 1024 * 1024,
                maximum_sidecar_transfer_bytes: 1024 * 1024,
                maximum_network_bytes: 2 * 1024 * 1024,
                maximum_basis_copy_bytes: 1024 * 1024,
                maximum_output_bytes: 1024 * 1024,
            },
        )
        .unwrap();
        let source_ordinal = logical
            .files
            .iter()
            .find(|file| file.relative_path == RECEIVER_CONTROL_PATH)
            .unwrap()
            .source_ordinal;
        let source = TestExtentSource {
            payloads: BTreeMap::from([(source_ordinal, replacement)]),
            calls: AtomicUsize::new(0),
        };
        let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
        let admission = store
            .admit_generation_repair(
                &installed,
                source_manifest.clone(),
                logical,
                crate::generation_repair_tests::semantic_profile(),
                GenerationRepairExecutionLimits::default(),
                &memory,
            )
            .unwrap();
        let execution_digest = admission.execution_plan().execution_digest.clone();
        let mut workspace = store.begin_generation_repair_workspace(admission).unwrap();
        loop {
            if matches!(
                workspace.execute_next_file(&source).unwrap(),
                GenerationRepairExecutionStep::AllFilesDurable { .. }
            ) {
                break;
            }
        }
        drop(workspace);
        drop(store);
        assert_eq!(memory.usage().used, 0);
        Self {
            root,
            execution_digest,
            source_manifest,
        }
    }

    fn instantiate(
        &self,
    ) -> (
        tempfile::TempDir,
        DeviceIoGovernor,
        LocalReplicationConfig,
        LocalGenerationStore,
        SharedMemoryBudget,
        GenerationRepairWorkspace,
    ) {
        let root = persistent_test_directory();
        copy_directory_contents(self.root.path(), root.path());
        let governor = governor();
        let config = test_config();
        let store = LocalGenerationStore::open(root.path(), governor.clone(), config).unwrap();
        let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
        let workspace = store
            .resume_generation_repair_workspace(&self.execution_digest, &memory)
            .unwrap();
        (root, governor, config, store, memory, workspace)
    }
}

#[derive(Clone, Copy)]
struct FaultCase {
    point: RepairPublicationFaultPoint,
    occurrence: usize,
    collision: bool,
}

fn fault_cases() -> Vec<FaultCase> {
    let mut cases = RepairPublicationFaultPoint::INITIAL_JOURNAL
        .into_iter()
        .chain(RepairPublicationFaultPoint::SLOT_PUBLICATION)
        .chain([
            RepairPublicationFaultPoint::ControlDirectoryRemoved,
            RepairPublicationFaultPoint::CandidateDirectorySynced,
            RepairPublicationFaultPoint::GenerationRenamed,
            RepairPublicationFaultPoint::GenerationsDirectorySynced,
            RepairPublicationFaultPoint::BeforeCurrentPublish,
            RepairPublicationFaultPoint::CurrentPublished,
        ])
        .chain(RepairPublicationFaultPoint::AUDIT_AND_RECLAMATION)
        .map(|point| FaultCase {
            point,
            occurrence: 1,
            collision: false,
        })
        .collect::<Vec<_>>();
    cases.extend(
        [
            RepairPublicationFaultPoint::CollisionCandidateRemoved,
            RepairPublicationFaultPoint::CollisionStagingDirectorySynced,
        ]
        .map(|point| FaultCase {
            point,
            occurrence: 1,
            collision: true,
        }),
    );
    // One representative slot boundary is exercised at every later phase;
    // every slot primitive itself is already included above.
    cases.extend((2..=4).map(|occurrence| FaultCase {
        point: RepairPublicationFaultPoint::CandidateSlotSynced,
        occurrence,
        collision: false,
    }));
    cases.extend((2..=3).map(|occurrence| FaultCase {
        point: RepairPublicationFaultPoint::ObsoleteSlotRemoved,
        occurrence,
        collision: false,
    }));
    cases
}

#[test]
fn repair_publication_error_fault_matrix_recovers() {
    run_in_process_fault_matrix(FaultAction::Error);
}

#[test]
fn repair_publication_panic_fault_matrix_recovers() {
    run_in_process_fault_matrix(FaultAction::Panic);
}

#[test]
fn repair_publication_process_exit_fault_matrix_recovers() {
    let template = PublicationTemplate::new();
    for case in fault_cases() {
        let (root, governor, config, store, memory, mut workspace) = template.instantiate();
        if case.collision {
            workspace
                .prepare_generation_publication(&TestSemanticVerifier::new())
                .unwrap();
            install_collision_target(&store, &workspace, &template.source_manifest);
        }
        drop(workspace);
        drop(store);
        assert_eq!(memory.usage().used, 0);

        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("generation_store::repair_publication_tests::repair_publication_exit_probe")
            .env("COGNIVIUM_REPAIR_PUBLICATION_EXIT_ROOT", root.path())
            .env(
                "COGNIVIUM_REPAIR_PUBLICATION_EXIT_POINT",
                serde_json::to_string(&case.point).unwrap(),
            )
            .env(
                "COGNIVIUM_REPAIR_PUBLICATION_EXIT_OCCURRENCE",
                case.occurrence.to_string(),
            )
            .status()
            .unwrap();
        assert_eq!(
            status.code(),
            Some(86),
            "point={:?} occurrence={}",
            case.point,
            case.occurrence
        );
        finish_after_fault(
            root.path(),
            &governor,
            config,
            &template.execution_digest,
            &template.source_manifest,
        );
    }
}

#[test]
fn repair_publication_exit_probe() {
    let Some(root) = std::env::var_os("COGNIVIUM_REPAIR_PUBLICATION_EXIT_ROOT") else {
        return;
    };
    let point: RepairPublicationFaultPoint =
        serde_json::from_str(&std::env::var("COGNIVIUM_REPAIR_PUBLICATION_EXIT_POINT").unwrap())
            .unwrap();
    let occurrence = std::env::var("COGNIVIUM_REPAIR_PUBLICATION_EXIT_OCCURRENCE")
        .unwrap()
        .parse()
        .unwrap();
    let governor = governor();
    let config = test_config();
    let mut store = LocalGenerationStore::open(Path::new(&root), governor, config).unwrap();
    let entries = read_directory(&store.staging, &store.governor, store.context).unwrap();
    let execution_digest = entries
        .iter()
        .find_map(|(name, _, _)| {
            super::repair_publish_journal::execution_digest_from_workspace_name(name)
        })
        .unwrap();
    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let workspace = store
        .resume_generation_repair_workspace(&execution_digest, &memory)
        .unwrap();
    let controller = RepairPublicationFaultController::default();
    controller
        .arm(point, occurrence, FaultAction::Exit)
        .unwrap();
    let result = store.publish_generation_repair_with_faults(
        workspace,
        &TestSemanticVerifier::new(),
        controller,
    );
    panic!("exit fault did not terminate the process: {result:?}");
}

#[test]
fn repair_publication_rejects_phase_gap_and_conflicting_collision() {
    let template = PublicationTemplate::new();
    {
        let (root, governor, config, store, _memory, mut workspace) = template.instantiate();
        workspace
            .prepare_generation_publication(&TestSemanticVerifier::new())
            .unwrap();
        let candidate = workspace.path().to_path_buf();
        let final_path = store
            .generations
            .join(template.source_manifest.generation_name().unwrap());
        fs::remove_dir_all(candidate.join(super::repair_workspace::CONTROL_DIRECTORY)).unwrap();
        fs::File::open(&candidate).unwrap().sync_all().unwrap();
        fs::rename(&candidate, &final_path).unwrap();
        fs::File::open(&store.generations)
            .unwrap()
            .sync_all()
            .unwrap();
        drop(workspace);
        drop(store);
        let error = LocalGenerationStore::open(root.path(), governor, config).unwrap_err();
        assert_eq!(error.code, "REPLICA_REPAIR_PUBLICATION_JOURNAL_CONFLICT");
        assert!(final_path.is_dir());
    }
    {
        let (root, governor, config, store, _memory, mut workspace) = template.instantiate();
        workspace
            .prepare_generation_publication(&TestSemanticVerifier::new())
            .unwrap();
        install_collision_target(&store, &workspace, &template.source_manifest);
        let final_path = store
            .generations
            .join(template.source_manifest.generation_name().unwrap());
        let manifest_path = final_path.join(GENERATION_FILE);
        let mut manifest = fs::read(&manifest_path).unwrap();
        manifest[0] ^= 1;
        fs::write(&manifest_path, manifest).unwrap();
        fs::File::open(&manifest_path).unwrap().sync_all().unwrap();
        drop(workspace);
        drop(store);
        let error = LocalGenerationStore::open(root.path(), governor, config).unwrap_err();
        assert_eq!(error.code, "REPLICA_REPAIR_PUBLICATION_JOURNAL_INVALID");
        assert!(final_path.is_dir());
    }
}

#[test]
fn repair_publication_collision_payload_corruption_never_switches_current() {
    let template = PublicationTemplate::new();
    let (root, governor, config, store, memory, mut workspace) = template.instantiate();
    workspace
        .prepare_generation_publication(&TestSemanticVerifier::new())
        .unwrap();
    install_collision_target(&store, &workspace, &template.source_manifest);
    let final_path = store
        .generations
        .join(template.source_manifest.generation_name().unwrap());
    let payload_path = final_path.join("database/FORMAT");
    let mut payload = fs::read(&payload_path).unwrap();
    payload[0] ^= 1;
    fs::write(&payload_path, payload).unwrap();
    fs::File::open(&payload_path).unwrap().sync_all().unwrap();
    drop(workspace);
    drop(store);
    assert_eq!(memory.usage().used, 0);

    let mut reopened = LocalGenerationStore::open(root.path(), governor.clone(), config).unwrap();
    let old = reopened.current().unwrap().unwrap().manifest;
    let recovery_memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    assert!(
        reopened
            .recover_generation_repair_publication(
                &template.execution_digest,
                &TestSemanticVerifier::new(),
                &recovery_memory,
            )
            .is_err()
    );
    assert_eq!(
        reopened.current().unwrap_err().code,
        "REPLICA_REOPEN_REQUIRED"
    );
    drop(reopened);
    let reopened = LocalGenerationStore::open(root.path(), governor, config).unwrap();
    assert_eq!(reopened.current().unwrap().unwrap().manifest, old);
    assert!(final_path.is_dir());
    assert_eq!(recovery_memory.usage().used, 0);
}

#[test]
fn retired_journal_with_unknown_member_fails_without_deletion() {
    let template = PublicationTemplate::new();
    let (root, governor, config, mut store, memory, workspace) = template.instantiate();
    let controller = RepairPublicationFaultController::default();
    controller
        .arm(
            RepairPublicationFaultPoint::JournalRetired,
            1,
            FaultAction::Error,
        )
        .unwrap();
    assert!(
        store
            .publish_generation_repair_with_faults(
                workspace,
                &TestSemanticVerifier::new(),
                controller,
            )
            .is_err()
    );
    drop(store);
    assert_eq!(memory.usage().used, 0);
    let retired = fs::read_dir(root.path().join(STAGING_DIRECTORY))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(super::repair_publish_audit::is_retired_journal_name)
        })
        .unwrap();
    let unknown = retired.join("UNKNOWN");
    fs::write(&unknown, b"must-not-delete").unwrap();
    fs::File::open(&unknown).unwrap().sync_all().unwrap();
    fs::File::open(&retired).unwrap().sync_all().unwrap();

    let error = LocalGenerationStore::open(root.path(), governor, config).unwrap_err();
    assert_eq!(error.code, "REPLICA_REPAIR_PUBLICATION_AUDIT_LIMIT");
    assert_eq!(fs::read(unknown).unwrap(), b"must-not-delete");
}

#[test]
fn audit_corruption_fails_closed_without_removing_visible_generation() {
    let template = PublicationTemplate::new();
    let (root, governor, config, mut store, memory, workspace) = template.instantiate();
    store
        .publish_generation_repair(workspace, &TestSemanticVerifier::new())
        .unwrap();
    drop(store);
    assert_eq!(memory.usage().used, 0);
    let audit = root
        .path()
        .join(super::repair_publish_audit::REPAIR_AUDIT_FILE);
    let mut bytes = fs::read(&audit).unwrap();
    bytes.push(b'\n');
    fs::write(&audit, bytes).unwrap();
    fs::File::open(&audit).unwrap().sync_all().unwrap();

    let error = LocalGenerationStore::open(root.path(), governor, config).unwrap_err();
    assert_eq!(error.code, "REPLICA_REPAIR_PUBLICATION_AUDIT_INVALID");
    assert!(
        root.path()
            .join(GENERATIONS_DIRECTORY)
            .join(template.source_manifest.generation_name().unwrap())
            .is_dir()
    );
}

#[test]
fn legacy_terminal_journal_is_reclaimed_after_current_advances_to_descendant() {
    let template = PublicationTemplate::new();
    let (root, governor, config, mut store, memory, workspace) = template.instantiate();
    let controller = RepairPublicationFaultController::default();
    controller
        .arm(
            RepairPublicationFaultPoint::AuditNextCreated,
            1,
            FaultAction::Error,
        )
        .unwrap();
    assert!(
        store
            .publish_generation_repair_with_faults(
                workspace,
                &TestSemanticVerifier::new(),
                controller,
            )
            .is_err()
    );
    drop(store);
    assert_eq!(memory.usage().used, 0);

    let journal = root.path().join(STAGING_DIRECTORY).join(format!(
        "{}{}",
        super::repair_publish_journal::REPAIR_PUBLICATION_PREFIX,
        template.execution_digest.value
    ));
    let held_root = persistent_test_directory();
    let held = held_root.path().join("terminal-journal");
    fs::rename(&journal, &held).unwrap();
    fs::File::open(root.path().join(STAGING_DIRECTORY))
        .unwrap()
        .sync_all()
        .unwrap();

    let mut store = LocalGenerationStore::open(root.path(), governor.clone(), config).unwrap();
    let current = store.current().unwrap().unwrap();
    assert_eq!(current.manifest, template.source_manifest);
    let state = next_state(&current.manifest.receiver, b"post-repair-descendant");
    let staging = staged_generation(
        &store,
        &governor,
        config,
        &state,
        b"repair-publication-fault-format",
    );
    let descendant = manifest_for(
        &staging,
        Some(current.manifest.generation_digest.clone()),
        state,
    );
    store.publish(staging, &descendant).unwrap();
    drop(store);

    fs::rename(&held, &journal).unwrap();
    fs::File::open(root.path().join(STAGING_DIRECTORY))
        .unwrap()
        .sync_all()
        .unwrap();
    let reopened = LocalGenerationStore::open(root.path(), governor, config).unwrap();
    assert_eq!(reopened.current().unwrap().unwrap().manifest, descendant);
    assert!(!journal.exists());
    let audit = super::repair_publish_audit::read(&reopened)
        .unwrap()
        .unwrap();
    assert_eq!(audit.execution_digest(), &template.execution_digest);
}

fn run_in_process_fault_matrix(action: FaultAction) {
    let template = PublicationTemplate::new();
    for case in fault_cases() {
        let (root, governor, config, mut store, memory, mut workspace) = template.instantiate();
        if case.collision {
            workspace
                .prepare_generation_publication(&TestSemanticVerifier::new())
                .unwrap();
            install_collision_target(&store, &workspace, &template.source_manifest);
        }
        let controller = RepairPublicationFaultController::default();
        controller.arm(case.point, case.occurrence, action).unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            store.publish_generation_repair_with_faults(
                workspace,
                &TestSemanticVerifier::new(),
                controller.clone(),
            )
        }));
        match action {
            FaultAction::Error => assert!(
                result.unwrap().is_err(),
                "point={:?} occurrence={}",
                case.point,
                case.occurrence
            ),
            FaultAction::Panic => assert!(
                result.is_err(),
                "point={:?} occurrence={}",
                case.point,
                case.occurrence
            ),
            FaultAction::Exit => unreachable!(),
        }
        assert!(
            controller.was_triggered(),
            "point={:?} occurrence={}",
            case.point,
            case.occurrence
        );
        assert_eq!(
            store.current().unwrap_err().code,
            "REPLICA_REOPEN_REQUIRED",
            "point={:?} occurrence={}",
            case.point,
            case.occurrence
        );
        drop(store);
        assert_eq!(memory.usage().used, 0);
        finish_after_fault(
            root.path(),
            &governor,
            config,
            &template.execution_digest,
            &template.source_manifest,
        );
    }
}

fn finish_after_fault(
    root: &Path,
    governor: &DeviceIoGovernor,
    config: LocalReplicationConfig,
    execution_digest: &Digest,
    source_manifest: &ReplicaGenerationManifest,
) {
    let mut store = LocalGenerationStore::open(root, governor.clone(), config).unwrap();
    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let journal = store.staging.join(format!(
        "{}{}",
        super::repair_publish_journal::REPAIR_PUBLICATION_PREFIX,
        execution_digest.value
    ));
    let audited = super::repair_publish_audit::read(&store)
        .unwrap()
        .is_some_and(|audit| audit.execution_digest() == execution_digest);
    let receipt = if journal.is_dir() || audited {
        store
            .recover_generation_repair_publication(
                execution_digest,
                &TestSemanticVerifier::new(),
                &memory,
            )
            .unwrap()
    } else {
        let workspace = store
            .resume_generation_repair_workspace(execution_digest, &memory)
            .unwrap();
        store
            .publish_generation_repair(workspace, &TestSemanticVerifier::new())
            .unwrap()
    };
    assert_eq!(&receipt.installed.manifest, source_manifest);
    assert_eq!(store.current().unwrap().unwrap().manifest, *source_manifest);
    let again = store
        .recover_generation_repair_publication(
            execution_digest,
            &TestSemanticVerifier::new(),
            &memory,
        )
        .unwrap();
    assert_eq!(again.installed, receipt.installed);
    assert_eq!(
        again.publication_journal_sequence,
        receipt.publication_journal_sequence
    );
    assert_eq!(
        again.publication_audit_digest,
        receipt.publication_audit_digest
    );
    assert_eq!(
        again.publication_audit_sequence,
        receipt.publication_audit_sequence
    );
    assert!(!journal.exists());
    assert!(
        root.join(super::repair_publish_audit::REPAIR_AUDIT_FILE)
            .is_file()
    );
    assert_eq!(memory.usage().used, 0);
}

fn install_collision_target(
    store: &LocalGenerationStore,
    workspace: &GenerationRepairWorkspace,
    source: &ReplicaGenerationManifest,
) {
    let final_path = store.generations.join(source.generation_name().unwrap());
    fs::create_dir(&final_path).unwrap();
    fs::create_dir(final_path.join("database")).unwrap();
    for relative in [RECEIVER_CONTROL_PATH, "database/FORMAT", GENERATION_FILE] {
        let target = final_path.join(relative);
        fs::copy(workspace.path().join(relative), &target).unwrap();
        fs::File::open(target).unwrap().sync_all().unwrap();
    }
    fs::File::open(final_path.join("database"))
        .unwrap()
        .sync_all()
        .unwrap();
    fs::File::open(&final_path).unwrap().sync_all().unwrap();
    fs::File::open(&store.generations)
        .unwrap()
        .sync_all()
        .unwrap();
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
            panic!("test template contains a special member");
        }
    }
}

fn staged_generation(
    store: &LocalGenerationStore,
    governor: &DeviceIoGovernor,
    config: LocalReplicationConfig,
    state: &ReplicationReceiverState,
    format: &[u8],
) -> GenerationStaging {
    let staging = store.begin_staging().unwrap();
    fs::create_dir(staging.database_path()).unwrap();
    LocalReceiverControl::initialize(
        staging.path(),
        governor.clone(),
        config,
        SharedMemoryBudget::new(1024 * 1024),
        state.clone(),
    )
    .unwrap();
    fs::write(staging.database_path().join("FORMAT"), format).unwrap();
    staging
}

fn manifest_for(
    staging: &GenerationStaging,
    parent: Option<Digest>,
    state: ReplicationReceiverState,
) -> ReplicaGenerationManifest {
    let files = [RECEIVER_CONTROL_PATH, "database/FORMAT"]
        .into_iter()
        .map(|relative| {
            let bytes = fs::read(staging.path().join(relative)).unwrap();
            GenerationFile::new(
                relative,
                FileIntegrity {
                    bytes: bytes.len() as u64,
                    digest: Digest::blake3(&bytes),
                },
            )
            .unwrap()
        })
        .collect();
    ReplicaGenerationManifest::new(parent, state, files).unwrap()
}

fn next_state(current: &ReplicationReceiverState, package: &[u8]) -> ReplicationReceiverState {
    let mut next = current.clone();
    next.installed_head += 1;
    next.last_package_digest = Digest::blake3(package);
    next.revision += 1;
    next.validate().unwrap();
    next
}

fn seed() -> ReplicationSeed {
    ReplicationSeed {
        lineage_id: LineageId::parse("repair-publication-fault-lineage").unwrap(),
        source_id: SourceId::parse("repair-publication-fault-source").unwrap(),
        term: 1,
        base_commit_seq: 10,
        backup_manifest_digest: Digest::blake3(b"repair-publication-fault-seed"),
    }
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
