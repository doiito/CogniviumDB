use std::{io::Read, time::Duration};

use cognivium_integrity_tree::{AlgorithmKey, LeafRange, MINIMUM_LEAF_BYTES, TreeLimits};

use crate::{
    GenerationBuildFile, GenerationIntegrityPolicy, GenerationIntegrityRuntime,
    GenerationRepairFileIdentity, integrity_sidecar_path,
};

use super::*;

fn source_identity(manifest: &ReplicaGenerationManifest) -> GenerationRepairExtentSourceIdentity {
    GenerationRepairExtentSourceIdentity::new(
        Digest::blake3(b"local-repair-execution"),
        manifest.generation_digest.clone(),
        manifest.receiver_state_digest.clone(),
    )
    .unwrap()
}

fn source(
    root: &Path,
    installed: &InstalledGeneration,
    governor: DeviceIoGovernor,
    config: LocalReplicationConfig,
) -> LocalGenerationRepairExtentSource {
    LocalGenerationRepairExtentSource::new(
        root,
        installed.path.file_name().unwrap().to_str().unwrap(),
        source_identity(&installed.manifest),
        governor,
        config,
    )
    .unwrap()
}

fn whole_request(
    installed: &InstalledGeneration,
    ordinal: usize,
    member: GenerationRepairExtentMember,
) -> GenerationRepairExtentRequest {
    let file = &installed.manifest.files[ordinal];
    GenerationRepairExtentRequest::new(
        GenerationRepairExtentIdentity::whole(
            source_identity(&installed.manifest),
            ordinal as u64,
            file.relative_path.clone(),
            GenerationRepairFileIdentity::from_file(file),
            member,
        )
        .unwrap(),
        Deadline::after(Duration::from_secs(30)),
        GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES,
    )
    .unwrap()
}

fn flat_fixture() -> (
    tempfile::TempDir,
    InstalledGeneration,
    DeviceIoGovernor,
    LocalReplicationConfig,
) {
    let directory = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(directory.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let staging = staged_generation(&store, &governor, config, &state, b"local-extent-format");
    let manifest = manifest_for(&staging, None, state);
    let installed = store.publish(staging, &manifest).unwrap();
    drop(store);
    (directory, installed, governor, config)
}

#[test]
fn local_flat_extent_is_exact_and_pins_against_reclamation() {
    let (directory, installed, governor, config) = flat_fixture();
    let ordinal = installed
        .manifest
        .files
        .iter()
        .position(|file| file.relative_path == "database/FORMAT")
        .unwrap();
    let source = source(directory.path(), &installed, governor.clone(), config);
    let request = whole_request(&installed, ordinal, GenerationRepairExtentMember::Payload);
    let response = source.open_extent(&request).unwrap();
    let mut reader = response.into_validated(&request).unwrap().into_reader();
    assert_eq!(
        LocalGenerationStore::open(directory.path(), governor.clone(), config)
            .unwrap_err()
            .code,
        "REPLICA_ALREADY_OPEN"
    );
    let mut body = Vec::new();
    reader.read_to_end(&mut body).unwrap();
    assert_eq!(body, b"local-extent-format");
    assert_eq!(reader.read(&mut [0_u8; 1]).unwrap(), 0);
    drop(reader);
    assert!(LocalGenerationStore::open(directory.path(), governor, config).is_ok());
}

#[test]
fn batch_session_amortizes_metadata_and_reader_outlives_session_pin() {
    let (directory, installed, governor, config) = flat_fixture();
    let ordinal = installed
        .manifest
        .files
        .iter()
        .position(|file| file.relative_path == "database/FORMAT")
        .unwrap();
    let request = whole_request(&installed, ordinal, GenerationRepairExtentMember::Payload);
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let observe = || {
        governor
            .observe_read_operation(
                &memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 4 * 1024 * 1024,
                    maximum_metadata_operations: 10_000,
                },
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap()
    };
    let (observed, observer) = observe();
    let standalone = source(directory.path(), &installed, observed.clone(), config);
    for _ in 0..3 {
        let mut body = Vec::new();
        standalone
            .open_extent(&request)
            .unwrap()
            .into_validated(&request)
            .unwrap()
            .into_reader()
            .read_to_end(&mut body)
            .unwrap();
        assert_eq!(body, b"local-extent-format");
    }
    drop(standalone);
    drop(observed);
    let standalone_metadata = observer.seal().unwrap().metadata_operations;

    let (observed, observer) = observe();
    let batched = source(directory.path(), &installed, observed.clone(), config);
    let session = batched
        .begin_session(Deadline::after(Duration::from_secs(30)))
        .unwrap();
    for _ in 0..2 {
        let mut body = Vec::new();
        session
            .open_extent(&request)
            .unwrap()
            .into_validated(&request)
            .unwrap()
            .into_reader()
            .read_to_end(&mut body)
            .unwrap();
        assert_eq!(body, b"local-extent-format");
    }
    let mut reader = session
        .open_extent(&request)
        .unwrap()
        .into_validated(&request)
        .unwrap()
        .into_reader();
    drop(session);
    assert_eq!(
        LocalGenerationStore::open(directory.path(), governor.clone(), config)
            .unwrap_err()
            .code,
        "REPLICA_ALREADY_OPEN"
    );
    let mut body = Vec::new();
    reader.read_to_end(&mut body).unwrap();
    assert_eq!(body, b"local-extent-format");
    assert!(LocalGenerationStore::open(directory.path(), governor, config).is_ok());
    drop(reader);
    drop(batched);
    drop(observed);
    let batched_metadata = observer.seal().unwrap().metadata_operations;
    eprintln!(
        "repair extent metadata operations: standalone={standalone_metadata}, batched={batched_metadata}"
    );
    assert!(
        batched_metadata < standalone_metadata,
        "batch metadata {batched_metadata} must be below standalone {standalone_metadata}"
    );
}

#[test]
fn local_extent_rejects_wrong_identity_before_io_and_detects_mutation() {
    let (directory, installed, governor, config) = flat_fixture();
    let ordinal = installed
        .manifest
        .files
        .iter()
        .position(|file| file.relative_path == "database/FORMAT")
        .unwrap();
    let request = whole_request(&installed, ordinal, GenerationRepairExtentMember::Payload);
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let (observed, observer) = governor
        .observe_read_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1024 * 1024,
                maximum_metadata_operations: 1024,
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let observed_source = source(directory.path(), &installed, observed.clone(), config);
    let mut wrong = request.clone();
    wrong.identity.source.execution_digest = Digest::blake3(b"other-execution");
    wrong.identity.request_digest = wrong.identity.canonical_digest();
    assert_eq!(
        observed_source.open_extent(&wrong).unwrap_err().code,
        "REPLICA_REPAIR_SOURCE_CONFLICT"
    );
    assert_eq!(
        observed_source
            .begin_session(Deadline::after(Duration::ZERO))
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    drop(observed_source);
    drop(observed);
    assert_eq!(observer.seal().unwrap().metadata_operations, 0);

    let (tight, observer) = governor
        .observe_read_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1024,
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let tight_source = source(directory.path(), &installed, tight.clone(), config);
    assert_eq!(
        tight_source.open_extent(&request).unwrap_err().code,
        "IO_OPERATION_LIMIT"
    );
    drop(tight_source);
    drop(tight);
    let receipt = observer.seal().unwrap();
    assert!(receipt.admitted_data_bytes <= 1);
    assert_eq!(receipt.completed_write_bytes, 0);

    let source = source(directory.path(), &installed, governor, config);
    let mut wrong_ordinal = request.clone();
    wrong_ordinal.identity.source_file_ordinal = installed.manifest.files.len() as u64;
    wrong_ordinal.identity.request_digest = wrong_ordinal.identity.canonical_digest();
    assert_eq!(
        source.open_extent(&wrong_ordinal).unwrap_err().code,
        "REPLICA_REPAIR_SOURCE_INVALID"
    );
    let mut wrong_path = request.clone();
    wrong_path.identity.relative_path = "database/OTHER".into();
    wrong_path.identity.request_digest = wrong_path.identity.canonical_digest();
    assert!(source.open_extent(&wrong_path).is_err());
    let response = source.open_extent(&request).unwrap();
    let target = installed.path.join("database/FORMAT");
    fs::write(target, b"tampered-extent!!!!").unwrap();
    let mut reader = response.into_validated(&request).unwrap().into_reader();
    assert!(reader.read_to_end(&mut Vec::new()).is_err());
    assert!(reader.read(&mut [0_u8; 1]).is_err());
}

#[test]
fn local_merkle_range_and_sidecar_stream_without_collecting_source() {
    let directory = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let runtime = GenerationIntegrityRuntime::with_builtins(
        SharedMemoryBudget::new(16 * 1024 * 1024),
        TreeLimits::default(),
    )
    .unwrap();
    let mut store = LocalGenerationStore::initialize_with_integrity(
        directory.path(),
        governor.clone(),
        config,
        runtime,
    )
    .unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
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
    let payload = vec![0x5a; MINIMUM_LEAF_BYTES as usize * 2 + 17];
    fs::write(staging.database_path().join("PAYLOAD"), &payload).unwrap();
    let files = vec![
        GenerationBuildFile::new(
            RECEIVER_CONTROL_PATH,
            receiver_file.integrity.bytes,
            Some(receiver_file.integrity.digest),
        )
        .unwrap(),
        GenerationBuildFile::new("database/PAYLOAD", payload.len() as u64, None).unwrap(),
    ];
    let policy = GenerationIntegrityPolicy::merkle_v1(
        AlgorithmKey::blake3_binary_v1(),
        MINIMUM_LEAF_BYTES,
        Vec::new(),
        1,
        u64::MAX,
    )
    .unwrap();
    let (manifest, _) = store
        .prepare_v2_manifest(&mut staging, None, state, files, policy)
        .unwrap();
    let installed = store.publish(staging, &manifest).unwrap();
    drop(store);
    let ordinal = installed
        .manifest
        .files
        .iter()
        .position(|file| file.relative_path == "database/PAYLOAD")
        .unwrap();
    let local_source = source(directory.path(), &installed, governor.clone(), config);

    let sidecar = whole_request(&installed, ordinal, GenerationRepairExtentMember::Sidecar);
    let response = local_source.open_extent(&sidecar).unwrap();
    let mut body = Vec::new();
    response
        .into_validated(&sidecar)
        .unwrap()
        .into_reader()
        .read_to_end(&mut body)
        .unwrap();
    assert_eq!(
        body,
        fs::read(installed.path.join(integrity_sidecar_path(ordinal as u64))).unwrap()
    );

    let range = GenerationRepairExtentRequest::new(
        GenerationRepairExtentIdentity::merkle_range(
            source_identity(&installed.manifest),
            ordinal as u64,
            "database/PAYLOAD",
            GenerationRepairFileIdentity::from_file(&installed.manifest.files[ordinal]),
            LeafRange { first: 1, end: 2 },
        )
        .unwrap(),
        Deadline::after(Duration::from_secs(30)),
        GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES,
    )
    .unwrap();
    let response = local_source.open_extent(&range).unwrap();
    let mut body = Vec::new();
    response
        .into_validated(&range)
        .unwrap()
        .into_reader()
        .read_to_end(&mut body)
        .unwrap();
    assert_eq!(
        body,
        payload[MINIMUM_LEAF_BYTES as usize..MINIMUM_LEAF_BYTES as usize * 2]
    );

    let memory = SharedMemoryBudget::new(1024 * 1024);
    let (observed, observer) = governor
        .observe_read_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1024 * 1024,
                maximum_metadata_operations: 1024,
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let observed_source = source(directory.path(), &installed, observed.clone(), config);
    let response = observed_source.open_extent(&range).unwrap();
    response
        .into_validated(&range)
        .unwrap()
        .into_reader()
        .read_to_end(&mut Vec::new())
        .unwrap();
    drop(observed_source);
    drop(observed);
    let receipt = observer.seal().unwrap();
    assert!(receipt.completed_read_bytes >= u64::from(MINIMUM_LEAF_BYTES) * 2);
    assert_eq!(receipt.completed_write_bytes, 0);
}

#[test]
fn local_source_drives_durable_repair_workspace_file_execution() {
    let source_root = persistent_test_directory();
    let target_root = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let mut source_store =
        LocalGenerationStore::initialize(source_root.path(), governor.clone(), config).unwrap();
    let source_basis = staged_generation(&source_store, &governor, config, &state, b"basis");
    let basis_manifest = manifest_for(&source_basis, None, state.clone());
    source_store.publish(source_basis, &basis_manifest).unwrap();
    let next = next_state(&state, b"local-extent-source-package");
    let source_staging = staged_generation(&source_store, &governor, config, &next, b"basis");
    let source_manifest = manifest_for(
        &source_staging,
        Some(basis_manifest.generation_digest.clone()),
        next,
    );
    let source_installed = source_store
        .publish(source_staging, &source_manifest)
        .unwrap();
    drop(source_store);

    let mut target_store =
        LocalGenerationStore::initialize(target_root.path(), governor.clone(), config).unwrap();
    let target_basis = staged_generation(&target_store, &governor, config, &state, b"basis");
    let target_manifest = manifest_for(&target_basis, None, state);
    assert_eq!(target_manifest, basis_manifest);
    let installed = target_store
        .publish(target_basis, &target_manifest)
        .unwrap();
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
    let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = target_store
        .admit_generation_repair(
            &installed,
            source_manifest.clone(),
            logical,
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
            &parent,
        )
        .unwrap();
    let mut workspace = target_store
        .begin_generation_repair_workspace(admission)
        .unwrap();
    let identity = GenerationRepairExtentSourceIdentity::new(
        workspace.execution_plan().execution_digest.clone(),
        source_manifest.generation_digest.clone(),
        source_manifest.receiver_state_digest.clone(),
    )
    .unwrap();
    let source = LocalGenerationRepairExtentSource::new(
        source_root.path(),
        source_installed.manifest.generation_name().unwrap(),
        identity,
        governor,
        config,
    )
    .unwrap()
    .begin_session(Deadline::after(Duration::from_secs(30)))
    .unwrap();
    loop {
        if matches!(
            workspace.execute_next_file(&source).unwrap(),
            GenerationRepairExecutionStep::AllFilesDurable { .. }
        ) {
            break;
        }
    }
    workspace.verify_current_attempt_coverage().unwrap();
    for member in &source_manifest.files {
        assert_eq!(
            fs::read(workspace.path().join(&member.relative_path)).unwrap(),
            fs::read(source_installed.path.join(&member.relative_path)).unwrap()
        );
    }
}
