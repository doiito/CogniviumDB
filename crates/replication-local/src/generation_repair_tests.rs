use std::io::Cursor;

use cognivium_common::{Digest, SharedMemoryBudget, stream_io::FileIntegrity};
use cognivium_integrity_tree::{
    AlgorithmKey, MINIMUM_LEAF_BYTES, TreeBuildPlan, TreeConfiguration, TreeDifferenceLimits,
    TreeEnvelope, TreeIndex, TreeLimits, build_tree,
};
use cognivium_replication_api::{LineageId, ReplicationReceiverState, ReplicationSeed, SourceId};

use super::*;

pub(crate) struct Fixture {
    pub(crate) basis: ReplicaGenerationManifest,
    pub(crate) source: ReplicaGenerationManifest,
    pub(crate) differences: Vec<GenerationRepairDifference>,
    pub(crate) limits: GenerationRepairPlanLimits,
}

fn bytes(leaves: usize, salt: u8) -> Vec<u8> {
    let length = leaves * MINIMUM_LEAF_BYTES as usize;
    (0..length)
        .map(|ordinal| {
            let value = ordinal as u64;
            (value
                .wrapping_mul(0x9e37_79b9_7f4a_7c15)
                .rotate_left((ordinal % 63) as u32) as u8)
                ^ salt
        })
        .collect()
}

fn tree(payload: &[u8]) -> (TreeEnvelope, Vec<u8>) {
    let registry = cognivium_integrity_tree::IntegrityTreeRegistry::with_builtins();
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
    let receipt = build_tree(&mut Cursor::new(payload), &mut sidecar, &plan, &registry).unwrap();
    (receipt.envelope, sidecar)
}

fn difference(
    path: &str,
    left: &(TreeEnvelope, Vec<u8>),
    right: &(TreeEnvelope, Vec<u8>),
) -> GenerationRepairDifference {
    let registry = cognivium_integrity_tree::IntegrityTreeRegistry::with_builtins();
    let left_index = TreeIndex::open(
        &mut Cursor::new(&left.1),
        left.0.clone(),
        &registry,
        TreeLimits::default(),
    )
    .unwrap();
    let right_index = TreeIndex::open(
        &mut Cursor::new(&right.1),
        right.0.clone(),
        &registry,
        TreeLimits::default(),
    )
    .unwrap();
    GenerationRepairDifference {
        relative_path: path.to_owned(),
        report: left_index
            .difference_report(
                &right_index,
                TreeDifferenceLimits {
                    maximum_ranges: 32,
                    maximum_compared_nodes: 1_000,
                },
            )
            .unwrap(),
    }
}

fn flat(path: &str, value: &[u8]) -> GenerationFile {
    GenerationFile::new(
        path,
        FileIntegrity {
            bytes: value.len() as u64,
            digest: Digest::blake3(value),
        },
    )
    .unwrap()
}

fn receiver() -> ReplicationReceiverState {
    ReplicationReceiverState::from_seed(ReplicationSeed {
        lineage_id: LineageId::parse("repair-lineage").unwrap(),
        source_id: SourceId::parse("repair-source").unwrap(),
        term: 7,
        base_commit_seq: 100,
        backup_manifest_digest: Digest::blake3(b"repair-backup"),
    })
    .unwrap()
}

pub(crate) fn fixture() -> Fixture {
    let patch_left_payload = bytes(5, 0x11);
    let mut patch_right_payload = patch_left_payload.clone();
    patch_right_payload[2 * MINIMUM_LEAF_BYTES as usize + 31] ^= 0x80;
    let patch_left = tree(&patch_left_payload);
    let patch_right = tree(&patch_right_payload);

    let dense_left_payload = bytes(2, 0x22);
    let mut dense_right_payload = dense_left_payload.clone();
    dense_right_payload[17] ^= 0x40;
    dense_right_payload[MINIMUM_LEAF_BYTES as usize + 19] ^= 0x20;
    let dense_left = tree(&dense_left_payload);
    let dense_right = tree(&dense_right_payload);

    let reused = flat("database/reused.bin", b"reused");
    let mut basis_receiver = receiver();
    let basis = ReplicaGenerationManifest::new_v2(
        None,
        basis_receiver.clone(),
        vec![
            flat(RECEIVER_CONTROL_PATH, b"receiver-old"),
            GenerationFile::new_merkle("database/dense.bin", dense_left.0.clone()).unwrap(),
            flat("database/flat.bin", b"flat-old"),
            GenerationFile::new_merkle("database/patch.bin", patch_left.0.clone()).unwrap(),
            flat("database/removed.bin", b"removed"),
            reused.clone(),
        ],
    )
    .unwrap();

    basis_receiver.installed_head += 1;
    basis_receiver.revision += 1;
    basis_receiver.last_package_digest = Digest::blake3(b"repair-next-package");
    let source = ReplicaGenerationManifest::new_v2(
        Some(basis.generation_digest.clone()),
        basis_receiver,
        vec![
            flat(RECEIVER_CONTROL_PATH, b"receiver-new"),
            flat("database/added.bin", b"added"),
            GenerationFile::new_merkle("database/dense.bin", dense_right.0.clone()).unwrap(),
            flat("database/flat.bin", b"flat-new"),
            GenerationFile::new_merkle("database/patch.bin", patch_right.0.clone()).unwrap(),
            reused,
        ],
    )
    .unwrap();

    Fixture {
        basis,
        source,
        differences: vec![
            difference("database/patch.bin", &patch_left, &patch_right),
            difference("database/dense.bin", &dense_left, &dense_right),
        ],
        limits: GenerationRepairPlanLimits {
            maximum_files: 32,
            maximum_removed_files: 32,
            maximum_ranges: 32,
            maximum_differing_leaves: 128,
            maximum_payload_transfer_bytes: 16 * 1024 * 1024,
            maximum_sidecar_transfer_bytes: 16 * 1024 * 1024,
            maximum_network_bytes: 32 * 1024 * 1024,
            maximum_basis_copy_bytes: 32 * 1024 * 1024,
            maximum_output_bytes: 64 * 1024 * 1024,
        },
    }
}

#[test]
fn plan_classifies_complete_generation_and_binds_a_fixed_digest() {
    let fixture = fixture();
    let plan = plan_generation_repair(
        &fixture.basis,
        &fixture.source,
        fixture.differences,
        fixture.limits,
    )
    .unwrap();
    plan.validate().unwrap();
    plan.validate_against(&fixture.basis, &fixture.source)
        .unwrap();

    let actions: Vec<(&str, &GenerationRepairFileAction)> = plan
        .files
        .iter()
        .map(|file| (file.relative_path.as_str(), &file.action))
        .collect();
    assert!(matches!(
        actions[0],
        (
            RECEIVER_CONTROL_PATH,
            GenerationRepairFileAction::ReplaceWhole
        )
    ));
    assert!(matches!(
        actions[1],
        (
            "database/added.bin",
            GenerationRepairFileAction::ReplaceWhole
        )
    ));
    assert!(matches!(
        actions[2],
        (
            "database/dense.bin",
            GenerationRepairFileAction::ReplaceWhole
        )
    ));
    assert!(matches!(
        actions[3],
        (
            "database/flat.bin",
            GenerationRepairFileAction::ReplaceWhole
        )
    ));
    assert!(matches!(
        actions[4],
        (
            "database/patch.bin",
            GenerationRepairFileAction::PatchMerkleRanges { .. }
        )
    ));
    assert!(matches!(
        actions[5],
        (
            "database/reused.bin",
            GenerationRepairFileAction::ReuseWhole
        )
    ));
    assert_eq!(plan.removed_basis_paths, ["database/removed.bin"]);
    assert_eq!(plan.file_count, 6);
    assert_eq!(plan.removed_file_count, 1);
    assert_eq!(plan.range_count, 1);
    assert_eq!(plan.differing_leaf_count, 1);
    assert_eq!(plan.payload_transfer_bytes, 196_633);
    assert_eq!(plan.sidecar_transfer_bytes, 960);
    assert_eq!(plan.network_bytes, 197_593);
    assert_eq!(plan.basis_copy_bytes, 327_686);
    assert_eq!(plan.output_bytes, 459_743);
    assert_eq!(
        plan.plan_digest,
        Digest {
            algorithm: "blake3".to_owned(),
            value: "1b544a572ae37086cf4d1b03752864a2d0b451cf283b051a89b7ab6d39244306".to_owned(),
        }
    );

    let encoded = serde_json::to_vec(&plan).unwrap();
    let decoded: GenerationRepairPlan = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(decoded, plan);
    decoded.validate().unwrap();
}

#[test]
fn every_aggregate_limit_is_exact_and_one_short_fails() {
    let fixture = fixture();
    let plan = plan_generation_repair(
        &fixture.basis,
        &fixture.source,
        fixture.differences.clone(),
        fixture.limits,
    )
    .unwrap();
    let exact = GenerationRepairPlanLimits {
        maximum_files: plan.file_count,
        maximum_removed_files: plan.removed_file_count,
        maximum_ranges: plan.range_count,
        maximum_differing_leaves: plan.differing_leaf_count,
        maximum_payload_transfer_bytes: plan.payload_transfer_bytes,
        maximum_sidecar_transfer_bytes: plan.sidecar_transfer_bytes,
        maximum_network_bytes: plan.network_bytes,
        maximum_basis_copy_bytes: plan.basis_copy_bytes,
        maximum_output_bytes: plan.output_bytes,
    };
    plan_generation_repair(
        &fixture.basis,
        &fixture.source,
        fixture.differences.clone(),
        exact,
    )
    .unwrap();

    let mut candidates = Vec::new();
    let mut value = exact;
    value.maximum_files -= 1;
    candidates.push(value);
    let mut value = exact;
    value.maximum_removed_files -= 1;
    candidates.push(value);
    let mut value = exact;
    value.maximum_ranges -= 1;
    candidates.push(value);
    let mut value = exact;
    value.maximum_differing_leaves -= 1;
    candidates.push(value);
    let mut value = exact;
    value.maximum_payload_transfer_bytes -= 1;
    candidates.push(value);
    let mut value = exact;
    value.maximum_sidecar_transfer_bytes -= 1;
    candidates.push(value);
    let mut value = exact;
    value.maximum_network_bytes -= 1;
    candidates.push(value);
    let mut value = exact;
    value.maximum_basis_copy_bytes -= 1;
    candidates.push(value);
    let mut value = exact;
    value.maximum_output_bytes -= 1;
    candidates.push(value);
    for limits in candidates {
        let error = plan_generation_repair(
            &fixture.basis,
            &fixture.source,
            fixture.differences.clone(),
            limits,
        )
        .unwrap_err();
        assert_eq!(error.code, "REPLICA_REPAIR_LIMIT");
    }
}

#[test]
fn reports_are_strictly_path_direction_and_tree_bound() {
    let fixture = fixture();
    let mut wrong = fixture.differences.clone();
    wrong[0].report.left_sidecar_digest = Digest::blake3(b"wrong-sidecar");
    wrong[0].report.report_digest = wrong[0].report.canonical_digest();
    assert_eq!(
        plan_generation_repair(&fixture.basis, &fixture.source, wrong, fixture.limits)
            .unwrap_err()
            .code,
        "REPLICA_REPAIR_CONFLICT"
    );

    let mut extra = fixture.differences.clone();
    extra.push(GenerationRepairDifference {
        relative_path: "database/missing.bin".to_owned(),
        report: extra[0].report.clone(),
    });
    assert!(
        plan_generation_repair(&fixture.basis, &fixture.source, extra, fixture.limits).is_err()
    );

    let mut duplicated = fixture.differences.clone();
    duplicated.push(duplicated[0].clone());
    assert_eq!(
        plan_generation_repair(&fixture.basis, &fixture.source, duplicated, fixture.limits,)
            .unwrap_err()
            .code,
        "REPLICA_REPAIR_PLAN_INVALID"
    );

    let mut unchanged = fixture.differences;
    unchanged.push(GenerationRepairDifference {
        relative_path: "database/reused.bin".to_owned(),
        report: unchanged[0].report.clone(),
    });
    assert!(
        plan_generation_repair(&fixture.basis, &fixture.source, unchanged, fixture.limits,)
            .is_err()
    );
}

#[test]
fn absent_difference_reports_fall_back_to_safe_whole_file_replacement() {
    let fixture = fixture();
    let plan = plan_generation_repair(&fixture.basis, &fixture.source, Vec::new(), fixture.limits)
        .unwrap();
    assert_eq!(plan.range_count, 0);
    assert_eq!(plan.differing_leaf_count, 0);
    for path in ["database/dense.bin", "database/patch.bin"] {
        let file = plan
            .files
            .iter()
            .find(|file| file.relative_path == path)
            .unwrap();
        assert!(matches!(
            file.action,
            GenerationRepairFileAction::ReplaceWhole
        ));
    }
}

#[test]
fn manifest_transition_and_plan_tampering_fail_closed() {
    let fixture = fixture();
    let context_basis = ReplicaGenerationManifest::new_v4(
        None,
        fixture.basis.receiver.clone(),
        fixture.basis.files.clone(),
        Digest::blake3(b"basis-validation-context"),
    )
    .unwrap();
    let changed_context_source = ReplicaGenerationManifest::new_v4(
        Some(context_basis.generation_digest.clone()),
        fixture.source.receiver.clone(),
        fixture.source.files.clone(),
        Digest::blake3(b"source-validation-context"),
    )
    .unwrap();
    plan_generation_repair(
        &context_basis,
        &changed_context_source,
        fixture.differences.clone(),
        fixture.limits,
    )
    .unwrap();
    let context_downgrade = ReplicaGenerationManifest::new_v2(
        Some(context_basis.generation_digest.clone()),
        fixture.source.receiver.clone(),
        fixture.source.files.clone(),
    )
    .unwrap();
    assert_eq!(
        plan_generation_repair(
            &context_basis,
            &context_downgrade,
            fixture.differences.clone(),
            fixture.limits,
        )
        .unwrap_err()
        .code,
        "REPLICA_REPAIR_CONFLICT"
    );
    let plan = plan_generation_repair(
        &fixture.basis,
        &fixture.source,
        fixture.differences.clone(),
        fixture.limits,
    )
    .unwrap();

    let mut wrong_source = fixture.source.clone();
    wrong_source.parent_generation_digest = Some(Digest::blake3(b"wrong-parent"));
    wrong_source.generation_digest = wrong_source.canonical_digest();
    assert_eq!(
        plan_generation_repair(
            &fixture.basis,
            &wrong_source,
            fixture.differences,
            fixture.limits,
        )
        .unwrap_err()
        .code,
        "REPLICA_REPAIR_CONFLICT"
    );

    let mut next_term_receiver = fixture.source.receiver.clone();
    next_term_receiver.term += 1;
    next_term_receiver.revision += 1;
    let next_term = ReplicaGenerationManifest::new_v2(
        Some(fixture.basis.generation_digest.clone()),
        next_term_receiver,
        fixture.source.files.clone(),
    )
    .unwrap();
    assert_eq!(
        plan_generation_repair(&fixture.basis, &next_term, Vec::new(), fixture.limits,)
            .unwrap_err()
            .code,
        "REPLICA_REPAIR_CONFLICT"
    );

    let mut tampered = plan.clone();
    tampered.files[4].relative_path = "database/other.bin".to_owned();
    assert!(tampered.validate().is_err());
    tampered.plan_digest = tampered.canonical_digest();
    assert!(
        tampered
            .validate_against(&fixture.basis, &fixture.source)
            .is_err()
    );

    let mut invalid_leaf = plan.clone();
    invalid_leaf.files[4]
        .source
        .merkle
        .as_mut()
        .unwrap()
        .leaf_bytes = 0;
    invalid_leaf.plan_digest = invalid_leaf.canonical_digest();
    assert!(invalid_leaf.validate().is_err());

    let mut invalid_report = plan;
    let GenerationRepairFileAction::PatchMerkleRanges {
        difference_report, ..
    } = &mut invalid_report.files[4].action
    else {
        panic!("patch action expected");
    };
    difference_report.ranges[0].end += 1;
    invalid_report.plan_digest = invalid_report.canonical_digest();
    assert!(invalid_report.validate().is_err());
}

pub(crate) fn execution_environment() -> GenerationRepairExecutionEnvironment {
    GenerationRepairExecutionEnvironment {
        allocation_unit_bytes: 4096,
        maximum_manifest_bytes: 8 * 1024 * 1024,
        maximum_control_bytes: 64 * 1024,
        maximum_io_request_bytes: 1024 * 1024,
    }
}

pub(crate) fn semantic_profile() -> GenerationRepairSemanticProfile {
    GenerationRepairSemanticProfile::new(
        "test-engine-v2",
        GenerationRepairSemanticLimits {
            maximum_resident_bytes: 8 * 1024 * 1024,
            maximum_logical_read_bytes: 64 * 1024 * 1024,
            maximum_backend_read_bytes: 64 * 1024 * 1024,
            maximum_metadata_operations: 1024,
            maximum_elapsed_micros: 1_000_000,
        },
    )
    .unwrap()
}

pub(crate) fn execution_runtime() -> GenerationIntegrityRuntime {
    GenerationIntegrityRuntime::with_builtins(
        SharedMemoryBudget::new(512 * 1024 * 1024),
        TreeLimits::default(),
    )
    .unwrap()
}

#[test]
fn physical_execution_plan_rounds_capacity_and_bounds_every_io_class() {
    let fixture = fixture();
    let logical = plan_generation_repair(
        &fixture.basis,
        &fixture.source,
        fixture.differences,
        fixture.limits,
    )
    .unwrap();
    let runtime = execution_runtime();
    let physical = plan_generation_repair_execution(
        &logical,
        &fixture.basis,
        &fixture.source,
        execution_environment(),
        Some(&runtime),
        semantic_profile(),
        GenerationRepairExecutionLimits::default(),
    )
    .unwrap();

    physical.validate().unwrap();
    physical
        .validate_against(&logical, &fixture.basis, &fixture.source, Some(&runtime))
        .unwrap();
    assert_eq!(physical.directory_count, 4);
    assert_eq!(physical.ledger_checkpoint_count, 12);
    assert_eq!(physical.payload_allocation_bytes, 475_136);
    assert_eq!(physical.sidecar_allocation_bytes, 8_192);
    assert_eq!(physical.directory_allocation_bytes, 16_384);
    assert_eq!(physical.basis_read_bytes, logical.basis_copy_bytes);
    assert_eq!(physical.basis_sidecar_recovery_bytes, 608);
    assert_eq!(physical.patch_readback_bytes, 65_536);
    assert_eq!(physical.final_readback_bytes, logical.output_bytes);
    assert_eq!(
        physical.device_total_bytes,
        physical.device_read_bytes + physical.device_write_bytes
    );
    assert_eq!(physical.capacity_bytes % 4096, 0);
    assert_eq!(
        physical.execution_digest,
        Digest {
            algorithm: "blake3".to_owned(),
            value: "e662dec5edcafb5d9bff6790fefbb41088e3f043c9109532717eb3431aab1126".to_owned(),
        }
    );

    let encoded = serde_json::to_vec(&physical).unwrap();
    let decoded: GenerationRepairExecutionPlan = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(decoded, physical);
    decoded.validate().unwrap();

    let mut invalid_request = physical.clone();
    invalid_request.environment.maximum_io_request_bytes =
        invalid_request.limits.transfer_buffer_bytes as u64 - 1;
    invalid_request.execution_digest = invalid_request.canonical_digest();
    assert_eq!(
        invalid_request.validate().unwrap_err().code,
        "REPLICA_REPAIR_EXECUTION_INVALID"
    );
    let mut inconsistent_io = physical;
    inconsistent_io.device_read_bytes += 1;
    inconsistent_io.device_total_bytes += 1;
    inconsistent_io.execution_digest = inconsistent_io.canonical_digest();
    assert_eq!(
        inconsistent_io.validate().unwrap_err().code,
        "REPLICA_REPAIR_EXECUTION_INVALID"
    );
}

#[test]
fn every_physical_execution_limit_is_exact_and_one_short_fails() {
    let fixture = fixture();
    let logical = plan_generation_repair(
        &fixture.basis,
        &fixture.source,
        fixture.differences,
        fixture.limits,
    )
    .unwrap();
    let runtime = execution_runtime();
    let physical = plan_generation_repair_execution(
        &logical,
        &fixture.basis,
        &fixture.source,
        execution_environment(),
        Some(&runtime),
        semantic_profile(),
        GenerationRepairExecutionLimits::default(),
    )
    .unwrap();
    let exact = GenerationRepairExecutionLimits {
        maximum_plan_bytes: physical.plan_document_bytes,
        maximum_resident_bytes: physical.resident_bytes,
        maximum_capacity_bytes: physical.capacity_bytes,
        maximum_device_read_bytes: physical.device_read_bytes,
        maximum_device_write_bytes: physical.device_write_bytes,
        maximum_device_total_bytes: physical.device_total_bytes,
        maximum_metadata_operations: physical.metadata_operation_upper_bound,
        ..physical.limits
    };
    plan_generation_repair_execution(
        &logical,
        &fixture.basis,
        &fixture.source,
        execution_environment(),
        Some(&runtime),
        semantic_profile(),
        exact,
    )
    .unwrap();

    let mut candidates = Vec::new();
    let mut value = exact;
    value.maximum_plan_bytes -= 1;
    candidates.push(value);
    let mut value = exact;
    value.maximum_resident_bytes -= 1;
    candidates.push(value);
    let mut value = exact;
    value.maximum_capacity_bytes -= 1;
    candidates.push(value);
    let mut value = exact;
    value.maximum_device_read_bytes -= 1;
    candidates.push(value);
    let mut value = exact;
    value.maximum_device_write_bytes -= 1;
    candidates.push(value);
    let mut value = exact;
    value.maximum_device_total_bytes -= 1;
    candidates.push(value);
    let mut value = exact;
    value.maximum_metadata_operations -= 1;
    candidates.push(value);
    for limits in candidates {
        assert_eq!(
            plan_generation_repair_execution(
                &logical,
                &fixture.basis,
                &fixture.source,
                execution_environment(),
                Some(&runtime),
                semantic_profile(),
                limits,
            )
            .unwrap_err()
            .code,
            "REPLICA_REPAIR_EXECUTION_LIMIT"
        );
    }
}

#[test]
fn semantic_profile_is_physically_admitted_and_deadline_bound() {
    let fixture = fixture();
    let logical = plan_generation_repair(
        &fixture.basis,
        &fixture.source,
        fixture.differences,
        fixture.limits,
    )
    .unwrap();
    let runtime = execution_runtime();
    let profile = semantic_profile();
    let physical = plan_generation_repair_execution(
        &logical,
        &fixture.basis,
        &fixture.source,
        execution_environment(),
        Some(&runtime),
        profile.clone(),
        GenerationRepairExecutionLimits::default(),
    )
    .unwrap();
    assert_eq!(physical.semantic_profile, profile);
    assert!(
        physical.device_read_bytes >= physical.semantic_profile.limits.maximum_backend_read_bytes
    );
    assert!(
        physical.metadata_operation_upper_bound
            >= physical.semantic_profile.limits.maximum_metadata_operations
    );
    assert!(
        physical.resident_bytes as u64 >= physical.semantic_profile.limits.maximum_resident_bytes
    );

    let mut too_slow = semantic_profile();
    too_slow.limits.maximum_elapsed_micros =
        GenerationRepairExecutionLimits::default().deadline_millis * 1_000 + 1;
    too_slow.profile_digest = too_slow.canonical_digest();
    assert_eq!(
        plan_generation_repair_execution(
            &logical,
            &fixture.basis,
            &fixture.source,
            execution_environment(),
            Some(&runtime),
            too_slow,
            GenerationRepairExecutionLimits::default(),
        )
        .unwrap_err()
        .code,
        "REPLICA_REPAIR_EXECUTION_LIMIT"
    );
}

#[test]
fn physical_execution_rejects_unavailable_tree_and_oversized_requests() {
    let fixture = fixture();
    let logical = plan_generation_repair(
        &fixture.basis,
        &fixture.source,
        fixture.differences,
        fixture.limits,
    )
    .unwrap();
    assert_eq!(
        plan_generation_repair_execution(
            &logical,
            &fixture.basis,
            &fixture.source,
            execution_environment(),
            None,
            semantic_profile(),
            GenerationRepairExecutionLimits::default(),
        )
        .unwrap_err()
        .code,
        "REPLICA_REPAIR_EXECUTION_CONFLICT"
    );

    let runtime = execution_runtime();
    let mut environment = execution_environment();
    environment.maximum_io_request_bytes = 64 * 1024;
    assert_eq!(
        plan_generation_repair_execution(
            &logical,
            &fixture.basis,
            &fixture.source,
            environment,
            Some(&runtime),
            semantic_profile(),
            GenerationRepairExecutionLimits::default(),
        )
        .unwrap_err()
        .code,
        "REPLICA_REPAIR_EXECUTION_LIMIT"
    );
}
