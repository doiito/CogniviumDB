use std::collections::VecDeque;
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cognivium_common::Result;
use tempfile::tempdir;

use crate::authority_progress::AuthorityProgress;
use crate::authority_state::{AuthorityState, DirectoryStamp};
use crate::authority_state_wire;
use crate::{
    Architecture, AttemptDiagnostic, AttemptProcessFacts, AuthorityRecoveryMode,
    AuthorityStatePolicy, BuildEvidence, CertificationDecision, CertificationTier, CompletedWindow,
    ControlLimits, Coverage, CoverageMinimums, FailureStage, FinalReportEnvironment, Hex32,
    OperationCounts, OperationLatencyClass, OperationLatencySet, PendingPublication, ReportBlocker,
    ReportStatus, ResourceObservation, RootRole, RootStorageEvidence, RunnerStep, RuntimeEvidence,
    SoakEvent, SoakPlan, SoakRunner, SoakStore, StderrEvidence, StorageTopologyStatus,
    VerifiedFinalReport, WINDOW_AUTHORITY_STATE_BYTES, WINDOW_EVENT_BYTES, WINDOW_RECEIPT_BYTES,
    WINDOW_REQUEST_BYTES, WindowExecution, WindowExecutor, WindowFailure, WindowReceipt,
    WindowRequest, WorkerControlIdentity, WorkloadKey, WorkloadPlan, WorkloadProvider,
    WorkloadRegistry,
};

mod authority_state_fault_matrix;
mod format_identity;
mod report_admission;

#[derive(Debug)]
struct TestWorkloadProvider {
    key: WorkloadKey,
    maximum_results: u32,
}

#[derive(Debug)]
struct ScriptedExecutor {
    actions: VecDeque<ScriptedAction>,
    requests: Vec<WindowRequest>,
}

#[derive(Debug)]
struct PersistedRequestExecutor {
    request: WindowRequest,
}

#[derive(Debug)]
enum ScriptedAction {
    RequestFailure,
    InvalidReceipt {
        head_before: u64,
        head_after: u64,
        identity: [u8; 32],
    },
    Success {
        head_before: u64,
        head_after: u64,
        identity: [u8; 32],
    },
}

impl WindowExecutor for ScriptedExecutor {
    fn execute(
        &mut self,
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        request: &WindowRequest,
    ) -> Result<WindowExecution> {
        self.requests.push(request.clone());
        Ok(
            match self.actions.pop_front().expect("scripted execution") {
                ScriptedAction::RequestFailure => WindowExecution::failed(
                    request.clone(),
                    WindowFailure::new(
                        FailureStage::RequestPublication,
                        "SOAK_REQUEST_WRITE",
                        AttemptProcessFacts::new(
                            request.issued_unix_ms,
                            request.issued_unix_ms + 1,
                            None,
                            None,
                            false,
                            StderrEvidence::empty(),
                        )
                        .unwrap(),
                    )
                    .unwrap(),
                ),
                ScriptedAction::InvalidReceipt {
                    head_before,
                    head_after,
                    identity,
                } => {
                    let receipt =
                        receipt_for(plan, workload, request, head_before, head_after, identity);
                    let process = AttemptProcessFacts::new(
                        request.issued_unix_ms + 2,
                        request.issued_unix_ms + 3,
                        Some(0),
                        None,
                        false,
                        StderrEvidence::empty(),
                    )
                    .unwrap();
                    WindowExecution::completed(
                        request.clone(),
                        CompletedWindow::new(receipt, process).unwrap(),
                    )
                }
                ScriptedAction::Success {
                    head_before,
                    head_after,
                    identity,
                } => WindowExecution::completed(
                    request.clone(),
                    CompletedWindow::new(
                        receipt_for(plan, workload, request, head_before, head_after, identity),
                        clean_process(request.issued_unix_ms),
                    )
                    .unwrap(),
                ),
            },
        )
    }
}

impl WindowExecutor for PersistedRequestExecutor {
    fn execute(
        &mut self,
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        _proposed: &WindowRequest,
    ) -> Result<WindowExecution> {
        let request = self.request.clone();
        Ok(WindowExecution::completed(
            request.clone(),
            CompletedWindow::new(
                receipt_for(plan, workload, &request, 41, 43, [13; 32]),
                clean_process(request.issued_unix_ms),
            )
            .unwrap(),
        ))
    }
}

impl WorkloadProvider for TestWorkloadProvider {
    fn key(&self) -> &WorkloadKey {
        &self.key
    }

    fn validate_configuration(&self, plan: &WorkloadPlan) -> Result<()> {
        if plan.max_results_per_operation > self.maximum_results {
            return Err(cognivium_common::StableError::new(
                "TEST_WORKLOAD_LIMIT",
                "maximum results exceeded",
            ));
        }
        Ok(())
    }
}

fn plan(tier: CertificationTier) -> SoakPlan {
    let max_events = 16;
    let required = tier.required_active_ns();
    SoakPlan {
        run_id: [7; 16],
        revision: {
            let mut value = [0; 32];
            value[..20].fill(0x11);
            value
        },
        revision_bytes: 20,
        dirty: false,
        architecture: Architecture::current().unwrap_or(Architecture::X86_64),
        tier,
        seed: 99,
        window_target_ns: required.max(1),
        max_window_gap_ns: required.max(1),
        min_windows: 1,
        expected_formats_digest: [3; 32],
        workload_digest: [8; 32],
        database_config_digest: [9; 32],
        limits: ControlLimits {
            max_events,
            max_attempts_per_event: 3,
            max_control_bytes: max_events
                * (WINDOW_EVENT_BYTES as u64 + WINDOW_REQUEST_BYTES as u64)
                + 512
                + 512
                + 64
                + 2 * 1_024
                + 2 * WINDOW_AUTHORITY_STATE_BYTES as u64,
            max_diagnostic_bytes: 1_024,
        },
        authority_state: AuthorityStatePolicy {
            max_tail_records: 8,
            full_rescan_records: 8,
            full_rescan_active_ns: u64::MAX,
        },
        coverage: if tier == CertificationTier::Smoke {
            CoverageMinimums::default()
        } else {
            CoverageMinimums {
                ingest: 1,
                query: 1,
                historical_query: 1,
                graph_query: 1,
                memory_operation: 1,
                checkpoint: 1,
                verify: 1,
                backup: 1,
                restore: 1,
                index_operation: 1,
                process_restart: 1,
                fault_recovery: 1,
            }
        },
    }
}

fn counts(all: bool) -> OperationCounts {
    if all {
        OperationCounts {
            ingest: 1,
            query: 1,
            historical_query: 1,
            graph_query: 1,
            memory_operation: 1,
            checkpoint: 1,
            verify: 1,
            backup: 1,
            restore: 1,
            index_operation: 1,
            process_restart: 1,
            fault_recovery: 1,
        }
    } else {
        OperationCounts {
            ingest: 3,
            query: 5,
            verify: 1,
            ..OperationCounts::default()
        }
    }
}

fn operation_latency(counts: OperationCounts) -> OperationLatencySet {
    let mut latency = OperationLatencySet::default();
    let query = counts.query + counts.historical_query + counts.graph_query;
    let write = counts.ingest + counts.memory_operation;
    let maintenance = counts.checkpoint
        + counts.verify
        + counts.backup
        + counts.restore
        + counts.index_operation
        + counts.fault_recovery;
    for ordinal in 0..query {
        latency
            .record_ns(OperationLatencyClass::Query, 101 + ordinal)
            .unwrap();
    }
    for ordinal in 0..write {
        latency
            .record_ns(OperationLatencyClass::Write, 201 + ordinal)
            .unwrap();
    }
    for ordinal in 0..maintenance {
        latency
            .record_ns(OperationLatencyClass::Maintenance, 301 + ordinal)
            .unwrap();
    }
    latency.validate_against(counts).unwrap();
    latency
}

fn workload() -> WorkloadPlan {
    WorkloadPlan {
        key: WorkloadKey {
            id: "builtin.production".into(),
            major: 1,
            minor: 0,
        },
        tenant_count: 4,
        embedding_dimensions: 16,
        max_backup_generations: 2,
        ingests_per_window: 2,
        current_queries_per_window: 1,
        historical_queries_per_window: 1,
        retrieval_queries_per_window: 1,
        memory_operations_per_window: 1,
        graph_queries_per_window: 1,
        verify_every_windows: 1,
        checkpoint_every_windows: 1,
        backup_every_windows: 2,
        restore_every_windows: 4,
        index_every_windows: 2,
        memory_maintenance_every_windows: 2,
        graph_maintenance_every_windows: 2,
        fault_every_windows: 4,
        max_results_per_operation: 100,
        max_text_bytes: 4_096,
        max_query_scan_rows: 1_000_000,
        max_query_join_rows: 100_000,
        max_window_operations: 15,
        window_deadline_ms: 60_000,
        allowed_degradation_mask: 0,
    }
}

fn bound_plan(tier: CertificationTier) -> (SoakPlan, WorkloadPlan) {
    let mut workload = workload();
    if tier != CertificationTier::Smoke {
        workload.window_deadline_ms = 86_400_000;
        workload.backup_every_windows = 1;
        workload.restore_every_windows = 1;
        workload.index_every_windows = 1;
        workload.memory_maintenance_every_windows = 1;
        workload.graph_maintenance_every_windows = 1;
        workload.fault_every_windows = 1;
        workload.max_window_operations = 32;
    }
    let mut plan = plan(tier);
    plan.workload_digest = workload.digest().unwrap();
    (plan, workload)
}

fn authority_states(
    root: &Path,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
) -> Vec<(PathBuf, crate::authority_state::VerifiedAuthorityState)> {
    let directory = root.join("state/authority");
    let mut states = fs::read_dir(directory)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            let bytes = fs::read(&path).unwrap();
            let state = authority_state_wire::decode(&bytes, plan, workload).unwrap();
            (path, state)
        })
        .collect::<Vec<_>>();
    states.sort_unstable_by_key(|(_, state)| state.state.generation);
    states
}

fn workload_event(
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    sequence: u64,
    previous: [u8; 32],
    head_before: u64,
) -> SoakEvent {
    let mut value = event(plan, sequence, previous, head_before, false);
    value.operations = workload.expected_operation_counts(sequence).unwrap();
    value.operation_latency = operation_latency(value.operations);
    value.coverage = Coverage::from_counts(value.operations);
    value
}

fn diagnostic(
    plan: &SoakPlan,
    sequence: u64,
    attempt: u32,
    previous_diagnostic_digest: [u8; 32],
) -> AttemptDiagnostic {
    AttemptDiagnostic {
        run_id: plan.run_id,
        plan_digest: plan.digest().unwrap(),
        request_digest: [17; 32],
        previous_diagnostic_digest,
        sequence,
        attempt,
        stage: FailureStage::WorkerExit,
        error_code: "SOAK_WORKER_EXIT".into(),
        exit_code: Some(7),
        terminating_signal: None,
        timed_out: false,
        started_unix_ms: 1_000,
        finished_unix_ms: 2_000,
        stderr_observed_bytes: 3,
        stderr_digest: *blake3::hash(b"bad").as_bytes(),
        stderr_truncated: false,
    }
}

fn event(
    plan: &SoakPlan,
    sequence: u64,
    previous: [u8; 32],
    head_before: u64,
    all_counts: bool,
) -> SoakEvent {
    let operations = counts(all_counts);
    SoakEvent {
        run_id: plan.run_id,
        plan_digest: plan.digest().unwrap(),
        sequence,
        previous_event_digest: previous,
        attempt: 1,
        database_head_before: head_before,
        database_head_after: head_before + 10,
        started_unix_ms: 1_700_000_000_000 + sequence * 500,
        finished_unix_ms: 1_700_000_000_500 + sequence * 500,
        active_ns: plan.tier.required_active_ns().max(500_000_000),
        preceding_gap_ns: 0,
        operations,
        operation_latency: operation_latency(operations),
        resources: ResourceObservation {
            peak_rss_bytes: 10_000 + sequence,
            database_bytes: 20_000 + sequence,
            control_bytes: 1_000 + sequence,
            maintenance_debt_bytes: 100 + sequence,
            physical_read_bytes: 1_000,
            physical_write_bytes: 2_000,
            ..ResourceObservation::default()
        },
        coverage: Coverage::from_counts(operations),
        request_digest: [10; 32],
        oracle_digest: [4; 32],
        metrics_digest: [5; 32],
        database_identity_digest: [6; 32],
        result_distribution_digest: [11; 32],
        degradation_mask: 0,
    }
}

fn clean_process(issued_unix_ms: u64) -> AttemptProcessFacts {
    AttemptProcessFacts::new(
        issued_unix_ms,
        issued_unix_ms + 3,
        Some(0),
        None,
        false,
        StderrEvidence::empty(),
    )
    .unwrap()
}

fn receipt_for(
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    request: &WindowRequest,
    head_before: u64,
    head_after: u64,
    identity: [u8; 32],
) -> WindowReceipt {
    WindowReceipt {
        request_digest: request.digest(plan, workload).unwrap(),
        database_head_before: head_before,
        database_head_after: head_after,
        started_unix_ms: request.issued_unix_ms + 1,
        finished_unix_ms: request.issued_unix_ms + 2,
        active_ns: 1_000_000,
        operations: workload
            .expected_operation_counts(request.sequence)
            .unwrap(),
        operation_latency: operation_latency(
            workload
                .expected_operation_counts(request.sequence)
                .unwrap(),
        ),
        resources: ResourceObservation {
            control_bytes: 1_024,
            ..ResourceObservation::default()
        },
        oracle_digest: [21; 32],
        metrics_digest: [22; 32],
        database_identity_digest: identity,
        result_distribution_digest: [23; 32],
        degradation_mask: 0,
    }
}

#[test]
fn plan_and_event_wire_round_trip_and_reject_corruption() {
    let plan = plan(CertificationTier::Smoke);
    let encoded_plan = plan.encode().unwrap();
    assert_eq!(SoakPlan::decode(&encoded_plan).unwrap(), plan);
    let mut corrupt_plan = encoded_plan;
    corrupt_plan[200] ^= 1;
    assert_eq!(
        SoakPlan::decode(&corrupt_plan).unwrap_err().code,
        "SOAK_CORRUPT"
    );

    let event = event(&plan, 0, [0; 32], 42, false);
    let encoded_event = event.encode(&plan).unwrap();
    assert_eq!(
        SoakEvent::decode(&plan, &encoded_event).unwrap().event(),
        &event
    );
    let mut corrupt_event = encoded_event;
    corrupt_event[300] ^= 1;
    assert_eq!(
        SoakEvent::decode(&plan, &corrupt_event).unwrap_err().code,
        "SOAK_CORRUPT"
    );
}

// Architecture is serialized into the plan and binds all of its dependent digests.
// Every host must verify both fixed inputs, regardless of its native architecture.
const WIRE_ARCHITECTURES: [Architecture; 2] = [Architecture::X86_64, Architecture::Aarch64];

#[test]
fn wire_is_a_fixed_cross_architecture_golden() {
    for architecture in WIRE_ARCHITECTURES {
        check_plan_and_event_wire(architecture);
    }
}

fn check_plan_and_event_wire(architecture: Architecture) {
    let mut plan = plan(CertificationTier::Smoke);
    plan.architecture = architecture;
    let encoded_plan = plan.encode().unwrap();
    let fixture = event(&plan, 0, [0; 32], 42, false);
    let encoded_event = fixture.encode(&plan).unwrap();
    assert_eq!(
        SoakEvent::decode(&plan, &encoded_event).unwrap().event(),
        &fixture
    );
    assert_eq!(encoded_plan.len(), 512);
    assert_eq!(
        SoakPlan::decode(&encoded_plan).unwrap().architecture,
        architecture
    );
    assert_eq!(encoded_event.len(), WINDOW_EVENT_BYTES);
    assert_eq!(
        blake3::hash(&encoded_plan).to_hex().as_str(),
        match architecture {
            Architecture::X86_64 =>
                "ffd8b73c249b602b612d0288f89d110a76ec60504cb661332c3293d1add60cd1",
            Architecture::Aarch64 =>
                "30eaf77221b27f040846df8b644dc0a7d2d7011b45ade652fe2dbb8948e7ed5f",
        }
    );
    assert_eq!(
        blake3::hash(&encoded_event).to_hex().as_str(),
        match architecture {
            Architecture::X86_64 =>
                "d258ea898f61dd7da79d60122cf78f5c7d75f8447fe267b25f3874417ff07e14",
            Architecture::Aarch64 =>
                "30c3894cde335cbbcb3e2bfae166604973865d28d47a3d5a22982269f08f9eed",
        }
    );
}

#[test]
fn authority_state_wire_is_fixed_strict_and_architecture_stable() {
    for architecture in WIRE_ARCHITECTURES {
        check_authority_state_wire(architecture);
    }
}

fn check_authority_state_wire(architecture: Architecture) {
    let (mut plan, workload) = bound_plan(CertificationTier::Smoke);
    plan.architecture = architecture;
    let stamp = DirectoryStamp {
        device: 11,
        inode: 12,
        length: 13,
        modified_seconds: 14,
        modified_nanoseconds: 15,
        changed_seconds: 16,
        changed_nanoseconds: 17,
    };
    let state = AuthorityState::new(
        &plan,
        &workload,
        0,
        [0; 32],
        AuthorityProgress::genesis(&plan).unwrap(),
        stamp,
        stamp,
    )
    .unwrap();
    let encoded = authority_state_wire::encode(&state, &plan, &workload).unwrap();
    assert_eq!(encoded.len(), WINDOW_AUTHORITY_STATE_BYTES);
    assert_eq!(
        authority_state_wire::decode(&encoded, &plan, &workload)
            .unwrap()
            .state,
        state
    );
    assert_eq!(
        blake3::hash(&encoded).to_hex().as_str(),
        match architecture {
            Architecture::X86_64 =>
                "b444b7d68c460d762166c482b047fff24c7eb492bbede46902afe045a72f16db",
            Architecture::Aarch64 =>
                "c1cc7da3b732238a57a3b454d0973bff46d6a4de03da54deccb8a8204524cf18",
        }
    );

    for offset in [10, 216, 600] {
        let mut damaged = encoded.clone();
        damaged[offset] ^= 1;
        assert_eq!(
            authority_state_wire::decode(&damaged, &plan, &workload)
                .unwrap_err()
                .code,
            "SOAK_CORRUPT"
        );
    }
    assert_eq!(
        authority_state_wire::decode(&encoded[..encoded.len() - 1], &plan, &workload)
            .unwrap_err()
            .code,
        "SOAK_CORRUPT"
    );
}

#[test]
fn authority_state_policy_and_plan_minor_are_strict() {
    let baseline = plan(CertificationTier::Smoke);
    let maximum = baseline.limits.max_authority_records().unwrap();
    let mut zero_tail = baseline.clone();
    zero_tail.authority_state.max_tail_records = 0;
    let mut excessive_tail = baseline.clone();
    excessive_tail.authority_state.max_tail_records = maximum + 1;
    let mut zero_records = baseline.clone();
    zero_records.authority_state.full_rescan_records = 0;
    let mut excessive_records = baseline.clone();
    excessive_records.authority_state.full_rescan_records = maximum + 1;
    let mut zero_active = baseline.clone();
    zero_active.authority_state.full_rescan_active_ns = 0;
    for invalid in [
        zero_tail,
        excessive_tail,
        zero_records,
        excessive_records,
        zero_active,
    ] {
        assert_eq!(invalid.validate().unwrap_err().code, "SOAK_LIMIT");
    }

    let mut old_minor = baseline.encode().unwrap();
    old_minor[10..12].copy_from_slice(&0_u16.to_le_bytes());
    assert_eq!(
        SoakPlan::decode(&old_minor).unwrap_err().code,
        "SOAK_CORRUPT"
    );
}

#[test]
fn wire_rejects_unknown_versions_lengths_and_reserved_bytes() {
    let plan = plan(CertificationTier::Smoke);
    let encoded = plan.encode().unwrap();
    assert_eq!(
        SoakPlan::decode(&encoded[..encoded.len() - 1])
            .unwrap_err()
            .code,
        "SOAK_CORRUPT"
    );
    let mut trailing = encoded.clone();
    trailing.push(0);
    assert_eq!(
        SoakPlan::decode(&trailing).unwrap_err().code,
        "SOAK_CORRUPT"
    );
    let mut unknown = encoded.clone();
    unknown[8..10].copy_from_slice(&2_u16.to_le_bytes());
    assert_eq!(SoakPlan::decode(&unknown).unwrap_err().code, "SOAK_CORRUPT");
    let mut reserved = encoded;
    reserved[100] = 1;
    assert_eq!(
        SoakPlan::decode(&reserved).unwrap_err().code,
        "SOAK_CORRUPT"
    );

    let mut old_event = event(&plan, 0, [0; 32], 42, false).encode(&plan).unwrap();
    old_event[10..12].copy_from_slice(&1_u16.to_le_bytes());
    assert_eq!(
        SoakEvent::decode(&plan, &old_event).unwrap_err().code,
        "SOAK_CORRUPT"
    );
}

#[test]
fn workload_wire_is_fixed_strict_and_plan_bound() {
    let workload = workload();
    let encoded = workload.encode().unwrap();
    assert_eq!(encoded.len(), 512);
    assert_eq!(
        *blake3::hash(&encoded).as_bytes(),
        [
            228, 251, 98, 169, 157, 51, 174, 191, 170, 25, 97, 63, 71, 150, 95, 247, 183, 22, 224,
            47, 12, 81, 111, 13, 222, 157, 54, 173, 151, 116, 99, 239,
        ]
    );
    assert_eq!(WorkloadPlan::decode(&encoded).unwrap(), workload);
    let mut qualifying = workload.clone();
    qualifying.window_deadline_ms = 86_400_000;
    let mut plan = plan(CertificationTier::Initial24h);
    plan.workload_digest = qualifying.digest().unwrap();
    qualifying.validate_for_plan(&plan).unwrap();

    let mut damaged = encoded.clone();
    damaged[300] ^= 1;
    assert_eq!(
        WorkloadPlan::decode(&damaged).unwrap_err().code,
        "SOAK_CORRUPT"
    );
    let mut unknown = encoded;
    unknown[8..10].copy_from_slice(&2_u16.to_le_bytes());
    assert_eq!(
        WorkloadPlan::decode(&unknown).unwrap_err().code,
        "SOAK_CORRUPT"
    );
}

#[test]
fn workload_registry_is_exact_bounded_and_non_replacing() {
    let workload = workload();
    let provider = Arc::new(TestWorkloadProvider {
        key: workload.key.clone(),
        maximum_results: 100,
    });
    let mut registry = WorkloadRegistry::default();
    registry.register(provider.clone()).unwrap();
    assert_eq!(registry.len(), 1);
    assert_eq!(registry.provider(&workload).unwrap().key(), &workload.key);
    let duplicate = Arc::new(TestWorkloadProvider {
        key: workload.key.clone(),
        maximum_results: 100,
    });
    assert_eq!(
        registry.register(duplicate).unwrap_err().code,
        "SOAK_CONFLICT"
    );
    let mut excessive = workload;
    excessive.max_results_per_operation = 101;
    assert_eq!(
        registry.provider(&excessive).unwrap_err().code,
        "TEST_WORKLOAD_LIMIT"
    );
}

#[test]
fn workload_cadence_and_coverage_limits_fail_closed() {
    let mut invalid_workload = workload();
    invalid_workload.restore_every_windows = 3;
    assert_eq!(
        invalid_workload.validate().unwrap_err().code,
        "SOAK_INVALID"
    );

    let mut qualifying_workload = workload();
    qualifying_workload.window_deadline_ms = 86_400_000;
    let mut coverage_plan = plan(CertificationTier::Initial24h);
    coverage_plan.workload_digest = qualifying_workload.digest().unwrap();
    coverage_plan.coverage.fault_recovery = 5;
    assert_eq!(
        qualifying_workload
            .validate_for_plan(&coverage_plan)
            .unwrap_err()
            .code,
        "SOAK_INVALID"
    );

    let short = workload();
    let mut impossible = plan(CertificationTier::Initial24h);
    impossible.workload_digest = short.digest().unwrap();
    assert_eq!(
        short.validate_for_plan(&impossible).unwrap_err().code,
        "SOAK_INVALID"
    );
}

#[test]
fn store_persists_and_revalidates_the_bound_workload() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let store = SoakStore::initialize(&root, plan, workload.clone()).unwrap();
    assert_eq!(store.workload(), &workload);
    drop(store);

    let path = root.join("WORKLOAD.bin");
    let mut bytes = fs::read(&path).unwrap();
    bytes[300] ^= 1;
    fs::write(&path, &bytes).unwrap();
    assert_eq!(SoakStore::open(&root).unwrap_err().code, "SOAK_CORRUPT");
    assert_eq!(fs::read(path).unwrap(), bytes);
}

#[test]
fn initialize_rejects_an_unbound_workload_without_creating_a_root() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let plan = plan(CertificationTier::Smoke);
    let workload = workload();
    assert_eq!(
        SoakStore::initialize(&root, plan, workload)
            .unwrap_err()
            .code,
        "SOAK_INVALID"
    );
    assert!(!root.exists());
}

#[test]
fn process_request_and_receipt_wire_are_fixed_bound_and_strict() {
    for architecture in WIRE_ARCHITECTURES {
        check_request_and_receipt_wire(architecture);
    }
}

fn check_request_and_receipt_wire(architecture: Architecture) {
    let mut workload = workload();
    workload.window_deadline_ms = 86_400_000;
    let mut plan = plan(CertificationTier::Initial24h);
    plan.architecture = architecture;
    plan.workload_digest = workload.digest().unwrap();
    let request = WindowRequest::new(&plan, &workload, 0, 1, [0; 32], None, None, 1_000).unwrap();
    let request_bytes = request.encode(&plan, &workload).unwrap();
    assert_eq!(request_bytes.len(), 512);
    assert_eq!(
        WindowRequest::decode(&plan, &workload, &request_bytes).unwrap(),
        request
    );
    assert_eq!(
        blake3::hash(&request_bytes).to_hex().as_str(),
        match architecture {
            Architecture::X86_64 =>
                "d2c39bce20ea9a459da807a54f7f6020ccb4f74179f45500ea84e6322da8847d",
            Architecture::Aarch64 =>
                "b57f982ea4136c268db94fca0e6c36864106dd75551eceeae5cd7540d6cb6617",
        }
    );

    let receipt = WindowReceipt {
        request_digest: request.digest(&plan, &workload).unwrap(),
        database_head_before: 41,
        database_head_after: 43,
        started_unix_ms: 1_001,
        finished_unix_ms: 2_000,
        active_ns: 500_000_000,
        operations: workload.expected_operation_counts(0).unwrap(),
        operation_latency: operation_latency(workload.expected_operation_counts(0).unwrap()),
        resources: ResourceObservation {
            peak_rss_bytes: 10_000,
            database_bytes: 20_000,
            control_bytes: 1_000,
            physical_read_bytes: 2_000,
            physical_write_bytes: 3_000,
            ..ResourceObservation::default()
        },
        oracle_digest: [11; 32],
        metrics_digest: [12; 32],
        database_identity_digest: [13; 32],
        result_distribution_digest: [14; 32],
        degradation_mask: 0,
    };
    let receipt_bytes = receipt.encode(&plan, &workload, &request).unwrap();
    assert_eq!(receipt_bytes.len(), WINDOW_RECEIPT_BYTES);
    assert_eq!(
        WindowReceipt::decode(&plan, &workload, &request, &receipt_bytes).unwrap(),
        receipt
    );
    assert_eq!(
        blake3::hash(&receipt_bytes).to_hex().as_str(),
        match architecture {
            Architecture::X86_64 =>
                "3e172b92a1f8a2a648ddf8442d0a691978f1b44cdc7984a2c005fa30ddf3cb22",
            Architecture::Aarch64 =>
                "a832162d947726f19a4c4e2b3f229dca9d71f9c597a166479525c554e42a85b8",
        }
    );

    let mut damaged = receipt_bytes;
    damaged[700] ^= 1;
    assert_eq!(
        WindowReceipt::decode(&plan, &workload, &request, &damaged)
            .unwrap_err()
            .code,
        "SOAK_CORRUPT"
    );
    let mut old_receipt = receipt.encode(&plan, &workload, &request).unwrap();
    old_receipt[10..12].copy_from_slice(&0_u16.to_le_bytes());
    assert_eq!(
        WindowReceipt::decode(&plan, &workload, &request, &old_receipt)
            .unwrap_err()
            .code,
        "SOAK_CORRUPT"
    );
    assert_eq!(
        WindowReceipt::decode(&plan, &workload, &request, &old_receipt[..768])
            .unwrap_err()
            .code,
        "SOAK_CORRUPT"
    );
}

#[test]
fn process_receipt_rejects_count_head_identity_and_time_drift() {
    let mut workload = workload();
    workload.window_deadline_ms = 86_400_000;
    let mut plan = plan(CertificationTier::Initial24h);
    plan.workload_digest = workload.digest().unwrap();
    let request = WindowRequest::new(
        &plan,
        &workload,
        1,
        2,
        [15; 32],
        Some(40),
        Some([16; 32]),
        1_000,
    )
    .unwrap();
    let mut receipt = WindowReceipt {
        request_digest: request.digest(&plan, &workload).unwrap(),
        database_head_before: 40,
        database_head_after: 42,
        started_unix_ms: 1_001,
        finished_unix_ms: 2_000,
        active_ns: 500_000_000,
        operations: workload.expected_operation_counts(1).unwrap(),
        operation_latency: operation_latency(workload.expected_operation_counts(1).unwrap()),
        resources: ResourceObservation::default(),
        oracle_digest: [11; 32],
        metrics_digest: [12; 32],
        database_identity_digest: [16; 32],
        result_distribution_digest: [14; 32],
        degradation_mask: 0,
    };
    receipt.operations.query += 1;
    assert_eq!(
        receipt
            .validate(&plan, &workload, &request)
            .unwrap_err()
            .code,
        "SOAK_INVALID"
    );
    receipt.operations = workload.expected_operation_counts(1).unwrap();
    receipt
        .operation_latency
        .record_ns(OperationLatencyClass::Query, 9)
        .unwrap();
    assert_eq!(
        receipt
            .validate(&plan, &workload, &request)
            .unwrap_err()
            .code,
        "SOAK_INVALID"
    );
    receipt.operation_latency = operation_latency(receipt.operations);
    receipt.database_head_before = 39;
    assert_eq!(
        receipt
            .validate(&plan, &workload, &request)
            .unwrap_err()
            .code,
        "SOAK_INVALID"
    );
}

#[test]
fn process_request_identity_excludes_only_its_wall_clock_window() {
    let mut workload = workload();
    workload.window_deadline_ms = 86_400_000;
    let mut plan = plan(CertificationTier::Initial24h);
    plan.workload_digest = workload.digest().unwrap();
    let first = WindowRequest::new(&plan, &workload, 0, 1, [0; 32], None, None, 1_000).unwrap();
    let later = WindowRequest::new(&plan, &workload, 0, 1, [0; 32], None, None, 2_000).unwrap();
    assert!(first.has_same_execution_identity(&later));

    let mut changed = later;
    changed.window_seed ^= 1;
    assert!(!first.has_same_execution_identity(&changed));
}

#[test]
fn diagnostic_wire_is_fixed_strict_and_architecture_stable() {
    for architecture in WIRE_ARCHITECTURES {
        check_diagnostic_wire(architecture);
    }
}

fn check_diagnostic_wire(architecture: Architecture) {
    let (mut plan, _) = bound_plan(CertificationTier::Smoke);
    plan.architecture = architecture;
    let diagnostic = diagnostic(&plan, 0, 1, [0; 32]);
    let encoded = diagnostic.encode(&plan).unwrap();
    assert_eq!(encoded.len(), 512);
    let verified = AttemptDiagnostic::decode(&plan, &encoded).unwrap();
    assert_eq!(verified.diagnostic(), &diagnostic);
    assert_ne!(verified.digest(), [0; 32]);
    assert_eq!(
        blake3::hash(&encoded).to_hex().as_str(),
        match architecture {
            Architecture::X86_64 =>
                "a8f460b6f1eb6bcd0590c7d9a87a237b0c0d87a4e82369596ca198517e009870",
            Architecture::Aarch64 =>
                "0221dce98ca74e97f35eaf92f251ce5a5f2d0b6b8483f9f450b90383d4c97bbd",
        }
    );

    let mut damaged = encoded.clone();
    damaged[300] ^= 1;
    assert_eq!(
        AttemptDiagnostic::decode(&plan, &damaged).unwrap_err().code,
        "SOAK_CORRUPT"
    );
    let mut reserved = encoded.clone();
    reserved[400] = 1;
    assert_eq!(
        AttemptDiagnostic::decode(&plan, &reserved)
            .unwrap_err()
            .code,
        "SOAK_CORRUPT"
    );
    let mut unknown = encoded.clone();
    unknown[8..10].copy_from_slice(&2_u16.to_le_bytes());
    assert_eq!(
        AttemptDiagnostic::decode(&plan, &unknown).unwrap_err().code,
        "SOAK_CORRUPT"
    );
    let mut trailing = encoded;
    trailing.push(0);
    assert_eq!(
        AttemptDiagnostic::decode(&plan, &trailing)
            .unwrap_err()
            .code,
        "SOAK_CORRUPT"
    );
}

#[test]
fn diagnostic_semantics_reject_secret_shaped_codes_and_inconsistent_exit_facts() {
    let (plan, _) = bound_plan(CertificationTier::Smoke);
    let mut value = diagnostic(&plan, 0, 1, [0; 32]);
    value.error_code = "contains-secret-value".into();
    assert_eq!(value.validate(&plan).unwrap_err().code, "SOAK_INVALID");
    value.error_code = "SOAK_TIMEOUT".into();
    value.stage = FailureStage::WorkerTimeout;
    assert_eq!(value.validate(&plan).unwrap_err().code, "SOAK_INVALID");
    value.timed_out = true;
    value.exit_code = Some(1);
    value.terminating_signal = Some(9);
    assert_eq!(value.validate(&plan).unwrap_err().code, "SOAK_INVALID");
}

#[test]
fn revision_parser_is_canonical() {
    let revision = "ab".repeat(20);
    let (bytes, length) = SoakPlan::parse_revision(&revision).unwrap();
    assert_eq!(length, 20);
    assert_eq!(&bytes[..20], &[0xab; 20]);
    assert_eq!(
        SoakPlan::parse_revision(&revision.to_uppercase())
            .unwrap_err()
            .code,
        "SOAK_INVALID"
    );
}

#[test]
fn durable_append_reopen_and_idempotent_retry() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let first = workload_event(&plan, &workload, 0, [0; 32], 100);
    let first_digest;
    {
        let mut store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();
        let verified = store.append(&first).unwrap();
        first_digest = verified.digest();
        assert_eq!(store.append(&first).unwrap().digest(), first_digest);
        let second = workload_event(&plan, &workload, 1, first_digest, 110);
        store.append(&second).unwrap();
        assert_eq!(store.event_count(), 2);
        let aggregate = store.aggregate().unwrap();
        assert_eq!(aggregate.operations.ingest, 4);
        assert_eq!(aggregate.operations.query, 4);
        assert_eq!(aggregate.final_database_head, 120);
        assert_eq!(aggregate.decision, CertificationDecision::SmokeOnly);
    }
    let store = SoakStore::open(&root).unwrap();
    assert_eq!(store.recovery_mode(), AuthorityRecoveryMode::UnchangedState);
    assert_eq!(store.event_count(), 2);
    assert_eq!(store.last_database_head(), Some(120));
    assert_ne!(store.previous_event_digest(), first_digest);
}

#[test]
fn authority_state_recovers_a_missing_or_corrupt_latest_slot_from_the_tail() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let mut store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();
    store
        .append(&workload_event(&plan, &workload, 0, [0; 32], 100))
        .unwrap();
    drop(store);

    let states = authority_states(&root, &plan, &workload);
    assert_eq!(states.len(), 2);
    fs::remove_file(&states[1].0).unwrap();
    let reopened = SoakStore::open(&root).unwrap();
    assert_eq!(reopened.recovery_mode(), AuthorityRecoveryMode::TailReplay);
    assert_eq!(reopened.event_count(), 1);
    drop(reopened);
    let repaired = authority_states(&root, &plan, &workload);
    assert_eq!(repaired.len(), 2);
    assert_eq!(repaired[1].1.state.progress.aggregate.event_count, 1);

    let mut damaged = fs::read(&repaired[1].0).unwrap();
    damaged[700] ^= 1;
    fs::write(&repaired[1].0, damaged).unwrap();
    let reopened = SoakStore::open(&root).unwrap();
    assert_eq!(reopened.recovery_mode(), AuthorityRecoveryMode::TailReplay);
    assert_eq!(reopened.event_count(), 1);
    drop(reopened);
    let repaired_again = authority_states(&root, &plan, &workload);
    assert_eq!(repaired_again.len(), 2);
    assert_eq!(repaired_again[1].1.state.progress.aggregate.event_count, 1);
}

#[test]
fn authority_state_unknown_member_and_both_corrupt_slots_are_distinct() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let mut store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();
    store
        .append(&workload_event(&plan, &workload, 0, [0; 32], 100))
        .unwrap();
    drop(store);
    let unknown = root.join("state/authority/operator-note");
    fs::write(&unknown, b"preserve").unwrap();
    assert_eq!(SoakStore::open(&root).unwrap_err().code, "SOAK_CORRUPT");
    assert_eq!(fs::read(&unknown).unwrap(), b"preserve");
    fs::remove_file(unknown).unwrap();

    for (path, _) in authority_states(&root, &plan, &workload) {
        let mut bytes = fs::read(&path).unwrap();
        bytes[700] ^= 1;
        fs::write(path, bytes).unwrap();
    }
    let rebuilt = SoakStore::open(&root).unwrap();
    assert_eq!(rebuilt.recovery_mode(), AuthorityRecoveryMode::FullScan);
    assert_eq!(rebuilt.event_count(), 1);
    drop(rebuilt);
    let states = authority_states(&root, &plan, &workload);
    assert_eq!(states.len(), 1);
    assert_eq!(states[0].1.state.generation, 0);
    assert_eq!(states[0].1.state.progress.aggregate.event_count, 1);
}

#[test]
fn authority_state_slot_chain_and_parity_fail_back_to_authority() {
    let temporary = tempdir().unwrap();
    let nonadjacent_root = temporary.path().join("nonadjacent");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let mut store =
        SoakStore::initialize(&nonadjacent_root, plan.clone(), workload.clone()).unwrap();
    store
        .append(&workload_event(&plan, &workload, 0, [0; 32], 100))
        .unwrap();
    drop(store);
    let states = authority_states(&nonadjacent_root, &plan, &workload);
    let mut nonadjacent = states[1].1.state.clone();
    nonadjacent.generation = 3;
    nonadjacent.previous_state_digest = states[0].1.digest;
    fs::write(
        &states[1].0,
        authority_state_wire::encode(&nonadjacent, &plan, &workload).unwrap(),
    )
    .unwrap();
    let rebuilt = SoakStore::open(&nonadjacent_root).unwrap();
    assert_eq!(rebuilt.recovery_mode(), AuthorityRecoveryMode::FullScan);
    assert_eq!(rebuilt.event_count(), 1);
    drop(rebuilt);

    let predecessor_root = temporary.path().join("predecessor");
    let mut store =
        SoakStore::initialize(&predecessor_root, plan.clone(), workload.clone()).unwrap();
    store
        .append(&workload_event(&plan, &workload, 0, [0; 32], 100))
        .unwrap();
    drop(store);
    let states = authority_states(&predecessor_root, &plan, &workload);
    let mut wrong_predecessor = states[1].1.state.clone();
    wrong_predecessor.previous_state_digest = [0x55; 32];
    fs::write(
        &states[1].0,
        authority_state_wire::encode(&wrong_predecessor, &plan, &workload).unwrap(),
    )
    .unwrap();
    let rebuilt = SoakStore::open(&predecessor_root).unwrap();
    assert_eq!(rebuilt.recovery_mode(), AuthorityRecoveryMode::FullScan);
    drop(rebuilt);

    let parity_root = temporary.path().join("parity");
    let mut store = SoakStore::initialize(&parity_root, plan.clone(), workload.clone()).unwrap();
    store
        .append(&workload_event(&plan, &workload, 0, [0; 32], 100))
        .unwrap();
    drop(store);
    let states = authority_states(&parity_root, &plan, &workload);
    let mut wrong_parity = states[1].1.state.clone();
    wrong_parity.generation = 2;
    fs::write(
        &states[1].0,
        authority_state_wire::encode(&wrong_parity, &plan, &workload).unwrap(),
    )
    .unwrap();
    let replayed = SoakStore::open(&parity_root).unwrap();
    assert_eq!(replayed.recovery_mode(), AuthorityRecoveryMode::TailReplay);
    assert_eq!(replayed.event_count(), 1);
}

#[test]
fn authority_state_permissions_symlinks_and_generation_overflow_fail_closed() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();
    drop(store);
    let states = authority_states(&root, &plan, &workload);
    let slot = &states[0].0;
    let mut permissions = fs::metadata(slot).unwrap().permissions();
    permissions.set_mode(0o644);
    fs::set_permissions(slot, permissions).unwrap();
    assert_eq!(SoakStore::open(&root).unwrap_err().code, "SOAK_INVALID");
    let mut permissions = fs::metadata(slot).unwrap().permissions();
    permissions.set_mode(0o600);
    fs::set_permissions(slot, permissions).unwrap();

    fs::remove_file(slot).unwrap();
    symlink(root.join("PLAN.bin"), slot).unwrap();
    assert_eq!(SoakStore::open(&root).unwrap_err().code, "SOAK_CORRUPT");

    let stamp = DirectoryStamp {
        device: 1,
        inode: 2,
        length: 3,
        modified_seconds: 4,
        modified_nanoseconds: 5,
        changed_seconds: 6,
        changed_nanoseconds: 7,
    };
    let terminal = AuthorityState::new(
        &plan,
        &workload,
        u64::MAX,
        [1; 32],
        AuthorityProgress::genesis(&plan).unwrap(),
        stamp,
        stamp,
    )
    .unwrap();
    assert_eq!(
        terminal
            .successor(
                &plan,
                &workload,
                [2; 32],
                AuthorityProgress::genesis(&plan).unwrap(),
                stamp,
                stamp,
            )
            .unwrap_err()
            .code,
        "SOAK_LIMIT"
    );
}

#[test]
fn accelerator_never_hides_old_event_damage_from_inspect() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let mut store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();
    let first = store
        .append(&workload_event(&plan, &workload, 0, [0; 32], 100))
        .unwrap();
    store
        .append(&workload_event(&plan, &workload, 1, first.digest(), 110))
        .unwrap();
    drop(store);
    let first_path = root.join("events/00000000000000000000.event");
    let mut damaged = fs::read(&first_path).unwrap();
    damaged[500] ^= 1;
    fs::write(&first_path, damaged).unwrap();

    let accelerated = SoakStore::open(&root).unwrap();
    assert_eq!(accelerated.event_count(), 2);
    drop(accelerated);
    assert_eq!(SoakStore::inspect(&root).unwrap_err().code, "SOAK_CORRUPT");
}

#[test]
fn aggregate_performs_the_plan_bound_full_rescan() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (mut plan, workload) = bound_plan(CertificationTier::Smoke);
    plan.authority_state.full_rescan_records = 1;
    let mut store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();
    store
        .append(&workload_event(&plan, &workload, 0, [0; 32], 100))
        .unwrap();
    assert_eq!(store.aggregate().unwrap().event_count, 1);
    drop(store);
    let states = authority_states(&root, &plan, &workload);
    let latest = &states.last().unwrap().1.state.progress;
    assert_eq!(latest.full_rescan.event_count, 1);
    assert_eq!(
        latest.full_rescan.final_event_digest,
        latest.aggregate.final_event_digest
    );
}

#[test]
fn diagnostic_attempts_chain_into_the_exact_success_attempt_and_reopen() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (mut plan, workload) = bound_plan(CertificationTier::Smoke);
    plan.limits.max_diagnostic_bytes += 512;
    plan.limits.max_control_bytes += 1_024;
    let mut store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();

    let first = diagnostic(&plan, 0, 1, [0; 32]);
    let first_verified = store.append_diagnostic(&first).unwrap();
    assert_eq!(
        store.append_diagnostic(&first).unwrap().digest(),
        first_verified.digest()
    );
    let second = diagnostic(&plan, 0, 2, first_verified.digest());
    let second_digest = store.append_diagnostic(&second).unwrap().digest();
    assert_eq!(store.diagnostic_count(), 2);
    assert_eq!(store.current_failed_attempts(), 2);

    let mut success = workload_event(&plan, &workload, 0, [0; 32], 100);
    success.attempt = 3;
    let success_digest = store.append(&success).unwrap().digest();
    assert_eq!(store.current_failed_attempts(), 0);
    let next_failure = diagnostic(&plan, 1, 1, second_digest);
    store.append_diagnostic(&next_failure).unwrap();
    drop(store);

    let store = SoakStore::open(&root).unwrap();
    assert_eq!(store.event_count(), 1);
    assert_eq!(store.previous_event_digest(), success_digest);
    assert_eq!(store.diagnostic_count(), 3);
    assert_eq!(store.current_failed_attempts(), 1);
    assert_eq!(store.last_database_head(), Some(110));
}

#[test]
fn diagnostic_and_event_attempt_gaps_or_forks_fail_without_mutation() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let mut store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();
    let first = diagnostic(&plan, 0, 1, [0; 32]);
    let first_digest = store.append_diagnostic(&first).unwrap().digest();

    let mut skipped = diagnostic(&plan, 0, 3, first_digest);
    assert_eq!(
        store.append_diagnostic(&skipped).unwrap_err().code,
        "SOAK_CONFLICT"
    );
    skipped.attempt = 2;
    skipped.previous_diagnostic_digest = [99; 32];
    assert_eq!(
        store.append_diagnostic(&skipped).unwrap_err().code,
        "SOAK_CONFLICT"
    );
    let wrong_attempt = workload_event(&plan, &workload, 0, [0; 32], 100);
    assert_eq!(
        store.append(&wrong_attempt).unwrap_err().code,
        "SOAK_CONFLICT"
    );
    assert_eq!(store.diagnostic_count(), 1);
    assert_eq!(store.event_count(), 0);
}

#[test]
fn startup_publishes_and_cleans_diagnostic_pending_tails() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    drop(SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap());
    let pending = root.join("diagnostics/.00000000000000000000-0000000001.pending");
    fs::write(
        &pending,
        diagnostic(&plan, 0, 1, [0; 32]).encode(&plan).unwrap(),
    )
    .unwrap();

    let store = SoakStore::open(&root).unwrap();
    assert_eq!(store.diagnostic_count(), 1);
    assert_eq!(store.current_failed_attempts(), 1);
    assert!(!pending.exists());
    let committed = root.join("diagnostics/00000000000000000000-0000000001.diagnostic");
    assert!(committed.exists());
    drop(store);

    fs::hard_link(&committed, &pending).unwrap();
    let store = SoakStore::open(&root).unwrap();
    assert_eq!(store.diagnostic_count(), 1);
    assert!(!pending.exists());
}

#[test]
fn pending_success_event_requires_and_consumes_the_diagnostic_attempt_prefix() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let mut store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();
    store
        .append_diagnostic(&diagnostic(&plan, 0, 1, [0; 32]))
        .unwrap();
    drop(store);

    let mut success = workload_event(&plan, &workload, 0, [0; 32], 50);
    success.attempt = 2;
    let pending = root.join("events/.00000000000000000000.pending");
    fs::write(&pending, success.encode(&plan).unwrap()).unwrap();
    let store = SoakStore::open(&root).unwrap();
    assert_eq!(store.event_count(), 1);
    assert_eq!(store.current_failed_attempts(), 0);
    assert_eq!(store.diagnostic_count(), 1);
    assert!(!pending.exists());
}

#[test]
fn committed_success_without_its_diagnostic_prefix_is_corrupt() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    drop(SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap());
    let mut success = workload_event(&plan, &workload, 0, [0; 32], 50);
    success.attempt = 2;
    fs::write(
        root.join("events/00000000000000000000.event"),
        success.encode(&plan).unwrap(),
    )
    .unwrap();
    assert_eq!(SoakStore::open(&root).unwrap_err().code, "SOAK_CORRUPT");
}

#[test]
fn corrupt_pending_diagnostic_is_preserved_and_fails_closed() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    drop(SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap());
    let pending = root.join("diagnostics/.00000000000000000000-0000000001.pending");
    let mut bytes = diagnostic(&plan, 0, 1, [0; 32]).encode(&plan).unwrap();
    bytes[300] ^= 1;
    fs::write(&pending, bytes).unwrap();

    assert_eq!(SoakStore::open(&root).unwrap_err().code, "SOAK_CORRUPT");
    assert!(pending.exists());
    assert!(
        !root
            .join("diagnostics/00000000000000000000-0000000001.diagnostic")
            .exists()
    );
}

#[test]
fn diagnostic_byte_limit_is_exact_and_retryable() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (mut plan, workload) = bound_plan(CertificationTier::Smoke);
    plan.limits.max_diagnostic_bytes = 512;
    let mut store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();
    let first = diagnostic(&plan, 0, 1, [0; 32]);
    let digest = store.append_diagnostic(&first).unwrap().digest();
    let second = diagnostic(&plan, 0, 2, digest);
    assert_eq!(
        store.append_diagnostic(&second).unwrap_err().code,
        "SOAK_LIMIT"
    );
    assert_eq!(store.diagnostic_count(), 1);
    assert_eq!(store.current_failed_attempts(), 1);
}

#[test]
fn store_rejects_a_second_writer() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let first = SoakStore::initialize(&root, plan, workload).unwrap();
    let error = SoakStore::open(&root).unwrap_err();
    assert_eq!(error.code, "SOAK_CONFLICT");
    drop(first);
    SoakStore::open(&root).unwrap();
}

#[test]
fn startup_publishes_a_complete_pending_tail() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    drop(SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap());
    let pending = root.join("events/.00000000000000000000.pending");
    fs::write(
        &pending,
        workload_event(&plan, &workload, 0, [0; 32], 9)
            .encode(&plan)
            .unwrap(),
    )
    .unwrap();

    let store = SoakStore::open(&root).unwrap();
    assert_eq!(store.event_count(), 1);
    assert!(!pending.exists());
    assert!(root.join("events/00000000000000000000.event").exists());
}

#[test]
fn startup_removes_a_matching_post_publish_pending_tail() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let mut store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();
    let event = workload_event(&plan, &workload, 0, [0; 32], 9);
    store.append(&event).unwrap();
    drop(store);
    let final_path = root.join("events/00000000000000000000.event");
    let pending = root.join("events/.00000000000000000000.pending");
    fs::hard_link(&final_path, &pending).unwrap();

    let store = SoakStore::open(&root).unwrap();
    assert_eq!(store.event_count(), 1);
    assert!(!pending.exists());
}

#[test]
fn corrupt_pending_is_fail_closed_and_preserved() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    drop(SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap());
    let pending = root.join("events/.00000000000000000000.pending");
    let mut bytes = workload_event(&plan, &workload, 0, [0; 32], 9)
        .encode(&plan)
        .unwrap();
    bytes[300] ^= 1;
    fs::write(&pending, bytes).unwrap();

    assert_eq!(SoakStore::open(&root).unwrap_err().code, "SOAK_CORRUPT");
    assert!(pending.exists());
    assert!(!root.join("events/00000000000000000000.event").exists());
}

#[test]
fn unknown_namespace_entry_is_fail_closed() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    drop(SoakStore::initialize(&root, plan, workload).unwrap());
    fs::write(root.join("unexpected"), b"operator data").unwrap();
    assert_eq!(SoakStore::open(&root).unwrap_err().code, "SOAK_CORRUPT");
    assert_eq!(fs::read(root.join("unexpected")).unwrap(), b"operator data");
}

#[test]
fn non_smoke_tier_requires_and_aggregates_full_coverage() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Initial24h);
    let mut store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();
    store
        .append(&workload_event(&plan, &workload, 0, [0; 32], 1_000))
        .unwrap();
    assert_eq!(
        store.aggregate().unwrap().decision,
        CertificationDecision::Eligible
    );
}

#[test]
fn event_chain_and_plan_limits_are_enforced() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let mut store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();
    let wrong_sequence = workload_event(&plan, &workload, 1, [7; 32], 0);
    assert_eq!(
        store.append(&wrong_sequence).unwrap_err().code,
        "SOAK_CONFLICT"
    );

    let mut insufficient = plan;
    assert_eq!(insufficient.limits.max_request_records().unwrap(), 18);
    assert_eq!(insufficient.limits.max_request_bytes().unwrap(), 9_216);
    insufficient.limits.max_control_bytes -= 1;
    assert_eq!(insufficient.validate().unwrap_err().code, "SOAK_LIMIT");

    insufficient.limits.max_control_bytes += 1;
    insufficient.limits.max_diagnostic_bytes = 511;
    assert_eq!(insufficient.validate().unwrap_err().code, "SOAK_LIMIT");
}

#[test]
fn renamed_diagnostic_gap_is_corrupt_and_preserved() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let mut store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();
    store
        .append_diagnostic(&diagnostic(&plan, 0, 1, [0; 32]))
        .unwrap();
    drop(store);
    let original = root.join("diagnostics/00000000000000000000-0000000001.diagnostic");
    let renamed = root.join("diagnostics/00000000000000000001-0000000001.diagnostic");
    fs::rename(&original, &renamed).unwrap();
    assert_eq!(SoakStore::open(&root).unwrap_err().code, "SOAK_CORRUPT");
    assert!(!original.exists());
    assert!(renamed.exists());
}

#[test]
fn runner_chains_failures_receipt_validation_and_successful_windows() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (mut plan, workload) = bound_plan(CertificationTier::Smoke);
    plan.max_window_gap_ns = 2_000_000_000;
    plan.limits.max_diagnostic_bytes = 4_096;
    plan.limits.max_control_bytes += 6_144;
    let mut store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();
    let mut executor = ScriptedExecutor {
        actions: VecDeque::from([
            ScriptedAction::RequestFailure,
            ScriptedAction::InvalidReceipt {
                head_before: 41,
                head_after: 43,
                identity: [13; 32],
            },
            ScriptedAction::Success {
                head_before: 41,
                head_after: 43,
                identity: [13; 32],
            },
            ScriptedAction::Success {
                head_before: 43,
                head_after: 44,
                identity: [13; 32],
            },
        ]),
        requests: Vec::new(),
    };

    {
        let mut runner = SoakRunner::new(&mut store);
        let RunnerStep::AttemptFailed { diagnostic, .. } =
            runner.run_next(&mut executor, 1_000).unwrap()
        else {
            panic!("first attempt must fail")
        };
        assert_eq!(
            diagnostic.diagnostic().stage,
            FailureStage::RequestPublication
        );
        let RunnerStep::AttemptFailed { diagnostic, .. } =
            runner.run_next(&mut executor, 2_000).unwrap()
        else {
            panic!("invalid receipt must fail")
        };
        assert_eq!(
            diagnostic.diagnostic().stage,
            FailureStage::ReceiptValidation
        );
        let RunnerStep::EventCommitted { request, event } =
            runner.run_next(&mut executor, 3_000).unwrap()
        else {
            panic!("third attempt must commit")
        };
        assert_eq!(request.attempt, 3);
        assert_eq!(event.event().attempt, 3);
        assert_eq!(
            event.event().request_digest,
            request.digest(&plan, &workload).unwrap()
        );
        assert_eq!(event.event().result_distribution_digest, [23; 32]);
        let RunnerStep::EventCommitted { request, event } =
            runner.run_next(&mut executor, 4_000).unwrap()
        else {
            panic!("next window must commit")
        };
        assert_eq!(request.sequence, 1);
        assert_eq!(request.attempt, 1);
        assert_eq!(request.expected_database_head, Some(43));
        assert_eq!(request.expected_database_identity_digest, Some([13; 32]));
        assert_eq!(event.event().preceding_gap_ns, 999_000_000);
    }

    assert_eq!(store.event_count(), 2);
    assert_eq!(store.diagnostic_count(), 2);
    assert_eq!(store.current_failed_attempts(), 0);
    assert_eq!(store.last_database_head(), Some(44));
    assert_eq!(store.last_database_identity_digest(), Some([13; 32]));
    drop(store);
    let reopened = SoakStore::open(&root).unwrap();
    assert_eq!(reopened.event_count(), 2);
    assert_eq!(reopened.last_finished_unix_ms(), Some(4_002));
}

#[test]
fn runner_reuses_an_older_durable_request_but_rejects_forward_time() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let older = WindowRequest::new(&plan, &workload, 0, 1, [0; 32], None, None, 1_000).unwrap();
    let mut store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();
    let mut executor = PersistedRequestExecutor { request: older };
    let RunnerStep::EventCommitted { request, .. } = SoakRunner::new(&mut store)
        .run_next(&mut executor, 2_000)
        .unwrap()
    else {
        panic!("the durable request must commit")
    };
    assert_eq!(request.issued_unix_ms, 1_000);
    assert_eq!(store.event_count(), 1);
    drop(store);

    let future_root = temporary.path().join("future");
    let future = WindowRequest::new(&plan, &workload, 0, 1, [0; 32], None, None, 3_000).unwrap();
    let mut store = SoakStore::initialize(&future_root, plan, workload).unwrap();
    let mut executor = PersistedRequestExecutor { request: future };
    assert_eq!(
        SoakRunner::new(&mut store)
            .run_next(&mut executor, 2_000)
            .unwrap_err()
            .code,
        "SOAK_INVALID"
    );
    assert_eq!(store.event_count(), 0);
    assert_eq!(store.diagnostic_count(), 0);
}

#[test]
fn runner_checks_failure_capacity_before_calling_the_executor() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (mut plan, workload) = bound_plan(CertificationTier::Smoke);
    plan.limits.max_diagnostic_bytes = 512;
    let mut store = SoakStore::initialize(&root, plan, workload).unwrap();
    let mut executor = ScriptedExecutor {
        actions: VecDeque::from([
            ScriptedAction::RequestFailure,
            ScriptedAction::RequestFailure,
        ]),
        requests: Vec::new(),
    };
    let mut runner = SoakRunner::new(&mut store);
    assert!(matches!(
        runner.run_next(&mut executor, 1_000).unwrap(),
        RunnerStep::AttemptFailed { .. }
    ));
    assert_eq!(
        runner.run_next(&mut executor, 2_000).unwrap_err().code,
        "SOAK_LIMIT"
    );
    assert_eq!(executor.requests.len(), 1);
}

#[test]
fn read_only_inspection_uses_a_shared_lock_and_never_reconciles_pending() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();
    assert_eq!(SoakStore::inspect(&root).unwrap_err().code, "SOAK_CONFLICT");
    drop(store);

    let pending = root.join("events/.00000000000000000000.pending");
    fs::write(
        &pending,
        workload_event(&plan, &workload, 0, [0; 32], 9)
            .encode(&plan)
            .unwrap(),
    )
    .unwrap();
    let inspection = SoakStore::inspect(&root).unwrap();
    assert_eq!(inspection.aggregate.event_count, 0);
    assert!(matches!(
        inspection.pending,
        Some(PendingPublication::Event {
            sequence: 0,
            attempt: 1,
            already_committed: false,
            ..
        })
    ));
    assert!(pending.exists());
    assert!(!root.join("events/00000000000000000000.event").exists());

    let reopened = SoakStore::open(&root).unwrap();
    assert_eq!(reopened.event_count(), 1);
    assert!(!pending.exists());
}

#[test]
fn worker_identity_reads_immutable_control_files_while_writer_is_locked() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();

    let identity = WorkerControlIdentity::load(&root).unwrap();
    assert_eq!(identity.plan(), &plan);
    assert_eq!(identity.workload(), &workload);
    assert_eq!(identity.plan_digest(), plan.digest().unwrap());
    assert_eq!(store.event_count(), 0);
}

#[test]
fn worker_identity_rejects_noncanonical_root_and_damaged_owner() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    drop(SoakStore::initialize(&root, plan, workload).unwrap());

    let noncanonical = root.join("events/..");
    assert_eq!(
        WorkerControlIdentity::load(&noncanonical).unwrap_err().code,
        "SOAK_INVALID"
    );
    let mut owner = fs::read(root.join("OWNER.bin")).unwrap();
    owner[31] ^= 1;
    fs::write(root.join("OWNER.bin"), owner).unwrap();
    assert_eq!(
        WorkerControlIdentity::load(&root).unwrap_err().code,
        "SOAK_CORRUPT"
    );
}

#[test]
fn read_only_inspection_validates_a_pending_diagnostic_without_publishing_it() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    drop(SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap());
    let pending = root.join("diagnostics/.00000000000000000000-0000000001.pending");
    fs::write(
        &pending,
        diagnostic(&plan, 0, 1, [0; 32]).encode(&plan).unwrap(),
    )
    .unwrap();

    let inspection = SoakStore::inspect(&root).unwrap();
    assert_eq!(inspection.diagnostic_count, 0);
    assert_eq!(inspection.current_failed_attempts, 0);
    assert!(matches!(
        inspection.pending,
        Some(PendingPublication::Diagnostic {
            sequence: 0,
            attempt: 1,
            already_committed: false,
            ..
        })
    ));
    assert!(pending.exists());
    assert!(
        !root
            .join("diagnostics/00000000000000000000-0000000001.diagnostic")
            .exists()
    );
}

#[test]
fn store_enforces_database_identity_and_exact_gap_at_the_authority_boundary() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let mut store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();
    let first = workload_event(&plan, &workload, 0, [0; 32], 100);
    let first_digest = store.append(&first).unwrap().digest();

    let mut second = workload_event(&plan, &workload, 1, first_digest, 110);
    second.operations.ingest += 1;
    second.coverage = Coverage::from_counts(second.operations);
    assert_eq!(store.append(&second).unwrap_err().code, "SOAK_INVALID");
    second = workload_event(&plan, &workload, 1, first_digest, 110);
    second.active_ns = workload.window_deadline_ms * 1_000_000 + 1;
    assert_eq!(store.append(&second).unwrap_err().code, "SOAK_INVALID");
    second = workload_event(&plan, &workload, 1, first_digest, 110);
    second.database_identity_digest = [99; 32];
    assert_eq!(store.append(&second).unwrap_err().code, "SOAK_CONFLICT");
    second.database_identity_digest = first.database_identity_digest;
    second.preceding_gap_ns = 1;
    assert_eq!(store.append(&second).unwrap_err().code, "SOAK_CONFLICT");
    assert_eq!(store.event_count(), 1);
}

#[cfg(unix)]
#[test]
fn symlink_in_events_namespace_is_rejected() {
    use std::os::unix::fs::symlink;

    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    drop(SoakStore::initialize(&root, plan, workload).unwrap());
    symlink(
        root.join("PLAN.bin"),
        root.join("events/00000000000000000000.event"),
    )
    .unwrap();
    assert_eq!(SoakStore::open(&root).unwrap_err().code, "SOAK_CORRUPT");
}

fn report_environment(plan: &SoakPlan) -> FinalReportEnvironment {
    let revision = plan.revision[..usize::from(plan.revision_bytes)]
        .iter()
        .map(|value| format!("{value:02x}"))
        .collect::<String>();
    let architecture = match plan.architecture {
        Architecture::X86_64 => "x86_64",
        Architecture::Aarch64 => "aarch64",
    };
    let roles = [
        RootRole::Control,
        RootRole::Database,
        RootRole::Backup,
        RootRole::Restore,
    ];
    FinalReportEnvironment {
        build: BuildEvidence {
            package_rust_version: "1.98.1".into(),
            rustc_release: "1.98.1".into(),
            rustc_host: format!("{architecture}-unknown-linux-gnu"),
            rustc_commit: Some("0123456789abcdef".into()),
            source_revision: Some(revision),
            source_dirty: Some(plan.dirty),
        },
        runtime: RuntimeEvidence {
            os_id: "test".into(),
            os_version_id: "1".into(),
            kernel_release: "6.1.0".into(),
            kernel_machine: architecture.into(),
            compile_target_arch: architecture.into(),
            native_execution: true,
        },
        roots: roles
            .into_iter()
            .enumerate()
            .map(|(index, role)| RootStorageEvidence {
                role,
                canonical_path_digest: Hex32::new([index as u8 + 1; 32]),
                filesystem: "overlay".into(),
                mount_source: "overlay".into(),
                mount_major_minor: format!("0:{}", index + 1),
                read_only: false,
                volatile: false,
                topology_status: StorageTopologyStatus::NotBlockDevice,
                leaf_devices: Vec::new(),
                physical_media_verified: false,
                physical_io_available: false,
            })
            .collect(),
        profile_production_ready: false,
    }
}

fn completed_report_store(
    root: &std::path::Path,
) -> (SoakPlan, WorkloadPlan, FinalReportEnvironment) {
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let environment = report_environment(&plan);
    let mut store = SoakStore::initialize(root, plan.clone(), workload.clone()).unwrap();
    let event = workload_event(&plan, &workload, 0, [0; 32], 0);
    store.append(&event).unwrap();
    drop(store);
    (plan, workload, environment)
}

#[test]
fn final_report_is_canonical_idempotent_and_fences_all_writers() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (_plan, _workload, environment) = completed_report_store(&root);

    let report = SoakStore::publish_final_report(&root, environment.clone()).unwrap();
    assert!(!report.body().verdict.certified);
    assert!(
        report
            .body()
            .verdict
            .blockers
            .contains(&ReportBlocker::SmokeTier)
    );
    assert_eq!(
        report
            .body()
            .timing
            .operation_latency
            .query
            .as_ref()
            .unwrap()
            .count,
        4
    );
    assert_eq!(
        report
            .body()
            .timing
            .operation_latency
            .write
            .as_ref()
            .unwrap()
            .count,
        3
    );
    assert_eq!(
        report
            .body()
            .timing
            .operation_latency
            .maintenance
            .as_ref()
            .unwrap()
            .count,
        2
    );
    assert_eq!(
        VerifiedFinalReport::decode(report.bytes())
            .unwrap()
            .digest(),
        report.digest()
    );
    let persisted = fs::read(root.join("report/FINAL.json")).unwrap();
    assert_eq!(persisted, report.bytes());

    let mut changed_environment = environment;
    changed_environment.build.rustc_release = "9.9.9".into();
    let repeated = SoakStore::publish_final_report(&root, changed_environment).unwrap();
    assert_eq!(repeated.bytes(), report.bytes());
    assert_eq!(SoakStore::open(&root).unwrap_err().code, "SOAK_CONFLICT");
    assert_eq!(
        WorkerControlIdentity::load(&root).unwrap_err().code,
        "SOAK_CONFLICT"
    );
    let inspection = SoakStore::inspect(&root).unwrap();
    assert!(matches!(
        inspection.report,
        ReportStatus::Sealed {
            digest,
            cleanup_pending: false,
            certified: false,
        } if digest == report.digest()
    ));
}

#[test]
fn final_report_requires_completion_final_verify_and_no_unresolved_attempt() {
    let temporary = tempdir().unwrap();
    let empty_root = temporary.path().join("empty");
    let (empty_plan, empty_workload) = bound_plan(CertificationTier::Smoke);
    let environment = report_environment(&empty_plan);
    drop(SoakStore::initialize(&empty_root, empty_plan, empty_workload).unwrap());
    assert_eq!(
        SoakStore::publish_final_report(&empty_root, environment)
            .unwrap_err()
            .code,
        "SOAK_CONFLICT"
    );

    let no_verify_root = temporary.path().join("no-verify");
    let mut workload = workload();
    workload.verify_every_windows = 0;
    let mut plan = plan(CertificationTier::Smoke);
    plan.workload_digest = workload.digest().unwrap();
    let environment = report_environment(&plan);
    let mut store = SoakStore::initialize(&no_verify_root, plan.clone(), workload.clone()).unwrap();
    store
        .append(&workload_event(&plan, &workload, 0, [0; 32], 0))
        .unwrap();
    drop(store);
    assert_eq!(
        SoakStore::publish_final_report(&no_verify_root, environment)
            .unwrap_err()
            .code,
        "SOAK_CONFLICT"
    );

    let failed_root = temporary.path().join("failed");
    let (plan, workload, environment) = completed_report_store(&failed_root);
    let mut store = SoakStore::open(&failed_root).unwrap();
    store
        .append_diagnostic(&diagnostic(&plan, 1, 1, [0; 32]))
        .unwrap();
    drop(store);
    assert_eq!(
        SoakStore::publish_final_report(&failed_root, environment)
            .unwrap_err()
            .code,
        "SOAK_CONFLICT"
    );
    assert_eq!(workload.key.id, "builtin.production");
}

#[test]
fn final_report_recovers_complete_and_truncated_owned_pending() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (plan, _workload, environment) = completed_report_store(&root);
    let report = SoakStore::publish_final_report(&root, environment.clone()).unwrap();
    let final_path = root.join("report/FINAL.json");
    let digest = Hex32::new(report.digest());
    let pending = root.join(format!("report/FINAL-{digest:?}.pending"));

    fs::rename(&final_path, &pending).unwrap();
    let recovered = SoakStore::publish_final_report(&root, environment.clone()).unwrap();
    assert_eq!(recovered.digest(), report.digest());
    assert!(final_path.exists());
    assert!(!pending.exists());

    fs::rename(&final_path, &pending).unwrap();
    fs::write(&pending, b"{\n").unwrap();
    let rebuilt = SoakStore::publish_final_report(&root, environment).unwrap();
    assert_eq!(rebuilt.digest(), report.digest());
    assert!(final_path.exists());
    assert!(!pending.exists());

    fs::hard_link(&final_path, &pending).unwrap();
    let cleaned = SoakStore::publish_final_report(&root, report_environment(&plan)).unwrap();
    assert_eq!(cleaned.digest(), report.digest());
    assert!(!pending.exists());
}

#[test]
fn final_report_reader_rejects_unknown_duplicate_and_noncanonical_json() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (_plan, _workload, environment) = completed_report_store(&root);
    let report = SoakStore::publish_final_report(&root, environment).unwrap();

    let mut value: serde_json::Value =
        serde_json::from_slice(&report.bytes()[..report.bytes().len() - 1]).unwrap();
    let mut old_minor = value.clone();
    old_minor["minor"] = serde_json::json!(0);
    let mut old_minor = serde_json::to_vec(&old_minor).unwrap();
    old_minor.push(b'\n');
    assert_eq!(
        VerifiedFinalReport::decode(&old_minor).unwrap_err().code,
        "SOAK_CORRUPT"
    );
    value
        .as_object_mut()
        .unwrap()
        .insert("unknown".into(), serde_json::json!(1));
    let mut unknown = serde_json::to_vec(&value).unwrap();
    unknown.push(b'\n');
    assert_eq!(
        VerifiedFinalReport::decode(&unknown).unwrap_err().code,
        "SOAK_CORRUPT"
    );

    let canonical = std::str::from_utf8(report.bytes()).unwrap();
    let duplicate = canonical.replacen("{\"schema\":", "{\"schema\":\"duplicate\",\"schema\":", 1);
    assert_eq!(
        VerifiedFinalReport::decode(duplicate.as_bytes())
            .unwrap_err()
            .code,
        "SOAK_CORRUPT"
    );

    let mut pretty = serde_json::to_vec_pretty(
        &serde_json::from_slice::<serde_json::Value>(&report.bytes()[..report.bytes().len() - 1])
            .unwrap(),
    )
    .unwrap();
    pretty.push(b'\n');
    assert_eq!(
        VerifiedFinalReport::decode(&pretty).unwrap_err().code,
        "SOAK_CORRUPT"
    );
}

#[test]
#[ignore = "requires persistent COGNIVIUM_SOAK_EVENT_PERFORMANCE_ROOT and report path"]
fn persistent_latency_event_publication_profile() {
    use std::path::PathBuf;
    use std::time::Instant;

    const SAMPLES: u64 = 30;
    const MAXIMUM_P95_NS: u64 = 250_000_000;
    let root = std::env::var_os("COGNIVIUM_SOAK_EVENT_PERFORMANCE_ROOT")
        .map(PathBuf::from)
        .expect("COGNIVIUM_SOAK_EVENT_PERFORMANCE_ROOT is required");
    let report = std::env::var_os("COGNIVIUM_SOAK_EVENT_PERFORMANCE_REPORT")
        .map(PathBuf::from)
        .expect("COGNIVIUM_SOAK_EVENT_PERFORMANCE_REPORT is required");
    assert!(root.is_absolute() && root.is_dir());
    assert!(report.is_absolute());
    assert!(report.parent().is_some_and(std::path::Path::is_dir));

    let temporary = tempfile::Builder::new()
        .prefix("latency-event.")
        .tempdir_in(&root)
        .unwrap();
    let (mut plan, workload) = bound_plan(CertificationTier::Smoke);
    plan.limits.max_events = 64;
    plan.limits.max_control_bytes = 64 * (WINDOW_EVENT_BYTES as u64 + WINDOW_REQUEST_BYTES as u64)
        + plan.limits.max_diagnostic_bytes * 2
        + 512
        + 512
        + 64;
    let control = temporary.path().join("control");
    let mut store = SoakStore::initialize(&control, plan.clone(), workload.clone()).unwrap();
    let mut previous = [0_u8; 32];
    let mut head = 0_u64;
    let mut samples = Vec::with_capacity(SAMPLES as usize);
    for sequence in 0..SAMPLES {
        let event = workload_event(&plan, &workload, sequence, previous, head);
        let started = Instant::now();
        let verified = store.append(&event).unwrap();
        samples.push(u64::try_from(started.elapsed().as_nanos()).unwrap());
        previous = verified.digest();
        head = event.database_head_after;
    }
    drop(store);
    assert_eq!(
        SoakStore::inspect(&control).unwrap().aggregate.event_count,
        SAMPLES
    );
    let p50 = integer_percentile(&samples, 50);
    let p95 = integer_percentile(&samples, 95);
    let p99 = integer_percentile(&samples, 99);
    assert!(p95 <= MAXIMUM_P95_NS, "durable event P95 exceeds 250 ms");
    let document = serde_json::json!({
        "schema":"cognivium-soak-latency-event-publication-v1",
        "architecture":std::env::consts::ARCH,
        "profile":"production",
        "filesystem_root":root,
        "samples":SAMPLES,
        "event_bytes":WINDOW_EVENT_BYTES,
        "durable_publication_ns":samples,
        "p50_ns":p50,
        "p95_ns":p95,
        "p99_ns":p99,
        "gate_maximum_p95_ns":MAXIMUM_P95_NS,
    });
    fs::write(report, serde_json::to_vec_pretty(&document).unwrap()).unwrap();
}

#[derive(Debug, Clone, Copy)]
struct ProcessIoCounters {
    read_syscalls: u64,
    physical_read_bytes: u64,
}

impl ProcessIoCounters {
    fn delta(self, before: Self) -> Self {
        Self {
            read_syscalls: self
                .read_syscalls
                .checked_sub(before.read_syscalls)
                .unwrap(),
            physical_read_bytes: self
                .physical_read_bytes
                .checked_sub(before.physical_read_bytes)
                .unwrap(),
        }
    }
}

fn process_io_counters() -> ProcessIoCounters {
    let contents = fs::read_to_string("/proc/self/io").unwrap();
    let value = |name: &str| {
        contents
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .unwrap()
            .trim()
            .parse::<u64>()
            .unwrap()
    };
    ProcessIoCounters {
        read_syscalls: value("syscr:"),
        physical_read_bytes: value("read_bytes:"),
    }
}

#[test]
#[ignore = "requires persistent COGNIVIUM_SOAK_AUTHORITY_PERFORMANCE_ROOT and report path"]
fn persistent_authority_accelerator_profile() {
    use std::hint::black_box;
    use std::time::Instant;

    const EVENTS: u64 = 128;
    const SAMPLES: usize = 30;
    assert_eq!(
        std::env::var("COGNIVIUM_SOAK_AUTHORITY_PROFILE").as_deref(),
        Ok("production"),
        "performance test requires an explicit production profile"
    );
    let root = std::env::var_os("COGNIVIUM_SOAK_AUTHORITY_PERFORMANCE_ROOT")
        .map(PathBuf::from)
        .expect("COGNIVIUM_SOAK_AUTHORITY_PERFORMANCE_ROOT is required");
    let report = std::env::var_os("COGNIVIUM_SOAK_AUTHORITY_PERFORMANCE_REPORT")
        .map(PathBuf::from)
        .expect("COGNIVIUM_SOAK_AUTHORITY_PERFORMANCE_REPORT is required");
    let implementation = std::env::var("COGNIVIUM_SOAK_AUTHORITY_IMPLEMENTATION")
        .expect("COGNIVIUM_SOAK_AUTHORITY_IMPLEMENTATION is required");
    assert!(root.is_absolute() && root.is_dir());
    assert!(!root.starts_with("/tmp"));
    assert!(report.is_absolute());
    assert!(report.parent().is_some_and(Path::is_dir));

    let temporary = tempfile::Builder::new()
        .prefix("authority-accelerator.")
        .tempdir_in(&root)
        .unwrap();
    let control = temporary.path().join("control");
    let (mut plan, workload) = bound_plan(CertificationTier::Smoke);
    plan.limits.max_events = 256;
    plan.limits.max_control_bytes = 128 * 1_024 * 1_024;
    let maximum_records = plan.limits.max_authority_records().unwrap();
    plan.authority_state.max_tail_records = maximum_records;
    plan.authority_state.full_rescan_records = maximum_records;
    plan.authority_state.full_rescan_active_ns = u64::MAX;
    plan.validate().unwrap();
    workload.validate_for_plan(&plan).unwrap();

    let mut store = SoakStore::initialize(&control, plan.clone(), workload.clone()).unwrap();
    let mut previous = [0_u8; 32];
    let mut head = 0_u64;
    for sequence in 0..EVENTS {
        let event = workload_event(&plan, &workload, sequence, previous, head);
        let verified = store.append(&event).unwrap();
        previous = verified.digest();
        head = event.database_head_after;
    }
    drop(store);
    let expected = SoakStore::inspect(&control).unwrap().aggregate;
    let warm = SoakStore::open(&control).unwrap();
    assert_eq!(warm.recovery_mode(), AuthorityRecoveryMode::UnchangedState);
    drop(warm);

    let mut accelerated_open_ns = Vec::with_capacity(SAMPLES);
    let mut accelerated_open_reads = Vec::with_capacity(SAMPLES);
    let mut accelerated_open_physical = Vec::with_capacity(SAMPLES);
    let mut full_inspect_ns = Vec::with_capacity(SAMPLES);
    let mut full_inspect_reads = Vec::with_capacity(SAMPLES);
    let mut full_inspect_physical = Vec::with_capacity(SAMPLES);

    let mut measure_open = || {
        let io_before = process_io_counters();
        let started = Instant::now();
        let mut opened = SoakStore::open(&control).unwrap();
        let elapsed = u64::try_from(started.elapsed().as_nanos()).unwrap();
        let io = process_io_counters().delta(io_before);
        assert_eq!(
            opened.recovery_mode(),
            AuthorityRecoveryMode::UnchangedState
        );
        assert_eq!(opened.aggregate().unwrap(), expected);
        black_box(&opened);
        accelerated_open_ns.push(elapsed);
        accelerated_open_reads.push(io.read_syscalls);
        accelerated_open_physical.push(io.physical_read_bytes);
    };
    let mut measure_inspect = || {
        let io_before = process_io_counters();
        let started = Instant::now();
        let inspected = SoakStore::inspect(&control).unwrap();
        let elapsed = u64::try_from(started.elapsed().as_nanos()).unwrap();
        let io = process_io_counters().delta(io_before);
        assert_eq!(inspected.aggregate, expected);
        black_box(&inspected);
        full_inspect_ns.push(elapsed);
        full_inspect_reads.push(io.read_syscalls);
        full_inspect_physical.push(io.physical_read_bytes);
    };
    for sample in 0..SAMPLES {
        if sample.is_multiple_of(2) {
            measure_open();
            measure_inspect();
        } else {
            measure_inspect();
            measure_open();
        }
    }

    let mut store = SoakStore::open(&control).unwrap();
    let mut aggregate_ns = Vec::with_capacity(SAMPLES);
    let mut aggregate_reads = Vec::with_capacity(SAMPLES);
    let mut aggregate_physical = Vec::with_capacity(SAMPLES);
    let mut full_scan_ns = Vec::with_capacity(SAMPLES);
    let mut full_scan_reads = Vec::with_capacity(SAMPLES);
    let mut full_scan_physical = Vec::with_capacity(SAMPLES);
    let mut measure_aggregate = || {
        let io_before = process_io_counters();
        let started = Instant::now();
        let aggregate = store.aggregate().unwrap();
        let elapsed = u64::try_from(started.elapsed().as_nanos()).unwrap();
        let io = process_io_counters().delta(io_before);
        assert_eq!(aggregate, expected);
        black_box(aggregate);
        aggregate_ns.push(elapsed);
        aggregate_reads.push(io.read_syscalls);
        aggregate_physical.push(io.physical_read_bytes);
    };
    let mut measure_full_scan = || {
        let io_before = process_io_counters();
        let started = Instant::now();
        let events = crate::store::inventory_events(&control.join("events"), &plan).unwrap();
        let diagnostics =
            crate::store::inventory_diagnostics(&control.join("diagnostics"), &plan).unwrap();
        let scan = crate::store::scan_authority(
            &control,
            &plan,
            &workload,
            events.final_count,
            diagnostics.final_count,
        )
        .unwrap();
        let elapsed = u64::try_from(started.elapsed().as_nanos()).unwrap();
        let io = process_io_counters().delta(io_before);
        assert_eq!(scan.aggregate, expected);
        black_box(scan);
        full_scan_ns.push(elapsed);
        full_scan_reads.push(io.read_syscalls);
        full_scan_physical.push(io.physical_read_bytes);
    };
    for sample in 0..SAMPLES {
        if sample.is_multiple_of(2) {
            measure_aggregate();
            measure_full_scan();
        } else {
            measure_full_scan();
            measure_aggregate();
        }
    }

    let accelerated_open_p50 = integer_percentile(&accelerated_open_ns, 50);
    let full_inspect_p50 = integer_percentile(&full_inspect_ns, 50);
    let aggregate_p50 = integer_percentile(&aggregate_ns, 50);
    let full_scan_p50 = integer_percentile(&full_scan_ns, 50);
    assert!(accelerated_open_p50 < full_inspect_p50);
    assert!(aggregate_p50 < full_scan_p50);
    assert!(
        integer_percentile(&accelerated_open_reads, 50)
            < integer_percentile(&full_inspect_reads, 50)
    );
    assert!(integer_percentile(&aggregate_reads, 50) < integer_percentile(&full_scan_reads, 50));

    let document = serde_json::json!({
        "schema":"cognivium-soak-authority-accelerator-v1",
        "implementation":implementation,
        "architecture":std::env::consts::ARCH,
        "profile":"production",
        "filesystem_root":root,
        "samples":SAMPLES,
        "event_count":EVENTS,
        "event_bytes":WINDOW_EVENT_BYTES,
        "expected_event_digest":expected.final_event_digest,
        "accelerated_open":{
            "wall_ns":accelerated_open_ns,
            "read_syscalls":accelerated_open_reads,
            "physical_read_bytes":accelerated_open_physical,
            "p50_ns":accelerated_open_p50,
            "p95_ns":integer_percentile(&accelerated_open_ns, 95),
        },
        "full_inspect":{
            "wall_ns":full_inspect_ns,
            "read_syscalls":full_inspect_reads,
            "physical_read_bytes":full_inspect_physical,
            "p50_ns":full_inspect_p50,
            "p95_ns":integer_percentile(&full_inspect_ns, 95),
        },
        "aggregate":{
            "wall_ns":aggregate_ns,
            "read_syscalls":aggregate_reads,
            "physical_read_bytes":aggregate_physical,
            "p50_ns":aggregate_p50,
            "p95_ns":integer_percentile(&aggregate_ns, 95),
        },
        "full_scan_oracle":{
            "wall_ns":full_scan_ns,
            "read_syscalls":full_scan_reads,
            "physical_read_bytes":full_scan_physical,
            "p50_ns":full_scan_p50,
            "p95_ns":integer_percentile(&full_scan_ns, 95),
        },
    });
    fs::write(report, serde_json::to_vec_pretty(&document).unwrap()).unwrap();
}

fn integer_percentile(values: &[u64], percent: usize) -> u64 {
    let mut ordered = values.to_vec();
    ordered.sort_unstable();
    let rank = (ordered.len() * percent).div_ceil(100);
    ordered[rank - 1]
}

#[test]
fn incomplete_report_pending_is_visible_but_fences_writers() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (_plan, _workload, _environment) = completed_report_store(&root);
    let expected = Hex32::new([0x55; 32]);
    let pending = root.join(format!("report/FINAL-{expected:?}.pending"));
    fs::write(&pending, b"{\n").unwrap();

    let inspection = SoakStore::inspect(&root).unwrap();
    assert!(matches!(
        inspection.report,
        ReportStatus::Pending {
            digest,
            complete: false,
        } if digest == [0x55; 32]
    ));
    assert_eq!(SoakStore::open(&root).unwrap_err().code, "SOAK_CONFLICT");
    assert!(pending.exists());
}

#[test]
fn final_report_rejects_tamper_unknown_members_and_active_writer() {
    let temporary = tempdir().unwrap();
    let locked_root = temporary.path().join("locked");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    let environment = report_environment(&plan);
    let store = SoakStore::initialize(&locked_root, plan, workload).unwrap();
    assert_eq!(
        SoakStore::publish_final_report(&locked_root, environment)
            .unwrap_err()
            .code,
        "SOAK_CONFLICT"
    );
    drop(store);

    let root = temporary.path().join("tamper");
    let (_plan, _workload, environment) = completed_report_store(&root);
    SoakStore::publish_final_report(&root, environment).unwrap();
    let path = root.join("report/FINAL.json");
    let mut bytes = fs::read(&path).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 1;
    fs::write(&path, &bytes).unwrap();
    assert_eq!(SoakStore::inspect(&root).unwrap_err().code, "SOAK_CORRUPT");
    assert_eq!(SoakStore::open(&root).unwrap_err().code, "SOAK_CORRUPT");

    let unknown_root = temporary.path().join("unknown");
    let (_plan, _workload, _environment) = completed_report_store(&unknown_root);
    fs::write(unknown_root.join("report/other.json"), b"{}\n").unwrap();
    assert_eq!(
        SoakStore::open(&unknown_root).unwrap_err().code,
        "SOAK_CORRUPT"
    );
}

#[cfg(unix)]
#[test]
fn symlink_in_report_namespace_is_rejected_without_following_it() {
    use std::os::unix::fs::symlink;

    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let (_plan, _workload, _environment) = completed_report_store(&root);
    symlink(root.join("PLAN.bin"), root.join("report/FINAL.json")).unwrap();
    assert_eq!(SoakStore::inspect(&root).unwrap_err().code, "SOAK_CORRUPT");
    assert_eq!(SoakStore::open(&root).unwrap_err().code, "SOAK_CORRUPT");
}
