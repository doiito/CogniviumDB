use std::collections::VecDeque;
use std::fs;
use std::sync::Arc;

use cognivium_common::Result;
use tempfile::tempdir;

use crate::{
    Architecture, AttemptDiagnostic, AttemptProcessFacts, BuildEvidence, CertificationDecision,
    CertificationTier, CompletedWindow, ControlLimits, Coverage, CoverageMinimums, FailureStage,
    FinalReportEnvironment, Hex32, OperationCounts, OperationLatencyClass, OperationLatencySet,
    PendingPublication, ReportBlocker, ReportStatus, ResourceObservation, RootRole,
    RootStorageEvidence, RunnerStep, RuntimeEvidence, SoakEvent, SoakPlan, SoakRunner, SoakStore,
    StderrEvidence, StorageTopologyStatus, VerifiedFinalReport, WINDOW_EVENT_BYTES,
    WINDOW_RECEIPT_BYTES, WINDOW_REQUEST_BYTES, WindowExecution, WindowExecutor, WindowFailure,
    WindowReceipt, WindowRequest, WorkerControlIdentity, WorkloadKey, WorkloadPlan,
    WorkloadProvider, WorkloadRegistry,
};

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
                + 2 * 1_024,
            max_diagnostic_bytes: 1_024,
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

#[test]
fn wire_is_a_fixed_cross_architecture_golden() {
    let plan = plan(CertificationTier::Smoke);
    let encoded_plan = plan.encode().unwrap();
    let encoded_event = event(&plan, 0, [0; 32], 42, false).encode(&plan).unwrap();
    assert_eq!(encoded_plan.len(), 512);
    assert_eq!(encoded_event.len(), WINDOW_EVENT_BYTES);
    assert_eq!(
        *blake3::hash(&encoded_plan).as_bytes(),
        [
            40, 246, 107, 98, 184, 204, 77, 58, 150, 143, 201, 55, 114, 85, 23, 251, 127, 232, 165,
            160, 236, 193, 154, 59, 189, 79, 165, 7, 245, 99, 11, 112,
        ]
    );
    assert_eq!(
        *blake3::hash(&encoded_event).as_bytes(),
        [
            133, 169, 225, 239, 53, 163, 27, 25, 95, 100, 39, 240, 9, 3, 81, 223, 24, 179, 183,
            196, 199, 221, 160, 203, 157, 102, 170, 205, 136, 234, 51, 119,
        ]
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
    let mut workload = workload();
    workload.window_deadline_ms = 86_400_000;
    let mut plan = plan(CertificationTier::Initial24h);
    plan.workload_digest = workload.digest().unwrap();
    let request = WindowRequest::new(&plan, &workload, 0, 1, [0; 32], None, None, 1_000).unwrap();
    let request_bytes = request.encode(&plan, &workload).unwrap();
    assert_eq!(request_bytes.len(), 512);
    assert_eq!(
        WindowRequest::decode(&plan, &workload, &request_bytes).unwrap(),
        request
    );
    assert_eq!(
        *blake3::hash(&request_bytes).as_bytes(),
        [
            166, 61, 15, 198, 14, 144, 111, 42, 96, 104, 196, 98, 235, 108, 238, 0, 236, 158, 238,
            140, 137, 255, 224, 33, 17, 169, 152, 55, 193, 152, 238, 170,
        ]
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
        *blake3::hash(&receipt_bytes).as_bytes(),
        [
            22, 132, 136, 50, 60, 53, 2, 229, 70, 92, 233, 154, 230, 48, 221, 104, 200, 228, 227,
            126, 63, 196, 98, 251, 36, 35, 247, 240, 105, 224, 213, 198,
        ]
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
    let (plan, _) = bound_plan(CertificationTier::Smoke);
    let diagnostic = diagnostic(&plan, 0, 1, [0; 32]);
    let encoded = diagnostic.encode(&plan).unwrap();
    assert_eq!(encoded.len(), 512);
    let verified = AttemptDiagnostic::decode(&plan, &encoded).unwrap();
    assert_eq!(verified.diagnostic(), &diagnostic);
    assert_ne!(verified.digest(), [0; 32]);
    assert_eq!(
        *blake3::hash(&encoded).as_bytes(),
        [
            192, 191, 97, 22, 36, 215, 143, 16, 168, 198, 102, 170, 128, 0, 164, 153, 211, 211, 0,
            222, 79, 82, 58, 204, 2, 9, 216, 26, 40, 195, 254, 59,
        ]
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
    assert_eq!(store.event_count(), 2);
    assert_eq!(store.last_database_head(), Some(120));
    assert_ne!(store.previous_event_digest(), first_digest);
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
