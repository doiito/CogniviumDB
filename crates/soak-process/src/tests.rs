use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cognivium_soak_certification::{
    Architecture, AuthorityStatePolicy, CertificationTier, ControlLimits, CoverageMinimums,
    FailureStage, OperationCounts, OperationLatencyClass, OperationLatencySet, ResourceObservation,
    SoakPlan, SoakStore, WINDOW_AUTHORITY_STATE_BYTES, WINDOW_EVENT_BYTES, WINDOW_RECEIPT_BYTES,
    WINDOW_REQUEST_BYTES, WindowExecutor, WindowOutcome, WindowReceipt, WindowRequest, WorkloadKey,
    WorkloadPlan,
};
use tempfile::tempdir;

use crate::request_store::RequestStore;
use crate::{ProcessExecutor, ProcessExecutorConfig, ProcessLimits, PublishedWorkerRequest};

fn workload(deadline_ms: u64) -> WorkloadPlan {
    WorkloadPlan {
        key: WorkloadKey {
            id: "builtin.process-test".into(),
            major: 1,
            minor: 0,
        },
        tenant_count: 2,
        embedding_dimensions: 16,
        max_backup_generations: 0,
        ingests_per_window: 1,
        current_queries_per_window: 1,
        historical_queries_per_window: 0,
        retrieval_queries_per_window: 0,
        memory_operations_per_window: 0,
        graph_queries_per_window: 0,
        verify_every_windows: 1,
        checkpoint_every_windows: 0,
        backup_every_windows: 0,
        restore_every_windows: 0,
        index_every_windows: 0,
        memory_maintenance_every_windows: 0,
        graph_maintenance_every_windows: 0,
        fault_every_windows: 0,
        max_results_per_operation: 16,
        max_text_bytes: 1_024,
        max_query_scan_rows: 1_000,
        max_query_join_rows: 100,
        max_window_operations: 3,
        window_deadline_ms: deadline_ms,
        allowed_degradation_mask: 0,
    }
}

fn plan(workload: &WorkloadPlan) -> SoakPlan {
    let max_events = 4;
    let mut revision = [0; 32];
    revision[..20].fill(17);
    SoakPlan {
        run_id: [7; 16],
        revision,
        revision_bytes: 20,
        dirty: false,
        architecture: Architecture::current().unwrap(),
        tier: CertificationTier::Smoke,
        seed: 99,
        window_target_ns: 1,
        max_window_gap_ns: 60_000_000_000,
        min_windows: 1,
        expected_formats_digest: [3; 32],
        workload_digest: workload.digest().unwrap(),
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
            max_tail_records: 4,
            full_rescan_records: 4,
            full_rescan_active_ns: 1,
        },
        coverage: CoverageMinimums::default(),
    }
}

fn request(plan: &SoakPlan, workload: &WorkloadPlan, issued: u64) -> WindowRequest {
    WindowRequest::new(plan, workload, 0, 1, [0; 32], None, None, issued).unwrap()
}

fn request_at(
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    sequence: u64,
    attempt: u32,
    issued: u64,
) -> WindowRequest {
    let first = sequence == 0;
    WindowRequest::new(
        plan,
        workload,
        sequence,
        attempt,
        if first { [0; 32] } else { [1; 32] },
        (!first).then_some(41),
        (!first).then_some([13; 32]),
        issued,
    )
    .unwrap()
}

fn receipt(plan: &SoakPlan, workload: &WorkloadPlan, request: &WindowRequest) -> WindowReceipt {
    let operations = workload
        .expected_operation_counts(request.sequence)
        .unwrap();
    WindowReceipt {
        request_digest: request.digest(plan, workload).unwrap(),
        database_head_before: 41,
        database_head_after: 43,
        started_unix_ms: request.issued_unix_ms + 1,
        finished_unix_ms: request.issued_unix_ms + 2,
        active_ns: 1_000_000,
        operations,
        operation_latency: operation_latency(operations),
        resources: ResourceObservation {
            control_bytes: 1_024,
            ..ResourceObservation::default()
        },
        oracle_digest: [11; 32],
        metrics_digest: [12; 32],
        database_identity_digest: [13; 32],
        result_distribution_digest: [14; 32],
        degradation_mask: 0,
    }
}

fn operation_latency(counts: OperationCounts) -> OperationLatencySet {
    let mut output = OperationLatencySet::default();
    for _ in 0..counts.query + counts.historical_query + counts.graph_query {
        output.record_ns(OperationLatencyClass::Query, 101).unwrap();
    }
    for _ in 0..counts.ingest + counts.memory_operation {
        output.record_ns(OperationLatencyClass::Write, 201).unwrap();
    }
    let maintenance = counts.checkpoint
        + counts.verify
        + counts.backup
        + counts.restore
        + counts.index_operation
        + counts.fault_recovery;
    for _ in 0..maintenance {
        output
            .record_ns(OperationLatencyClass::Maintenance, 301)
            .unwrap();
    }
    output
}

fn unix_ms() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

fn limits() -> ProcessLimits {
    ProcessLimits {
        poll_interval: Duration::from_millis(2),
        terminate_grace: Duration::from_millis(20),
        pipe_drain_grace: Duration::from_millis(20),
        max_stderr_bytes: 1_024,
    }
}

fn shell_config(
    script: &str,
    extra: &[&Path],
    process_limits: ProcessLimits,
) -> ProcessExecutorConfig {
    let shell = fs::canonicalize("/bin/sh").unwrap();
    let mut arguments = vec![
        OsString::from("-c"),
        OsString::from(script),
        OsString::from("soak-worker"),
    ];
    arguments.extend(extra.iter().map(|path| path.as_os_str().to_owned()));
    ProcessExecutorConfig::new(shell, arguments, Vec::new(), process_limits).unwrap()
}

fn initialized_root(
    parent: &Path,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
) -> (PathBuf, SoakStore) {
    let root = parent.join("control");
    let store = SoakStore::initialize(&root, plan.clone(), workload.clone()).unwrap();
    (root, store)
}

#[test]
fn config_rejects_noncanonical_inputs_and_redacts_arguments() {
    let secret = "DONT_PRINT_ARGUMENT_VALUE";
    let config = ProcessExecutorConfig::new(
        fs::canonicalize("/bin/sh").unwrap(),
        vec![OsString::from(secret)],
        vec!["SAFE_NAME".into()],
        limits(),
    )
    .unwrap();
    let debug = format!("{config:?}");
    assert!(!debug.contains(secret));
    assert!(debug.contains("SAFE_NAME"));

    assert!(
        ProcessExecutorConfig::new(
            PathBuf::from("relative-worker"),
            Vec::new(),
            Vec::new(),
            limits(),
        )
        .is_err()
    );
    assert!(
        ProcessExecutorConfig::new(
            fs::canonicalize("/bin/sh").unwrap(),
            Vec::new(),
            vec!["BAD-name".into()],
            limits(),
        )
        .is_err()
    );
}

#[test]
fn request_store_reuses_original_time_and_recovers_pending() {
    let temporary = tempdir().unwrap();
    let workload = workload(5_000);
    let plan = plan(&workload);
    let (root, _store) = initialized_root(temporary.path(), &plan, &workload);
    let first = request(&plan, &workload, 1_000);
    let published = RequestStore::open(&root)
        .unwrap()
        .publish_or_reuse(&plan, &workload, &first)
        .unwrap();
    assert_eq!(published.request, first);

    let later = request(&plan, &workload, 2_000);
    let reused = RequestStore::open(&root)
        .unwrap()
        .publish_or_reuse(&plan, &workload, &later)
        .unwrap();
    assert_eq!(reused.request.issued_unix_ms, 1_000);

    let pending_request =
        WindowRequest::new(&plan, &workload, 0, 2, [0; 32], None, None, 3_000).unwrap();
    let requests = root.join("state/requests");
    let pending = requests.join(".00000000000000000000-0000000002.pending");
    fs::write(&pending, pending_request.encode(&plan, &workload).unwrap()).unwrap();
    fs::set_permissions(&pending, fs::Permissions::from_mode(0o600)).unwrap();
    let recovered = RequestStore::open(&root)
        .unwrap()
        .publish_or_reuse(&plan, &workload, &pending_request)
        .unwrap();
    assert_eq!(recovered.request, pending_request);
    assert!(!pending.exists());
    assert!(
        requests
            .join("00000000000000000000-0000000002.request")
            .exists()
    );
}

#[test]
fn worker_request_is_bound_to_the_canonical_control_namespace() {
    let temporary = tempdir().unwrap();
    let workload = workload(5_000);
    let plan = plan(&workload);
    let proposed = request(&plan, &workload, unix_ms());
    let (root, _store) = initialized_root(temporary.path(), &plan, &workload);
    let published = RequestStore::open(&root)
        .unwrap()
        .publish_or_reuse(&plan, &workload, &proposed)
        .unwrap();

    let opened = PublishedWorkerRequest::open(&root, &published.path, &plan, &workload).unwrap();
    assert_eq!(opened.control_root(), root);
    assert_eq!(opened.path(), published.path);
    assert_eq!(opened.request(), &proposed);

    let escaped = temporary.path().join("escaped.request");
    fs::copy(opened.path(), &escaped).unwrap();
    assert_eq!(
        PublishedWorkerRequest::open(&root, &escaped, &plan, &workload)
            .unwrap_err()
            .code,
        "SOAK_PROCESS_INVALID"
    );
    let link = root.join("state/requests/00000000000000000001-0000000001.request");
    symlink(opened.path(), &link).unwrap();
    assert_eq!(
        PublishedWorkerRequest::open(&root, &link, &plan, &workload)
            .unwrap_err()
            .code,
        "SOAK_PROCESS_INVALID"
    );
}

#[test]
fn request_store_discards_only_known_incomplete_pending_and_rejects_unknown_entries() {
    let temporary = tempdir().unwrap();
    let workload = workload(5_000);
    let plan = plan(&workload);
    let (root, _store) = initialized_root(temporary.path(), &plan, &workload);
    let requests = root.join("state/requests");
    fs::create_dir(&requests).unwrap();
    fs::set_permissions(&requests, fs::Permissions::from_mode(0o700)).unwrap();
    let pending = requests.join(".00000000000000000000-0000000001.pending");
    fs::write(&pending, b"partial").unwrap();
    let proposed = request(&plan, &workload, 1_000);
    RequestStore::open(&root)
        .unwrap()
        .publish_or_reuse(&plan, &workload, &proposed)
        .unwrap();
    assert!(!pending.exists());

    fs::write(requests.join("operator-note"), b"keep").unwrap();
    let error = RequestStore::open(&root)
        .unwrap()
        .publish_or_reuse(&plan, &workload, &proposed)
        .unwrap_err();
    assert_eq!(error.code, "SOAK_PROCESS_CORRUPT");
    assert_eq!(fs::read(requests.join("operator-note")).unwrap(), b"keep");
}

#[test]
fn request_store_enforces_capacity_integrity_and_real_files() {
    let temporary = tempdir().unwrap();
    let workload = workload(5_000);
    let plan = plan(&workload);
    let (root, _store) = initialized_root(temporary.path(), &plan, &workload);
    let mut requests = RequestStore::open(&root).unwrap();
    for (sequence, attempt) in [(0, 1), (0, 2), (0, 3), (1, 1), (1, 2), (1, 3)] {
        requests
            .publish_or_reuse(
                &plan,
                &workload,
                &request_at(&plan, &workload, sequence, attempt, 1_000 + sequence),
            )
            .unwrap();
    }
    assert_eq!(
        requests
            .publish_or_reuse(&plan, &workload, &request_at(&plan, &workload, 2, 1, 2_000),)
            .unwrap_err()
            .code,
        "SOAK_PROCESS_LIMIT"
    );
    drop(requests);

    let final_path = root.join("state/requests/00000000000000000000-0000000001.request");
    let mut damaged = fs::read(&final_path).unwrap();
    damaged[300] ^= 1;
    fs::write(&final_path, damaged).unwrap();
    assert_eq!(
        RequestStore::open(&root)
            .unwrap()
            .publish_or_reuse(&plan, &workload, &request(&plan, &workload, 3_000))
            .unwrap_err()
            .code,
        "SOAK_PROCESS_CORRUPT"
    );

    let second = tempdir().unwrap();
    let (second_root, _second_store) = initialized_root(second.path(), &plan, &workload);
    let request_root = second_root.join("state/requests");
    fs::create_dir(&request_root).unwrap();
    fs::set_permissions(&request_root, fs::Permissions::from_mode(0o700)).unwrap();
    symlink(
        second.path().join("missing"),
        request_root.join("00000000000000000000-0000000001.request"),
    )
    .unwrap();
    assert_eq!(
        RequestStore::open(&second_root)
            .unwrap()
            .publish_or_reuse(&plan, &workload, &request(&plan, &workload, 1_000))
            .unwrap_err()
            .code,
        "SOAK_PROCESS_CORRUPT"
    );
}

#[test]
fn exact_receipt_completes_and_request_path_is_published() {
    let temporary = tempdir().unwrap();
    let workload = workload(5_000);
    let plan = plan(&workload);
    let proposed = request(&plan, &workload, unix_ms());
    let receipt_path = temporary.path().join("receipt.bin");
    fs::write(
        &receipt_path,
        receipt(&plan, &workload, &proposed)
            .encode(&plan, &workload, &proposed)
            .unwrap(),
    )
    .unwrap();
    let (root, _store) = initialized_root(temporary.path(), &plan, &workload);
    let config = shell_config(
        "if [ -n \"${HOME+x}\" ]; then exit 9; fi; \
         if [ \"$2\" != --soak-request ] || [ ! -r \"$3\" ]; then exit 8; fi; \
         if IFS= read -r ignored; then exit 7; fi; exec /bin/cat \"$1\"",
        &[&receipt_path],
        limits(),
    );
    let mut executor = ProcessExecutor::open(&root, config).unwrap();
    let execution = executor.execute(&plan, &workload, &proposed).unwrap();
    assert_eq!(execution.request(), &proposed);
    assert!(matches!(execution.outcome(), WindowOutcome::Completed(_)));
    assert!(
        root.join("state/requests/00000000000000000000-0000000001.request")
            .exists()
    );
}

#[test]
fn environment_allowlist_can_inherit_an_explicitly_named_value() {
    assert!(std::env::var_os("HOME").is_some());
    let temporary = tempdir().unwrap();
    let workload = workload(5_000);
    let plan = plan(&workload);
    let proposed = request(&plan, &workload, unix_ms());
    let receipt_path = temporary.path().join("receipt.bin");
    fs::write(
        &receipt_path,
        receipt(&plan, &workload, &proposed)
            .encode(&plan, &workload, &proposed)
            .unwrap(),
    )
    .unwrap();
    let (root, _store) = initialized_root(temporary.path(), &plan, &workload);
    let shell = fs::canonicalize("/bin/sh").unwrap();
    let config = ProcessExecutorConfig::new(
        shell,
        vec![
            OsString::from("-c"),
            OsString::from("[ -n \"${HOME+x}\" ] || exit 6; exec /bin/cat \"$1\""),
            OsString::from("soak-worker"),
            receipt_path.into_os_string(),
        ],
        vec!["HOME".into()],
        limits(),
    )
    .unwrap();
    let mut executor = ProcessExecutor::open(&root, config).unwrap();
    let execution = executor.execute(&plan, &workload, &proposed).unwrap();
    assert!(matches!(execution.outcome(), WindowOutcome::Completed(_)));
}

#[test]
fn corrupt_receipt_is_a_decode_failure() {
    let temporary = tempdir().unwrap();
    let workload = workload(5_000);
    let plan = plan(&workload);
    let proposed = request(&plan, &workload, unix_ms());
    let receipt_path = temporary.path().join("corrupt-receipt.bin");
    fs::write(&receipt_path, [0_u8; WINDOW_RECEIPT_BYTES]).unwrap();
    let (root, _store) = initialized_root(temporary.path(), &plan, &workload);
    let config = shell_config("exec /bin/cat \"$1\"", &[&receipt_path], limits());
    let mut executor = ProcessExecutor::open(&root, config).unwrap();
    let execution = executor.execute(&plan, &workload, &proposed).unwrap();
    let WindowOutcome::Failed(failure) = execution.outcome() else {
        panic!("corrupt receipt must fail")
    };
    assert_eq!(failure.stage(), FailureStage::ReceiptDecode);
    assert_eq!(failure.error_code(), "SOAK_RECEIPT_DECODE");
}

#[test]
fn missing_program_and_already_expired_request_do_not_escape_typed_failures() {
    let temporary = tempdir().unwrap();
    let workload = workload(100);
    let plan = plan(&workload);
    let (root, _store) = initialized_root(temporary.path(), &plan, &workload);

    let copied_worker = temporary.path().join("worker");
    fs::copy(fs::canonicalize("/bin/sh").unwrap(), &copied_worker).unwrap();
    fs::set_permissions(&copied_worker, fs::Permissions::from_mode(0o700)).unwrap();
    let spawn_config = ProcessExecutorConfig::new(
        copied_worker.clone(),
        vec![OsString::from("-c"), OsString::from("exit 0")],
        Vec::new(),
        limits(),
    )
    .unwrap();
    fs::remove_file(&copied_worker).unwrap();
    let proposed = request(&plan, &workload, unix_ms());
    let mut executor = ProcessExecutor::open(&root, spawn_config).unwrap();
    let execution = executor.execute(&plan, &workload, &proposed).unwrap();
    let WindowOutcome::Failed(failure) = execution.outcome() else {
        panic!("missing worker must fail")
    };
    assert_eq!(failure.stage(), FailureStage::WorkerSpawn);
    assert_eq!(failure.error_code(), "SOAK_WORKER_SPAWN");

    let second = tempdir().unwrap();
    let (second_root, _second_store) = initialized_root(second.path(), &plan, &workload);
    let marker = second.path().join("spawned");
    let expired = request(&plan, &workload, unix_ms().saturating_sub(200));
    let config = shell_config(": > \"$1\"", &[&marker], limits());
    let mut executor = ProcessExecutor::open(&second_root, config).unwrap();
    let execution = executor.execute(&plan, &workload, &expired).unwrap();
    let WindowOutcome::Failed(failure) = execution.outcome() else {
        panic!("expired request must fail")
    };
    assert_eq!(failure.stage(), FailureStage::WorkerTimeout);
    assert!(!marker.exists());
}

#[test]
fn inherited_descendant_pipe_is_bounded_and_killed_as_a_group() {
    let temporary = tempdir().unwrap();
    let workload = workload(5_000);
    let plan = plan(&workload);
    let proposed = request(&plan, &workload, unix_ms());
    let (root, _store) = initialized_root(temporary.path(), &plan, &workload);
    let config = shell_config("(/bin/sleep 5) & exit 0", &[], limits());
    let mut executor = ProcessExecutor::open(&root, config).unwrap();
    let before = std::time::Instant::now();
    let execution = executor.execute(&plan, &workload, &proposed).unwrap();
    assert!(before.elapsed() < Duration::from_secs(1));
    let WindowOutcome::Failed(failure) = execution.outcome() else {
        panic!("inherited pipe must fail")
    };
    assert_eq!(failure.stage(), FailureStage::ReceiptRead);
    assert_eq!(failure.error_code(), "SOAK_PIPE_DRAIN_TIMEOUT");
}

#[test]
fn output_lengths_exit_and_stderr_limits_are_typed_failures() {
    let cases = [
        (
            "exec /bin/cat \"$1\"",
            WINDOW_RECEIPT_BYTES - 1,
            FailureStage::ReceiptRead,
            "SOAK_RECEIPT_LENGTH",
            limits(),
        ),
        (
            "/bin/cat \"$1\"; printf x",
            WINDOW_RECEIPT_BYTES,
            FailureStage::ReceiptRead,
            "SOAK_RECEIPT_LENGTH",
            limits(),
        ),
        (
            "exit 7",
            WINDOW_RECEIPT_BYTES,
            FailureStage::WorkerExit,
            "SOAK_WORKER_EXIT",
            limits(),
        ),
        (
            "kill -TERM $$",
            WINDOW_RECEIPT_BYTES,
            FailureStage::WorkerExit,
            "SOAK_WORKER_EXIT",
            limits(),
        ),
        (
            "printf 123456789 >&2; exec /bin/cat \"$1\"",
            WINDOW_RECEIPT_BYTES,
            FailureStage::ReceiptRead,
            "SOAK_STDERR_LIMIT",
            ProcessLimits {
                max_stderr_bytes: 4,
                ..limits()
            },
        ),
    ];
    for (ordinal, (script, receipt_len, stage, code, process_limits)) in
        cases.into_iter().enumerate()
    {
        let temporary = tempdir().unwrap();
        let workload = workload(5_000);
        let plan = plan(&workload);
        let proposed = request(&plan, &workload, unix_ms());
        let receipt_path = temporary.path().join(format!("receipt-{ordinal}.bin"));
        let encoded = receipt(&plan, &workload, &proposed)
            .encode(&plan, &workload, &proposed)
            .unwrap();
        fs::write(&receipt_path, &encoded[..receipt_len]).unwrap();
        let (root, _store) = initialized_root(temporary.path(), &plan, &workload);
        let config = shell_config(script, &[&receipt_path], process_limits);
        let mut executor = ProcessExecutor::open(&root, config).unwrap();
        let execution = executor.execute(&plan, &workload, &proposed).unwrap();
        let WindowOutcome::Failed(failure) = execution.outcome() else {
            panic!("case {ordinal} must fail")
        };
        assert_eq!(failure.stage(), stage, "case {ordinal}");
        assert_eq!(failure.error_code(), code, "case {ordinal}");
    }
}

#[test]
fn unbounded_stdout_is_cut_off_without_unbounded_collection() {
    let temporary = tempdir().unwrap();
    let workload = workload(5_000);
    let plan = plan(&workload);
    let proposed = request(&plan, &workload, unix_ms());
    let (root, _store) = initialized_root(temporary.path(), &plan, &workload);
    let config = shell_config("while :; do printf 0123456789; done", &[], limits());
    let mut executor = ProcessExecutor::open(&root, config).unwrap();
    let before = std::time::Instant::now();
    let execution = executor.execute(&plan, &workload, &proposed).unwrap();
    assert!(before.elapsed() < Duration::from_secs(1));
    let WindowOutcome::Failed(failure) = execution.outcome() else {
        panic!("unbounded stdout must fail")
    };
    assert_eq!(failure.stage(), FailureStage::WorkerExit);
    assert_eq!(failure.error_code(), "SOAK_WORKER_EXIT");
}

#[test]
fn deadline_terminates_the_process_group_and_reports_timeout() {
    let temporary = tempdir().unwrap();
    let workload = workload(100);
    let plan = plan(&workload);
    let proposed = request(&plan, &workload, unix_ms());
    let (root, _store) = initialized_root(temporary.path(), &plan, &workload);
    let config = shell_config("trap '' TERM; exec /bin/sleep 5", &[], limits());
    let mut executor = ProcessExecutor::open(&root, config).unwrap();
    let before = std::time::Instant::now();
    let execution = executor.execute(&plan, &workload, &proposed).unwrap();
    assert!(before.elapsed() < Duration::from_secs(2));
    let WindowOutcome::Failed(failure) = execution.outcome() else {
        panic!("deadline must fail")
    };
    assert_eq!(failure.stage(), FailureStage::WorkerTimeout);
    assert_eq!(failure.error_code(), "SOAK_WORKER_TIMEOUT");
    assert!(failure.process().timed_out());
}

#[test]
fn operation_count_fixture_remains_bound_to_the_workload() {
    let workload = workload(5_000);
    assert_eq!(
        workload.expected_operation_counts(0).unwrap(),
        OperationCounts {
            ingest: 1,
            query: 1,
            verify: 1,
            process_restart: 1,
            ..OperationCounts::default()
        }
    );
}
