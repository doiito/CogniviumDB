use super::*;

fn removed_worker_config(root: &Path) -> ProcessExecutorConfig {
    let copied_worker = root.join("worker");
    fs::copy(fs::canonicalize("/bin/sh").unwrap(), &copied_worker).unwrap();
    fs::set_permissions(&copied_worker, fs::Permissions::from_mode(0o700)).unwrap();
    let config = ProcessExecutorConfig::new(
        copied_worker.clone(),
        vec![OsString::from("-c"), OsString::from("exit 0")],
        Vec::new(),
        limits(),
    )
    .unwrap();
    fs::remove_file(&copied_worker).unwrap();
    config
}

fn already_expired(plan: &SoakPlan, workload: &WorkloadPlan) -> WindowRequest {
    let elapsed = workload.window_deadline_ms.checked_add(1).unwrap();
    let issued = unix_ms().checked_sub(elapsed).unwrap();
    let request = request(plan, workload, issued);
    assert!(request.deadline_unix_ms < unix_ms());
    request
}

fn assert_timeout(
    execution: &cognivium_soak_certification::WindowExecution,
    request: &WindowRequest,
) {
    assert_eq!(execution.request(), request);
    let WindowOutcome::Failed(failure) = execution.outcome() else {
        panic!("expired request must fail")
    };
    assert_eq!(failure.stage(), FailureStage::WorkerTimeout);
    assert_eq!(failure.error_code(), "SOAK_WORKER_TIMEOUT");
    assert!(failure.process().timed_out());
    assert_eq!(failure.process().exit_code(), None);
    assert_eq!(failure.process().terminating_signal(), None);
}

#[test]
fn missing_program_is_spawn_failure_for_a_live_request() {
    let temporary = tempdir().unwrap();
    // This tests spawn error classification, not a filesystem latency SLA.
    // Request publication still performs the real file/directory syncs.
    let workload = workload(60_000);
    let plan = plan(&workload);
    let (root, _store) = initialized_root(temporary.path(), &plan, &workload);
    let config = removed_worker_config(temporary.path());
    let mut executor = ProcessExecutor::open(&root, config).unwrap();
    let proposed = request(&plan, &workload, unix_ms());
    let execution = executor.execute(&plan, &workload, &proposed).unwrap();
    assert_eq!(execution.request(), &proposed);
    let WindowOutcome::Failed(failure) = execution.outcome() else {
        panic!("missing worker must fail")
    };
    assert_eq!(failure.stage(), FailureStage::WorkerSpawn);
    assert_eq!(failure.error_code(), "SOAK_WORKER_SPAWN");
    assert!(!failure.process().timed_out());
    assert_eq!(failure.process().exit_code(), None);
    assert_eq!(failure.process().terminating_signal(), None);
    assert!(failure.process().started_unix_ms() >= proposed.issued_unix_ms);
    assert!(failure.process().finished_unix_ms() <= proposed.deadline_unix_ms);
}

#[test]
fn already_expired_request_does_not_spawn_a_worker() {
    let temporary = tempdir().unwrap();
    let workload = workload(100);
    let plan = plan(&workload);
    let (root, _store) = initialized_root(temporary.path(), &plan, &workload);
    let marker = temporary.path().join("spawned");
    let config = shell_config(": > \"$1\"", &[&marker], limits());
    let mut executor = ProcessExecutor::open(&root, config).unwrap();
    let proposed = already_expired(&plan, &workload);
    let execution = executor.execute(&plan, &workload, &proposed).unwrap();
    assert_timeout(&execution, &proposed);
    assert!(!marker.exists());
}

#[test]
fn expired_deadline_precedes_a_missing_program() {
    let temporary = tempdir().unwrap();
    let workload = workload(100);
    let plan = plan(&workload);
    let (root, _store) = initialized_root(temporary.path(), &plan, &workload);
    let config = removed_worker_config(temporary.path());
    let mut executor = ProcessExecutor::open(&root, config).unwrap();
    let proposed = already_expired(&plan, &workload);
    let execution = executor.execute(&plan, &workload, &proposed).unwrap();
    assert_timeout(&execution, &proposed);
}
