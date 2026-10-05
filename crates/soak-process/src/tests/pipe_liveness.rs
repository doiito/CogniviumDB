use super::*;

fn execute_overflow(
    script: &str,
    process_limits: ProcessLimits,
) -> cognivium_soak_certification::WindowFailure {
    let temporary = tempdir().unwrap();
    let workload = workload(5_000);
    let plan = plan(&workload);
    let (root, _store) = initialized_root(temporary.path(), &plan, &workload);
    let config = shell_config(script, &[], process_limits);
    let mut executor = ProcessExecutor::open(&root, config).unwrap();
    let proposed = request(&plan, &workload, unix_ms());
    let before = std::time::Instant::now();
    let execution = executor.execute(&plan, &workload, &proposed).unwrap();
    assert!(before.elapsed() < Duration::from_secs(1));
    assert_eq!(execution.request(), &proposed);
    let WindowOutcome::Failed(failure) = execution.outcome() else {
        panic!("output overflow must fail")
    };
    assert_eq!(failure.stage(), FailureStage::WorkerExit);
    assert_eq!(failure.error_code(), "SOAK_WORKER_EXIT");
    assert!(!failure.process().timed_out());
    assert_eq!(failure.process().exit_code(), None);
    failure.clone()
}

#[test]
fn live_stderr_overflow_is_terminated_with_exact_prefix_evidence() {
    let failure = execute_overflow(
        "printf 123456789 >&2; exec /bin/sleep 5",
        ProcessLimits {
            max_stderr_bytes: 4,
            ..limits()
        },
    );
    assert_eq!(failure.process().terminating_signal(), Some(15));
    let stderr = failure.process().stderr();
    assert_eq!(stderr.observed_bytes(), 9);
    assert_eq!(stderr.digest(), *blake3::hash(b"1234").as_bytes());
    assert!(stderr.truncated());
}

#[test]
fn high_rate_binary_stdout_cannot_starve_supervision() {
    let failure = execute_overflow("trap '' TERM; exec /bin/cat /dev/zero", limits());
    assert_eq!(failure.process().terminating_signal(), Some(9));
    assert_eq!(
        failure.process().stderr(),
        cognivium_soak_certification::StderrEvidence::empty()
    );
}

#[test]
fn dual_pipe_flood_cannot_starve_kill_or_stderr_evidence() {
    let failure = execute_overflow(
        "trap '' TERM; printf ready >&2; (/bin/cat /dev/zero >&2) & exec /bin/cat /dev/zero",
        ProcessLimits {
            max_stderr_bytes: 4,
            ..limits()
        },
    );
    assert_eq!(failure.process().terminating_signal(), Some(9));
    let stderr = failure.process().stderr();
    assert!(stderr.observed_bytes() >= 5);
    assert_eq!(stderr.digest(), *blake3::hash(b"read").as_bytes());
    assert!(stderr.truncated());
}
