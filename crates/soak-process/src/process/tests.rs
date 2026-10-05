use std::ffi::OsString;
use std::fs;

use super::*;
use crate::ProcessLimits;
use crate::tests::{plan, request, workload};

#[test]
fn active_deadline_reaps_a_started_worker_that_ignores_term() {
    let temporary = tempfile::tempdir().unwrap();
    let marker = temporary.path().join("started");
    let config = ProcessExecutorConfig::new(
        fs::canonicalize("/bin/sh").unwrap(),
        vec![
            OsString::from("-c"),
            OsString::from("trap '' TERM; printf started > \"$1\"; exec /bin/sleep 5"),
            OsString::from("soak-worker"),
            marker.clone().into_os_string(),
        ],
        Vec::new(),
        ProcessLimits {
            poll_interval: Duration::from_millis(2),
            terminate_grace: Duration::from_millis(20),
            pipe_drain_grace: Duration::from_millis(20),
            max_stderr_bytes: 1_024,
        },
    )
    .unwrap();
    let workload = workload(500);
    let plan = plan(&workload);
    // This shell does not consume the request argument. Durable publication is
    // tested through ProcessExecutor; here the admission budget is still live.
    let request_path = temporary.path().join("unused-request-argument");
    let request = request(&plan, &workload, unix_time_ms().unwrap());
    let before = Instant::now();
    let outcome = run_worker(&config, &request_path, &request).unwrap();
    assert!(before.elapsed() < Duration::from_secs(2));
    let WorkerRun::Failed { kind, facts } = outcome else {
        panic!("active deadline must fail")
    };
    assert_eq!(kind, RunFailureKind::Timeout);
    assert!(facts.timed_out());
    assert_eq!(fs::read(&marker).unwrap(), b"started");
    assert_eq!(facts.exit_code(), None);
    assert_eq!(facts.terminating_signal(), Some(9));
    assert!(facts.started_unix_ms() >= request.issued_unix_ms);
    assert!(facts.started_unix_ms() < request.deadline_unix_ms);
    assert!(facts.finished_unix_ms() >= request.deadline_unix_ms);
}
