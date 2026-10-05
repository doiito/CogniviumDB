use std::io::Cursor;

use cognivium_soak_certification::{StderrEvidence, WINDOW_RECEIPT_BYTES, WindowOutcome};

use super::*;
use crate::capture::StdoutCapture;
use crate::tests::{plan, receipt, request, workload};

#[test]
fn fixed_exit_facts_determine_pipe_failure_priority_without_scheduler_races() {
    let workload = workload(5_000);
    let plan = plan(&workload);
    let proposed = request(&plan, &workload, 1_000);
    let mut encoded = receipt(&plan, &workload, &proposed)
        .encode(&plan, &workload, &proposed)
        .unwrap()
        .to_vec();
    encoded.push(b'x');
    let cases = [
        (
            WINDOW_RECEIPT_BYTES - 1,
            false,
            false,
            false,
            "SOAK_RECEIPT_LENGTH",
        ),
        (
            WINDOW_RECEIPT_BYTES + 1,
            false,
            false,
            false,
            "SOAK_RECEIPT_LENGTH",
        ),
        (
            WINDOW_RECEIPT_BYTES,
            true,
            false,
            false,
            "SOAK_STDERR_LIMIT",
        ),
        (WINDOW_RECEIPT_BYTES, true, true, false, "SOAK_RECEIPT_READ"),
        (
            WINDOW_RECEIPT_BYTES,
            true,
            true,
            true,
            "SOAK_PIPE_DRAIN_TIMEOUT",
        ),
    ];
    for (length, stderr_limit_exceeded, pipe_read_failed, drain_timed_out, code) in cases {
        for (exit_code, signal) in [(Some(0), None), (Some(7), None), (None, Some(15))] {
            let mut stdout = StdoutCapture::new();
            let mut reader = Cursor::new(&encoded[..length]);
            for _ in 0..4 {
                stdout.drain(&mut reader);
            }
            assert!(stdout.eof());
            let stderr = if stderr_limit_exceeded {
                StderrEvidence::new(9, *blake3::hash(b"1234").as_bytes(), true).unwrap()
            } else {
                StderrEvidence::empty()
            };
            let facts =
                AttemptProcessFacts::new(1_000, 1_002, exit_code, signal, false, stderr).unwrap();
            let observation = ExitObservation {
                facts,
                stdout,
                stderr_limit_exceeded,
                pipe_read_failed,
                drain_timed_out,
            };
            let execution = finish(&plan, &workload, proposed.clone(), observation).unwrap();
            assert_eq!(execution.request(), &proposed);
            let WindowOutcome::Failed(failure) = execution.outcome() else {
                panic!("pipe or exit failure must not complete")
            };
            assert_eq!(failure.process(), facts);
            if exit_code == Some(0) {
                assert_eq!(failure.stage(), FailureStage::ReceiptRead);
                assert_eq!(failure.error_code(), code);
            } else {
                assert_eq!(failure.stage(), FailureStage::WorkerExit);
                assert_eq!(failure.error_code(), "SOAK_WORKER_EXIT");
            }
        }
    }
}
