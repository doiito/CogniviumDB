//! Opt-in process-exit probe, excluded from deployment builds.
use std::path::PathBuf;

use clap::Parser;
use cognivium_soak_certification::{
    AttemptDiagnostic, AuthorityStateFaultAction, AuthorityStateFaultController,
    AuthorityStateFaultPoint, FailureStage, SoakStore,
};

#[derive(Debug, Parser)]
struct Args {
    #[arg(long)]
    control_root: PathBuf,
    #[arg(long)]
    point: String,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let point: AuthorityStateFaultPoint =
        serde_json::from_value(serde_json::Value::String(args.point))?;
    let controller = AuthorityStateFaultController::default();
    controller.arm(point, 1, AuthorityStateFaultAction::Exit)?;
    let mut store = SoakStore::open_with_faults(&args.control_root, controller)?;
    let diagnostic = next_diagnostic(&store)?;
    store.append_diagnostic(&diagnostic)?;
    Err("soak authority state fault point was not reached".into())
}

fn next_diagnostic(store: &SoakStore) -> Result<AttemptDiagnostic, Box<dyn std::error::Error>> {
    let attempt = store
        .current_failed_attempts()
        .checked_add(1)
        .ok_or("soak diagnostic attempt overflows")?;
    Ok(AttemptDiagnostic {
        run_id: store.plan().run_id,
        plan_digest: store.plan_digest(),
        request_digest: [0x31; 32],
        previous_diagnostic_digest: store.previous_diagnostic_digest(),
        sequence: store.next_sequence(),
        attempt,
        stage: FailureStage::WorkerExit,
        error_code: "SOAK_WORKER_EXIT".into(),
        exit_code: Some(86),
        terminating_signal: None,
        timed_out: false,
        started_unix_ms: 1_700_000_000_000 + u64::from(attempt),
        finished_unix_ms: 1_700_000_000_001 + u64::from(attempt),
        stderr_observed_bytes: 0,
        stderr_digest: *blake3::hash(&[]).as_bytes(),
        stderr_truncated: false,
    })
}
