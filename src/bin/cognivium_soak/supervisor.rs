use std::ffi::OsString;
use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cognivium_soak_certification::{
    Architecture, AuthorityRecoveryMode, CertificationDecision, CertificationTier, FailureStage,
    RunnerStep, SoakRunner, SoakStore,
};
use cognivium_soak_process::{ProcessExecutor, ProcessExecutorConfig, ProcessLimits};

use crate::cli::RunArgs;
use crate::error::{AppError, Result};
use crate::identity::hex;
use crate::paths::RuntimeRoots;
use crate::profile;
use crate::runtime_config::{RuntimeConfig, validate_expected_formats};

pub fn run(args: &RunArgs) -> Result<()> {
    let roots = RuntimeRoots::existing(&args.roots)?;
    let sparse = args.roots.learned_sparse.load(&Default::default())?;
    if sparse.is_some() {
        cognivium_learned_sparse_fastembed::require_native_privacy()?;
    }
    let mut store = SoakStore::open_checked(&roots.control, |plan, workload| {
        validate_expected_formats(plan)?;
        RuntimeConfig::new(&roots, workload, sparse.clone())
            .and_then(|runtime| runtime.validate_plan(plan))
            .map_err(cognivium_common::StableError::from)
    })?;
    let authority_recovery = store.recovery_mode();
    profile::validate_for_plan(store.plan(), store.workload())?;
    profile::ensure_execution_ready(store.workload())?;
    if roots.volatile_test_only && store.plan().tier != CertificationTier::Smoke {
        roots.reject_volatile()?;
    }
    if store.plan().architecture
        != Architecture::current()
            .ok_or_else(|| AppError::invalid("supervisor architecture is unsupported"))?
    {
        return Err(AppError::invalid(
            "supervisor architecture differs from the plan",
        ));
    }
    let program = worker_program(args.worker_program.as_deref())?;
    let fixed_arguments = worker_arguments(&roots, args.roots.learned_sparse.path());
    let process_config = ProcessExecutorConfig::new(
        program,
        fixed_arguments,
        worker_environment(&args.inherit_env, sparse.is_some()),
        ProcessLimits {
            poll_interval: Duration::from_millis(args.poll_interval_ms),
            terminate_grace: Duration::from_millis(args.terminate_grace_ms),
            pipe_drain_grace: Duration::from_millis(args.pipe_drain_grace_ms),
            max_stderr_bytes: args.max_stderr_bytes,
        },
    )?;
    let mut executor = ProcessExecutor::open(&roots.control, process_config)?;
    let mut invocation_attempts = 0_u64;

    loop {
        let aggregate = store.aggregate()?;
        if complete(store.plan().tier, store.plan().min_windows, &aggregate) {
            print_summary(&aggregate, roots.volatile_test_only, authority_recovery)?;
            return Ok(());
        }
        if args
            .max_attempts
            .is_some_and(|maximum| invocation_attempts >= maximum)
        {
            return Err(AppError::limit(
                "this supervisor invocation reached --max-attempts before completion",
            ));
        }
        let issued = unix_ms()?;
        let step = SoakRunner::new(&mut store).run_next(&mut executor, issued)?;
        invocation_attempts = invocation_attempts
            .checked_add(1)
            .ok_or_else(|| AppError::limit("supervisor attempt count overflows"))?;
        print_step(&step, authority_recovery)?;
    }
}

fn worker_environment(explicit: &[String], sparse_enabled: bool) -> Vec<String> {
    let mut names = explicit.to_vec();
    let required = cognivium_learned_sparse_fastembed::NATIVE_TELEMETRY_OPT_OUT;
    if sparse_enabled && !names.iter().any(|name| name == required) {
        names.push(required.to_owned());
    }
    names
}

fn complete(
    tier: CertificationTier,
    min_windows: u64,
    aggregate: &cognivium_soak_certification::SoakAggregate,
) -> bool {
    match tier {
        CertificationTier::Smoke => aggregate.event_count >= min_windows,
        _ => aggregate.decision == CertificationDecision::Eligible,
    }
}

fn worker_program(override_path: Option<&Path>) -> Result<std::path::PathBuf> {
    let path = match override_path {
        Some(path) => path.to_path_buf(),
        None => std::env::current_exe().map_err(|error| {
            AppError::new(
                "SOAK_COMMAND_IO",
                format!("resolve current executable: {error}"),
            )
        })?,
    };
    let canonical = fs::canonicalize(&path).map_err(|error| {
        AppError::new(
            "SOAK_COMMAND_IO",
            format!("resolve worker executable: {error}"),
        )
    })?;
    if canonical != path {
        return Err(AppError::invalid(
            "worker executable path must be canonical and contain no symlink",
        ));
    }
    Ok(canonical)
}

fn worker_arguments(roots: &RuntimeRoots, sparse_config_path: Option<&Path>) -> Vec<OsString> {
    let mut arguments = vec![
        OsString::from("worker"),
        OsString::from("--control-root"),
        roots.control.as_os_str().to_owned(),
        OsString::from("--database-root"),
        roots.database.as_os_str().to_owned(),
        OsString::from("--backup-root"),
        roots.backups.as_os_str().to_owned(),
        OsString::from("--restore-root"),
        roots.restores.as_os_str().to_owned(),
    ];
    if let Some(path) = sparse_config_path {
        arguments.push(OsString::from("--learned-sparse-config"));
        arguments.push(path.as_os_str().to_owned());
    }
    arguments
}

fn print_step(step: &RunnerStep, authority_recovery: AuthorityRecoveryMode) -> Result<()> {
    let value = match step {
        RunnerStep::EventCommitted { request, event } => serde_json::json!({
            "status":"event_committed",
            "sequence":request.sequence,
            "attempt":request.attempt,
            "event_digest":hex(&event.digest()),
            "database_head":event.event().database_head_after,
            "active_ns":event.event().active_ns,
            "authority_recovery":recovery_mode_name(authority_recovery),
        }),
        RunnerStep::AttemptFailed {
            request,
            diagnostic,
        } => {
            let diagnostic = diagnostic.diagnostic();
            serde_json::json!({
                "status":"attempt_failed",
                "sequence":request.sequence,
                "attempt":request.attempt,
                "stage":failure_stage_name(diagnostic.stage),
                "error_code":diagnostic.error_code,
                "exit_code":diagnostic.exit_code,
                "terminating_signal":diagnostic.terminating_signal,
                "timed_out":diagnostic.timed_out,
                "stderr_bytes":diagnostic.stderr_observed_bytes,
                "authority_recovery":recovery_mode_name(authority_recovery),
            })
        }
    };
    println!("{}", serde_json::to_string(&value)?);
    Ok(())
}

fn print_summary(
    aggregate: &cognivium_soak_certification::SoakAggregate,
    volatile_test_only: bool,
    authority_recovery: AuthorityRecoveryMode,
) -> Result<()> {
    let value = serde_json::json!({
        "status":"complete",
        "event_count":aggregate.event_count,
        "active_ns":aggregate.active_ns,
        "database_head":aggregate.final_database_head,
        "decision":decision_name(aggregate.decision),
        "eligible":aggregate.decision == CertificationDecision::Eligible,
        "certified":false,
        "volatile_test_only":volatile_test_only,
        "final_event_digest":hex(&aggregate.final_event_digest),
        "authority_recovery":recovery_mode_name(authority_recovery),
    });
    println!("{}", serde_json::to_string(&value)?);
    Ok(())
}

const fn recovery_mode_name(mode: AuthorityRecoveryMode) -> &'static str {
    match mode {
        AuthorityRecoveryMode::FullScan => "full_scan",
        AuthorityRecoveryMode::TailReplay => "tail_replay",
        AuthorityRecoveryMode::UnchangedState => "unchanged_state",
    }
}

fn unix_ms() -> Result<u64> {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| AppError::invalid("system clock is before the Unix epoch"))?
            .as_millis(),
    )
    .map_err(|_| AppError::limit("Unix time exceeds u64 milliseconds"))
}

const fn failure_stage_name(stage: FailureStage) -> &'static str {
    match stage {
        FailureStage::RequestPublication => "request_publication",
        FailureStage::WorkerSpawn => "worker_spawn",
        FailureStage::WorkerWait => "worker_wait",
        FailureStage::WorkerTimeout => "worker_timeout",
        FailureStage::WorkerExit => "worker_exit",
        FailureStage::ReceiptRead => "receipt_read",
        FailureStage::ReceiptDecode => "receipt_decode",
        FailureStage::ReceiptValidation => "receipt_validation",
        FailureStage::EventPublication => "event_publication",
    }
}

const fn decision_name(decision: CertificationDecision) -> &'static str {
    match decision {
        CertificationDecision::SmokeOnly => "smoke_only",
        CertificationDecision::Incomplete => "incomplete",
        CertificationDecision::Eligible => "eligible",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn sparse_worker_inherits_only_the_required_privacy_flag_once() {
        let flag = cognivium_learned_sparse_fastembed::NATIVE_TELEMETRY_OPT_OUT.to_owned();
        assert!(worker_environment(&[], false).is_empty());
        assert_eq!(worker_environment(&[], true), vec![flag.clone()]);
        let explicit = vec!["PATH".to_owned(), flag];
        assert_eq!(worker_environment(&explicit, true), explicit);
        assert_eq!(worker_environment(&explicit, false), explicit);
    }

    #[test]
    fn worker_configuration_path_is_forwarded_as_a_single_argument() {
        let roots = RuntimeRoots {
            control: "/control".into(),
            database: "/database".into(),
            backups: "/backups".into(),
            restores: "/restores".into(),
            volatile_test_only: false,
        };
        for path in [
            None,
            Some(Path::new("/configuration with spaces/runtime.json")),
        ] {
            let mut arguments = vec![OsString::from("cognivium-soak")];
            arguments.extend(worker_arguments(&roots, path));
            arguments.extend([
                OsString::from("--soak-request"),
                OsString::from("/control/state/request"),
            ]);
            let parsed = crate::cli::Cli::try_parse_from(arguments).unwrap();
            let crate::cli::Command::Worker(args) = parsed.command else {
                panic!("worker arguments")
            };
            assert_eq!(args.roots.learned_sparse.path(), path);
            assert_eq!(args.roots.database_root, roots.database);
        }
    }
}
