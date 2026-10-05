use std::io::Write;

use cognivium_soak_certification::{
    CertificationDecision, CertificationTier, PendingPublication, ReportStatus, SoakStore,
};

use crate::cli::{Cli, Command, InitArgs, InspectArgs, TierArg};
use crate::error::Result;
use crate::identity::hex;
use crate::paths::{RuntimeRoots, canonical_directory};
use crate::profile;
use crate::runtime_config::RuntimeConfig;

pub fn execute(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Init(args) => initialize(&args),
        Command::Run(args) => crate::supervisor::run(&args),
        Command::Inspect(args) => inspect(&args),
        Command::Report(args) => crate::report::run(&args),
        Command::Worker(args) => run_worker(&args),
    }
}

fn initialize(args: &InitArgs) -> Result<()> {
    let roots = RuntimeRoots::for_init(&args.roots)?;
    if !matches!(args.tier, TierArg::Smoke) {
        roots.reject_volatile()?;
    }
    let workload = profile::build_workload(args)?;
    profile::ensure_execution_ready(&workload)?;
    let sparse = args.roots.learned_sparse.load(&Default::default())?;
    let runtime = RuntimeConfig::new(&roots, &workload, sparse)?;
    let run_id = *uuid::Uuid::new_v4().as_bytes();
    let plan = profile::build_plan(args, &workload, runtime.digest()?, run_id)?;
    let plan_digest = plan.digest()?;
    drop(SoakStore::initialize(
        &roots.control,
        plan.clone(),
        workload.clone(),
    )?);
    write_json(&serde_json::json!({
        "status":"initialized",
        "control_root":roots.control,
        "run_id":hex(&plan.run_id),
        "plan_digest":hex(&plan_digest),
        "workload_digest":hex(&plan.workload_digest),
        "database_config_digest":hex(&plan.database_config_digest),
        "tier":tier_name(plan.tier),
        "profile":profile::display_name(&workload),
        "min_windows":plan.min_windows,
        "max_events":plan.limits.max_events,
        "volatile_test_only":roots.volatile_test_only,
        "certified":false,
    }))
}

fn inspect(args: &InspectArgs) -> Result<()> {
    let control = canonical_directory(&args.control_root, "control root")?;
    let inspection = SoakStore::inspect(control)?;
    let pending = match &inspection.pending {
        None => serde_json::Value::Null,
        Some(PendingPublication::Event {
            sequence,
            attempt,
            digest,
            already_committed,
        }) => serde_json::json!({
            "kind":"event",
            "sequence":sequence,
            "attempt":attempt,
            "digest":hex(digest),
            "already_committed":already_committed,
        }),
        Some(PendingPublication::Diagnostic {
            sequence,
            attempt,
            digest,
            already_committed,
        }) => serde_json::json!({
            "kind":"diagnostic",
            "sequence":sequence,
            "attempt":attempt,
            "digest":hex(digest),
            "already_committed":already_committed,
        }),
    };
    let report = match &inspection.report {
        ReportStatus::Unsealed => serde_json::json!({"status":"unsealed"}),
        ReportStatus::Pending { digest, complete } => serde_json::json!({
            "status":"pending",
            "digest":hex(digest),
            "complete":complete,
        }),
        ReportStatus::Sealed {
            digest,
            cleanup_pending,
            certified,
        } => serde_json::json!({
            "status":"sealed",
            "digest":hex(digest),
            "cleanup_pending":cleanup_pending,
            "certified":certified,
        }),
    };
    let certified = matches!(
        &inspection.report,
        ReportStatus::Sealed {
            certified: true,
            ..
        }
    );
    write_json(&serde_json::json!({
        "status":"inspected",
        "run_id":hex(&inspection.plan.run_id),
        "plan_digest":hex(&inspection.plan.digest()?),
        "tier":tier_name(inspection.plan.tier),
        "profile":format!(
            "{}@{}.{}",
            inspection.workload.key.id,
            inspection.workload.key.major,
            inspection.workload.key.minor
        ),
        "event_count":inspection.aggregate.event_count,
        "active_ns":inspection.aggregate.active_ns,
        "maximum_gap_ns":inspection.aggregate.maximum_gap_ns,
        "operations":inspection.aggregate.operations.as_array(),
        "coverage":inspection.aggregate.coverage.0,
        "database_head":inspection.aggregate.final_database_head,
        "decision":decision_name(inspection.aggregate.decision),
        "eligible":inspection.aggregate.decision == CertificationDecision::Eligible,
        "certified":certified,
        "diagnostic_count":inspection.diagnostic_count,
        "current_failed_attempts":inspection.current_failed_attempts,
        "final_event_digest":hex(&inspection.aggregate.final_event_digest),
        "final_diagnostic_digest":hex(&inspection.final_diagnostic_digest),
        "pending":pending,
        "report":report,
    }))
}

fn run_worker(args: &crate::cli::WorkerArgs) -> Result<()> {
    let encoded = crate::worker::execute(args)?;
    let mut stdout = std::io::stdout().lock();
    stdout.write_all(&encoded)?;
    stdout.flush()?;
    Ok(())
}

pub(crate) fn write_json(value: &serde_json::Value) -> Result<()> {
    let mut stdout = std::io::stdout().lock();
    serde_json::to_writer(&mut stdout, value)?;
    stdout.write_all(b"\n")?;
    stdout.flush()?;
    Ok(())
}

const fn tier_name(tier: CertificationTier) -> &'static str {
    match tier {
        CertificationTier::Smoke => "smoke",
        CertificationTier::Initial24h => "initial_24h",
        CertificationTier::Candidate7d => "candidate_7d",
        CertificationTier::Production30d => "production_30d",
    }
}

const fn decision_name(decision: CertificationDecision) -> &'static str {
    match decision {
        CertificationDecision::SmokeOnly => "smoke_only",
        CertificationDecision::Incomplete => "incomplete",
        CertificationDecision::Eligible => "eligible",
    }
}
